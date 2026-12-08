package controllers

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"sort"
	"strings"
	"unicode/utf8"

	"sigs.k8s.io/controller-runtime/pkg/client"

	corev1 "k8s.io/api/core/v1"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// The ConfigValid reasons of a proxy whose spec.responsePages cannot be used.
const (
	ReasonResponsePagesSourceNotFound = "ResponsePagesSourceNotFound"
	ReasonResponsePagesKeyNotFound    = "ResponsePagesKeyNotFound"
	ReasonResponsePagesTooLarge       = "ResponsePagesTooLarge"
	ReasonResponsePagesInvalid        = "ResponsePagesInvalid"
)

const (
	// responsePageFileLimit and responsePageTotalLimit bound a template and
	// the whole set. The files travel in two ConfigMaps of 1 MiB each.
	responsePageFileLimit  = 256 << 10
	responsePageTotalLimit = 256 << 10

	responsePagesIndexKey = "index.json"
	pageKeyPrefix         = "page."
)

// responsePageDef is one page of the set, as the routes file says it. The
// file names are keys of the routes ConfigMap, empty when the page has none.
type responsePageDef struct {
	Name       string `json:"name"`
	HTML       string `json:"html,omitempty"`
	JSON       string `json:"json,omitempty"`
	Text       string `json:"text,omitempty"`
	CSP        string `json:"csp,omitempty"`
	DisableCSP bool   `json:"disableCSP,omitempty"`
}

// responsePageSet is the global pages of a proxy: what the routes file says
// about them, and the template files it names.
type responsePageSet struct {
	Pages []responsePageDef
	Files map[string][]byte
}

type responsePagesIndex struct {
	Pages []responsePageDef `json:"pages"`
	Hash  string            `json:"hash"`
}

// Hash identifies the content of the set: the pages and every byte of every
// file.
func (s *responsePageSet) Hash() string {
	h := sha256.New()
	pages, _ := json.Marshal(s.Pages)
	fmt.Fprintf(h, "%d\n%s\n", len(pages), pages)
	names := make([]string, 0, len(s.Files))
	for n := range s.Files {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		fmt.Fprintf(h, "%d %s %d\n", len(n), n, len(s.Files[n]))
		h.Write(s.Files[n])
	}
	return hex.EncodeToString(h.Sum(nil))
}

// acceptedData is the content of the accepted copy: the index, and the files
// under the names the routes ConfigMap gives them.
func (s *responsePageSet) acceptedData() map[string]string {
	idx, _ := json.Marshal(responsePagesIndex{Pages: s.Pages, Hash: s.Hash()})
	data := map[string]string{responsePagesIndexKey: string(idx)}
	for n, c := range s.Files {
		data[n] = string(c)
	}
	return data
}

// emptyResponsePagesData is the accepted copy of a proxy with no pages.
func emptyResponsePagesData() map[string]string {
	idx, _ := json.Marshal(responsePagesIndex{Pages: []responsePageDef{}})
	return map[string]string{responsePagesIndexKey: string(idx)}
}

// parseAcceptedResponsePages reads the accepted copy back. A nil set with no
// error is a copy that holds no pages. The copy is not trusted: the index has
// to hash what the files hold, and every page has to name files that exist.
func parseAcceptedResponsePages(cm *corev1.ConfigMap) (*responsePageSet, error) {
	raw, ok := cm.Data[responsePagesIndexKey]
	if !ok {
		return nil, errors.New("no " + responsePagesIndexKey)
	}
	var idx responsePagesIndex
	if err := json.Unmarshal([]byte(raw), &idx); err != nil {
		return nil, fmt.Errorf("%s: %w", responsePagesIndexKey, err)
	}
	if len(idx.Pages) == 0 {
		return nil, nil
	}
	set := &responsePageSet{Pages: idx.Pages, Files: map[string][]byte{}}
	for _, p := range idx.Pages {
		for _, f := range []string{p.HTML, p.JSON, p.Text} {
			if f == "" {
				continue
			}
			c, ok := cm.Data[f]
			if !ok {
				return nil, fmt.Errorf("the index names %q, which the copy lacks", f)
			}
			set.Files[f] = []byte(c)
		}
	}
	if set.Hash() != idx.Hash {
		return nil, errors.New("the files are not the ones the index hashes")
	}
	return set, nil
}

// resolveResponsePages reads the ConfigMap of spec.responsePages, live, and
// checks it can be served: the keys exist, a file and the set are under their
// limits and every file is UTF-8. A reason other than "" is something the
// user has to fix; an error is worth a retry. An unset field gives a nil set.
func resolveResponsePages(ctx context.Context, configMaps client.Reader, proxy *synapsev1alpha1.SynapseProxy) (set *responsePageSet, reason, message string, err error) {
	rp := proxy.Spec.ResponsePages
	if rp == nil {
		return nil, "", "", nil
	}
	cm := rp.ConfigMapRef.Name
	data, found, err := readConfigMapData(ctx, configMaps, proxy.Namespace, cm)
	if err != nil {
		return nil, "", "", err
	}
	if !found {
		return nil, ReasonResponsePagesSourceNotFound, fmt.Sprintf("spec.responsePages.configMapRef: ConfigMap %q not found", cm), nil
	}
	set = &responsePageSet{Files: map[string][]byte{}}
	total := 0
	for _, pg := range []struct {
		name string
		spec *synapsev1alpha1.ResponsePage
	}{
		{"block", rp.Block}, {"deny", rp.Deny}, {"challenge", rp.Challenge},
		{"challenge_failed", rp.ChallengeFailed}, {"rate_limited", rp.RateLimited},
		{"error", rp.Error}, {"request_error", rp.RequestError},
	} {
		if pg.spec == nil {
			continue
		}
		def := responsePageDef{Name: pg.name, CSP: pg.spec.CSP, DisableCSP: pg.spec.DisableCSP}
		for _, f := range []struct {
			key, ext string
			dst      *string
		}{{pg.spec.HTML, "html", &def.HTML}, {pg.spec.JSON, "json", &def.JSON}, {pg.spec.Text, "txt", &def.Text}} {
			if f.key == "" {
				continue
			}
			at := fmt.Sprintf("spec.responsePages.%s", pg.name)
			content, ok := data[f.key]
			if !ok {
				return nil, ReasonResponsePagesKeyNotFound, fmt.Sprintf("%s: ConfigMap %q has no key %q", at, cm, f.key), nil
			}
			if len(content) > responsePageFileLimit {
				return nil, ReasonResponsePagesTooLarge, fmt.Sprintf("%s: key %q is %d KiB, over the limit of %d KiB per file",
					at, f.key, (len(content)+1023)>>10, responsePageFileLimit>>10), nil
			}
			if !utf8.Valid(content) {
				return nil, ReasonResponsePagesInvalid, fmt.Sprintf("%s: key %q is not UTF-8 text", at, f.key), nil
			}
			total += len(content)
			if total > responsePageTotalLimit {
				return nil, ReasonResponsePagesTooLarge, fmt.Sprintf("spec.responsePages: the files are over %d KiB together", responsePageTotalLimit>>10), nil
			}
			name := fmt.Sprintf("%sglobal.%s.%s", pageKeyPrefix, pg.name, f.ext)
			set.Files[name] = content
			*f.dst = name
		}
		set.Pages = append(set.Pages, def)
	}
	return set, "", "", nil
}

// writeResponsePages writes the `response_pages` block: a page that has a
// template names its files, and a CSP is said under `csp` by page.
func writeResponsePages(b *strings.Builder, s *responsePageSet) {
	fmt.Fprintf(b, "response_pages:\n  dir: %q\n", path.Dir(proxyUpstreamsFile))
	for _, p := range s.Pages {
		var files []string
		for _, f := range []struct{ key, name string }{{"html", p.HTML}, {"json", p.JSON}, {"text", p.Text}} {
			if f.name != "" {
				files = append(files, fmt.Sprintf("%s: %q", f.key, f.name))
			}
		}
		if len(files) > 0 {
			fmt.Fprintf(b, "  %s: { %s }\n", p.Name, strings.Join(files, ", "))
		}
	}
	wrote := false
	for _, p := range s.Pages {
		var v string
		switch {
		case p.DisableCSP:
			v = "false"
		case p.CSP != "":
			v = fmt.Sprintf("%q", p.CSP)
		default:
			continue
		}
		if !wrote {
			b.WriteString("  csp:\n")
			wrote = true
		}
		fmt.Fprintf(b, "    %s: %s\n", p.Name, v)
	}
}

// size is the bytes of the files of the set; a nil set has none.
func (s *responsePageSet) size() int {
	if s == nil {
		return 0
	}
	n := 0
	for _, c := range s.Files {
		n += len(c)
	}
	return n
}

// fileData is the files of the set as ConfigMap data; a nil set has none.
func (s *responsePageSet) fileData() map[string]string {
	if s == nil {
		return nil
	}
	out := make(map[string]string, len(s.Files))
	for n, c := range s.Files {
		out[n] = string(c)
	}
	return out
}
