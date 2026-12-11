package controllers

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"slices"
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

// responsePageSetDef is one named set of pages, which a host may choose in
// place of the global pages.
type responsePageSetDef struct {
	Name  string            `json:"name"`
	Pages []responsePageDef `json:"pages"`
}

// responsePageSet is the pages of a proxy: what the routes file says about
// the global ones and the named sets, and the template files it names.
type responsePageSet struct {
	Pages []responsePageDef
	Sets  []responsePageSetDef
	Files map[string][]byte
}

type responsePagesIndex struct {
	Pages []responsePageDef    `json:"pages"`
	Sets  []responsePageSetDef `json:"sets,omitempty"`
	Hash  string               `json:"hash"`
}

// set is the named set, nil if the proxy has none of that name.
func (s *responsePageSet) set(name string) *responsePageSetDef {
	if s == nil {
		return nil
	}
	for i := range s.Sets {
		if s.Sets[i].Name == name {
			return &s.Sets[i]
		}
	}
	return nil
}

// Hash identifies the content of the set: the pages and every byte of every
// file.
func (s *responsePageSet) Hash() string {
	h := sha256.New()
	pages, _ := json.Marshal(s.Pages)
	fmt.Fprintf(h, "%d\n%s\n", len(pages), pages)
	// Without sets the hash is the one a proxy had before they existed.
	if len(s.Sets) > 0 {
		sets, _ := json.Marshal(s.Sets)
		fmt.Fprintf(h, "sets %d\n%s\n", len(sets), sets)
	}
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
	idx, _ := json.Marshal(responsePagesIndex{Pages: s.Pages, Sets: s.Sets, Hash: s.Hash()})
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
	if len(idx.Pages) == 0 && len(idx.Sets) == 0 {
		return nil, nil
	}
	set := &responsePageSet{Pages: idx.Pages, Sets: idx.Sets, Files: map[string][]byte{}}
	all := slices.Clone(idx.Pages)
	for _, ps := range idx.Sets {
		all = append(all, ps.Pages...)
	}
	for _, p := range all {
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
	// load reads the files of one page; where names it in messages, and
	// scope is the middle of its file names.
	load := func(where, scope string, name string, spec *synapsev1alpha1.ResponsePage) (def responsePageDef, reason, message string) {
		def = responsePageDef{Name: name, CSP: spec.CSP, DisableCSP: spec.DisableCSP}
		for _, f := range []struct {
			key, ext string
			dst      *string
		}{{spec.HTML, "html", &def.HTML}, {spec.JSON, "json", &def.JSON}, {spec.Text, "txt", &def.Text}} {
			if f.key == "" {
				continue
			}
			content, ok := data[f.key]
			if !ok {
				return def, ReasonResponsePagesKeyNotFound, fmt.Sprintf("%s: ConfigMap %q has no key %q", where, cm, f.key)
			}
			if len(content) > responsePageFileLimit {
				return def, ReasonResponsePagesTooLarge, fmt.Sprintf("%s: key %q is %d KiB, over the limit of %d KiB per file",
					where, f.key, (len(content)+1023)>>10, responsePageFileLimit>>10)
			}
			if !utf8.Valid(content) {
				return def, ReasonResponsePagesInvalid, fmt.Sprintf("%s: key %q is not UTF-8 text", where, f.key)
			}
			total += len(content)
			if total > responsePageTotalLimit {
				return def, ReasonResponsePagesTooLarge, fmt.Sprintf("spec.responsePages: the files are over %d KiB together", responsePageTotalLimit>>10)
			}
			file := fmt.Sprintf("%s%s.%s.%s", pageKeyPrefix, scope, name, f.ext)
			set.Files[file] = content
			*f.dst = file
		}
		return def, "", ""
	}
	for _, pg := range responsePagesOf(rp.Block, rp.Deny, rp.Challenge, rp.ChallengeFailed, rp.RateLimited, rp.Error, rp.RequestError) {
		def, reason, message := load("spec.responsePages."+pg.name, "global", pg.name, pg.spec)
		if reason != "" {
			return nil, reason, message, nil
		}
		set.Pages = append(set.Pages, def)
	}
	for _, rs := range rp.Sets {
		sd := responsePageSetDef{Name: rs.Name}
		for _, pg := range responsePagesOf(rs.Block, rs.Deny, rs.Challenge, rs.ChallengeFailed, rs.RateLimited, rs.Error, rs.RequestError) {
			def, reason, message := load(fmt.Sprintf("spec.responsePages.sets[%s].%s", rs.Name, pg.name), "set."+rs.Name, pg.name, pg.spec)
			if reason != "" {
				return nil, reason, message, nil
			}
			sd.Pages = append(sd.Pages, def)
		}
		set.Sets = append(set.Sets, sd)
	}
	return set, "", "", nil
}

type namedPage struct {
	name string
	spec *synapsev1alpha1.ResponsePage
}

// responsePagesOf names the pages that are set, in the order the routes file
// writes them. The arguments are in the order of the page names.
func responsePagesOf(block, deny, challenge, challengeFailed, rateLimited, errPage, requestError *synapsev1alpha1.ResponsePage) []namedPage {
	var out []namedPage
	for _, pg := range []namedPage{
		{"block", block}, {"deny", deny}, {"challenge", challenge},
		{"challenge_failed", challengeFailed}, {"rate_limited", rateLimited},
		{"error", errPage}, {"request_error", requestError},
	} {
		if pg.spec != nil {
			out = append(out, pg)
		}
	}
	return out
}

// writeResponsePages writes the `response_pages` block: a page that has a
// template names its files, and a CSP is said under `csp` by page.
func writeResponsePages(b *strings.Builder, s *responsePageSet) {
	fmt.Fprintf(b, "response_pages:\n  dir: %q\n", path.Dir(proxyUpstreamsFile))
	writePageDefs(b, "  ", s.Pages)
}

// writeHostResponsePages writes the `response_pages` block of a host that
// chose set. It names only the pages the set has, and only the formats those
// have: the rest of the host's pages are the global ones.
func writeHostResponsePages(b *strings.Builder, indent string, set *responsePageSetDef) {
	fmt.Fprintf(b, "%sresponse_pages:\n", indent)
	writePageDefs(b, indent+"  ", set.Pages)
}

func writePageDefs(b *strings.Builder, indent string, pages []responsePageDef) {
	for _, p := range pages {
		var files []string
		for _, f := range []struct{ key, name string }{{"html", p.HTML}, {"json", p.JSON}, {"text", p.Text}} {
			if f.name != "" {
				files = append(files, fmt.Sprintf("%s: %q", f.key, f.name))
			}
		}
		if len(files) > 0 {
			fmt.Fprintf(b, "%s%s: { %s }\n", indent, p.Name, strings.Join(files, ", "))
		}
	}
	wrote := false
	for _, p := range pages {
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
			fmt.Fprintf(b, "%scsp:\n", indent)
			wrote = true
		}
		fmt.Fprintf(b, "%s  %s: %s\n", indent, p.Name, v)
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
