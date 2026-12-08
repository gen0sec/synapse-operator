package controllers

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

func pagesProxy(pages *synapsev1alpha1.ResponsePagesSpec) *synapsev1alpha1.SynapseProxy {
	return proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) { s.ResponsePages = pages })
}

func pagesCM(data map[string]string) *corev1.ConfigMap {
	return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "pages", Namespace: "synapse-os"}, Data: data}
}

func pagesReader(t *testing.T, objs ...client.Object) client.Reader {
	t.Helper()
	sc := runtime.NewScheme()
	if err := corev1.AddToScheme(sc); err != nil {
		t.Fatal(err)
	}
	return fake.NewClientBuilder().WithScheme(sc).WithObjects(objs...).Build()
}

func TestResolveResponsePages(t *testing.T) {
	spec := func(p *synapsev1alpha1.ResponsePage) *synapsev1alpha1.ResponsePagesSpec {
		return &synapsev1alpha1.ResponsePagesSpec{
			ConfigMapRef:    synapsev1alpha1.ObjectNameReference{Name: "pages"},
			ChallengeFailed: p,
		}
	}
	tests := []struct {
		name    string
		pages   *synapsev1alpha1.ResponsePagesSpec
		objs    []client.Object
		reason  string
		message string
	}{
		{name: "source missing", pages: spec(&synapsev1alpha1.ResponsePage{HTML: "a"}),
			reason: ReasonResponsePagesSourceNotFound, message: `ConfigMap "pages" not found`},
		{name: "key missing", pages: spec(&synapsev1alpha1.ResponsePage{HTML: "a"}),
			objs:   []client.Object{pagesCM(map[string]string{"b": "x"})},
			reason: ReasonResponsePagesKeyNotFound, message: `has no key "a"`},
		{name: "one file too large", pages: spec(&synapsev1alpha1.ResponsePage{HTML: "a"}),
			objs:   []client.Object{pagesCM(map[string]string{"a": strings.Repeat("x", responsePageFileLimit+1)})},
			reason: ReasonResponsePagesTooLarge, message: `key "a"`},
		{name: "not UTF-8", pages: spec(&synapsev1alpha1.ResponsePage{HTML: "a"}),
			objs: []client.Object{&corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: "pages", Namespace: "synapse-os"},
				BinaryData: map[string][]byte{"a": {0xff, 0xfe}}}},
			reason: ReasonResponsePagesInvalid, message: `key "a"`},
		{name: "total too large", pages: spec(&synapsev1alpha1.ResponsePage{HTML: "a", JSON: "b", Text: "c"}),
			objs: []client.Object{pagesCM(map[string]string{
				"a": strings.Repeat("x", responsePageFileLimit-1),
				"b": strings.Repeat("x", responsePageFileLimit-1),
				"c": "x"})},
			reason: ReasonResponsePagesTooLarge, message: "together"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			set, reason, message, err := resolveResponsePages(context.Background(), pagesReader(t, tt.objs...), pagesProxy(tt.pages))
			if err != nil {
				t.Fatal(err)
			}
			if reason != tt.reason || !strings.Contains(message, tt.message) || set != nil {
				t.Errorf("reason %q message %q set %v, want %q containing %q", reason, message, set, tt.reason, tt.message)
			}
		})
	}

	t.Run("names", func(t *testing.T) {
		pages := &synapsev1alpha1.ResponsePagesSpec{
			ConfigMapRef: synapsev1alpha1.ObjectNameReference{Name: "pages"},
			Block:        &synapsev1alpha1.ResponsePage{HTML: "b.html", JSON: "b.json", Text: "b.txt", CSP: "default-src 'none'"},
			RateLimited:  &synapsev1alpha1.ResponsePage{Text: "rl", DisableCSP: true},
		}
		cm := pagesCM(map[string]string{"b.html": "<p>b</p>", "b.json": "{}", "b.txt": "b", "rl": "slow down"})
		set, reason, _, err := resolveResponsePages(context.Background(), pagesReader(t, cm), pagesProxy(pages))
		if err != nil || reason != "" || set == nil {
			t.Fatalf("set %v reason %q err %v", set, reason, err)
		}
		want := map[string]string{
			"page.global.block.html":       "<p>b</p>",
			"page.global.block.json":       "{}",
			"page.global.block.txt":        "b",
			"page.global.rate_limited.txt": "slow down",
		}
		if len(set.Files) != len(want) {
			t.Errorf("files %v, want %v", set.Files, want)
		}
		for k, v := range want {
			if string(set.Files[k]) != v {
				t.Errorf("file %s = %q, want %q", k, set.Files[k], v)
			}
		}
		if len(set.Pages) != 2 || set.Pages[0].Name != "block" || set.Pages[1].Name != "rate_limited" ||
			set.Pages[0].HTML != "page.global.block.html" || set.Pages[0].CSP != "default-src 'none'" ||
			!set.Pages[1].DisableCSP || set.Pages[1].HTML != "" {
			t.Errorf("pages %+v", set.Pages)
		}
	})

	t.Run("the hash follows the content", func(t *testing.T) {
		pages := spec(&synapsev1alpha1.ResponsePage{HTML: "a"})
		hash := func(content string) string {
			set, _, _, err := resolveResponsePages(context.Background(), pagesReader(t, pagesCM(map[string]string{"a": content})), pagesProxy(pages))
			if err != nil || set == nil {
				t.Fatalf("set %v err %v", set, err)
			}
			return set.Hash()
		}
		if hash("one") != hash("one") || hash("one") == hash("two") {
			t.Error("the hash must be stable for one content and differ for another")
		}
	})

	t.Run("unset", func(t *testing.T) {
		set, reason, _, err := resolveResponsePages(context.Background(), pagesReader(t), pagesProxy(nil))
		if set != nil || reason != "" || err != nil {
			t.Errorf("set %v reason %q err %v", set, reason, err)
		}
	})
}

func TestAcceptedResponsePages_RoundTripAndRefuse(t *testing.T) {
	pages := &synapsev1alpha1.ResponsePagesSpec{
		ConfigMapRef: synapsev1alpha1.ObjectNameReference{Name: "pages"},
		Block:        &synapsev1alpha1.ResponsePage{HTML: "a", CSP: "default-src 'none'"},
	}
	set, _, _, err := resolveResponsePages(context.Background(), pagesReader(t, pagesCM(map[string]string{"a": "<p>x</p>"})), pagesProxy(pages))
	if err != nil || set == nil {
		t.Fatal(set, err)
	}
	data := set.acceptedData()
	got, err := parseAcceptedResponsePages(&corev1.ConfigMap{Data: data})
	if err != nil || got == nil || got.Hash() != set.Hash() {
		t.Fatalf("round trip: %v, %v", got, err)
	}
	tampered := map[string]string{}
	for k, v := range data {
		tampered[k] = v
	}
	tampered["page.global.block.html"] = "<script>"
	if _, err := parseAcceptedResponsePages(&corev1.ConfigMap{Data: tampered}); err == nil {
		t.Error("a file that is not the one the index hashes was accepted")
	}
	delete(tampered, "page.global.block.html")
	if _, err := parseAcceptedResponsePages(&corev1.ConfigMap{Data: tampered}); err == nil {
		t.Error("an index that names a missing file was accepted")
	}
	if got, err := parseAcceptedResponsePages(&corev1.ConfigMap{Data: emptyResponsePagesData()}); err != nil || got != nil {
		t.Errorf("the empty index is no set: %v %v", got, err)
	}
}
