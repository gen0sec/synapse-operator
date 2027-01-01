package controllers

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// tenantPagesLimit bounds the template files of one tenant ConfigMap
// together.
const tenantPagesLimit = 64 << 10

// The results a tenant set can have in the ledger. A set with none has not
// been checked.
const (
	tenantPassed = "Passed"
	tenantFailed = "Failed"
	tenantNotRun = "NotRun"
)

// tenantSet is the pages of one tenant ConfigMap, as a single named set whose
// name is the ID: the files are page.tenant.<ID>.<page>.<ext>.
type tenantSet struct {
	Namespace, Name, ID string
	Set                 *responsePageSet
	Hash                string
	Created             time.Time
}

// tenantEntry is what the ledger knows about one tenant ConfigMap: the
// content (Hash) and the inputs (Key) of the check that gave Result.
type tenantEntry struct {
	Hash   string `json:"hash"`
	Key    string `json:"key,omitempty"`
	Result string `json:"result,omitempty"`
	// NotRunAt is when a NotRun result was recorded.
	NotRunAt string `json:"notRunAt,omitempty"`
	// NotRunKey is the key of a check that did not run while the entry stays
	// Passed for an older key. It is internal to the ledger.
	NotRunKey string `json:"notRunKey,omitempty"`
	// NotRunPod is the pod hash of the check that did not run.
	NotRunPod string `json:"notRunPod,omitempty"`
}

// tenantLedger maps namespace/name of a tenant ConfigMap to its entry.
type tenantLedger map[string]tenantEntry

// tenantPageID names a tenant ConfigMap in file and set names.
func tenantPageID(namespace, name string) string {
	sum := sha256.Sum256([]byte(namespace + "/" + name))
	return hex.EncodeToString(sum[:])[:16]
}

// proxyTenantPagesName is the ledger of the tenant sets of a proxy. Nothing
// mounts it.
func proxyTenantPagesName(p *synapsev1alpha1.SynapseProxy) types.NamespacedName {
	return types.NamespacedName{Namespace: p.Namespace, Name: p.Name + "-tenant-pages"}
}

var tenantPageNames = []string{"block", "deny", "challenge", "challenge_failed", "rate_limited", "error", "request_error"}

// tenantPageSpecs names, by page, the keys of data that hold its files.
func tenantPageSpecs(data map[string]string) (specs [7]*synapsev1alpha1.ResponsePage, known map[string]bool) {
	known = map[string]bool{}
	for i, page := range tenantPageNames {
		var spec synapsev1alpha1.ResponsePage
		for _, f := range []struct {
			ext string
			dst *string
		}{{"html", &spec.HTML}, {"json", &spec.JSON}, {"txt", &spec.Text}} {
			if key := page + "." + f.ext; hasKey(data, key) {
				*f.dst, known[key] = key, true
			}
		}
		if spec.HTML != "" || spec.JSON != "" || spec.Text != "" {
			specs[i] = &spec
		}
	}
	return specs, known
}

func hasKey(data map[string]string, key string) bool { _, ok := data[key]; return ok }

// resolveTenantPages reads the pages of a tenant ConfigMap. A reason other
// than "" says why it cannot be used. unknown are the keys that were ignored,
// sorted. Only data is read: binaryData is not text.
func resolveTenantPages(cm *corev1.ConfigMap) (ts *tenantSet, unknown []string, reason, message string) {
	where := cm.Namespace + "/" + cm.Name
	specs, known := tenantPageSpecs(cm.Data)
	for k := range cm.Data {
		if !known[k] {
			unknown = append(unknown, k)
		}
	}
	for k := range cm.BinaryData {
		if _, dup := cm.Data[k]; !dup {
			unknown = append(unknown, k)
		}
	}
	sort.Strings(unknown)
	if len(known) == 0 {
		message = fmt.Sprintf("ConfigMap %s has no page key in data (<page>.<html|json|txt>)", where)
		if len(cm.BinaryData) > 0 {
			message += "; binaryData is not read"
		}
		return nil, unknown, ReasonResponsePagesKeyNotFound, message
	}
	size := 0
	data := make(map[string][]byte, len(known))
	for k := range known {
		size += len(cm.Data[k])
		data[k] = []byte(cm.Data[k])
	}
	if size > tenantPagesLimit {
		return nil, unknown, ReasonResponsePagesTooLarge, fmt.Sprintf("ConfigMap %s: the page files are %d KiB together, over the limit of %d KiB", where, (size+1023)>>10, tenantPagesLimit>>10)
	}

	id := tenantPageID(cm.Namespace, cm.Name)
	set := &responsePageSet{Files: map[string][]byte{}}
	sd := responsePageSetDef{Name: id}
	total := 0
	for i, page := range tenantPageNames {
		if specs[i] == nil {
			continue
		}
		def, reason, message := loadResponsePage(data, cm.Name, set, &total, where+" "+page, "ConfigMap "+where, "tenant."+id, page, specs[i])
		if reason != "" {
			return nil, unknown, reason, message
		}
		sd.Pages = append(sd.Pages, def)
	}
	set.Sets = []responsePageSetDef{sd}
	return &tenantSet{Namespace: cm.Namespace, Name: cm.Name, ID: id, Set: set, Hash: set.Hash(), Created: cm.CreationTimestamp.Time}, unknown, "", ""
}

// errLedgerTaken says the ledger's name is held by a ConfigMap that is not the
// proxy's.
var errLedgerTaken = errors.New("exists and does not belong to this SynapseProxy")

// readTenantLedger reads the ledger of the proxy. A ledger that is not the
// proxy's own is an error: nothing is written over it.
func readTenantLedger(ctx context.Context, rd client.Reader, p *synapsev1alpha1.SynapseProxy) (tenantLedger, bool, error) {
	var cm corev1.ConfigMap
	if err := rd.Get(ctx, proxyTenantPagesName(p), &cm); err != nil {
		return nil, false, client.IgnoreNotFound(err)
	}
	if !metav1.IsControlledBy(&cm, p) {
		return nil, true, fmt.Errorf("%w: ConfigMap %s", errLedgerTaken, cm.Name)
	}
	l := tenantLedger{}
	if raw := cm.Data[responsePagesIndexKey]; raw != "" {
		if err := json.Unmarshal([]byte(raw), &l); err != nil {
			// A ledger that cannot be read is a ledger that knows nothing:
			// every set is checked again.
			return tenantLedger{}, true, nil
		}
	}
	return l, true, nil
}

// writeTenantLedger replaces the ledger. An empty one is not kept.
func writeTenantLedger(ctx context.Context, c client.Client, p *synapsev1alpha1.SynapseProxy, l tenantLedger) error {
	name := proxyTenantPagesName(p)
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: name.Namespace, Name: name.Name}}
	if len(l) == 0 {
		return deleteTenantLedger(ctx, c, p)
	}
	raw, err := json.Marshal(l)
	if err != nil {
		return err
	}
	_, err = controllerutil.CreateOrUpdate(ctx, c, cm, func() error {
		if !cm.CreationTimestamp.IsZero() && !metav1.IsControlledBy(cm, p) {
			return fmt.Errorf("ConfigMap %s exists and does not belong to this SynapseProxy", name.Name)
		}
		cm.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(p, synapsev1alpha1.GroupVersion.WithKind("SynapseProxy"))}
		cm.Data = map[string]string{responsePagesIndexKey: string(raw)}
		return nil
	})
	return err
}

// deleteTenantLedger removes the ledger if the proxy owns it.
func deleteTenantLedger(ctx context.Context, c client.Client, p *synapsev1alpha1.SynapseProxy) error {
	var cm corev1.ConfigMap
	if err := c.Get(ctx, proxyTenantPagesName(p), &cm); err != nil {
		return client.IgnoreNotFound(err)
	}
	if !metav1.IsControlledBy(&cm, p) {
		return nil
	}
	return client.IgnoreNotFound(c.Delete(ctx, &cm))
}
