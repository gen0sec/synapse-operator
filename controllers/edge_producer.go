package controllers

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/intstr"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// EdgeProducerReconciler compiles cluster NetworkPolicy into a declared-edge
// allow-list (workload->workload:port) + the set of policy-governed destination
// workloads, and uploads it to the download-api so agents can evaluate the
// `edge.*` microsegmentation fields. Like the identity producer, the operator
// is the only component with the cluster state (NetworkPolicies + pod labels).
//
// Scope (v1, alert-first): Ingress rules only; podSelector/namespaceSelector
// matchLabels+matchExpressions via the standard selector; an empty `from` =>
// allow-from-all (`*/*`); numeric ports (named ports and ipBlock peers widen to
// any-port `*` / are skipped, conservatively avoiding false violations). Egress
// rules are a follow-up.
// EdgeDelta is an incremental change to the declared-edge allow-list: allow-list
// lines added and removed, tagged with (epoch, seq) for gap detection. Edge lines
// (E/G/S ...) are the unit of content, so a delta is a line-level set diff.
type EdgeDelta struct {
	Epoch uint64 `json:"epoch"`
	Seq   uint64 `json:"seq"`
	// Cluster tags the delta with its source cluster (see IdentityDelta).
	Cluster string   `json:"cluster,omitempty"`
	Upserts []string `json:"upserts,omitempty"`
	Removes []string `json:"removes,omitempty"`
}

type EdgeProducerReconciler struct {
	client.Client
	Cache         cache.Cache // NetworkPolicy/Pod/Namespace informer source for deltas
	Log           logr.Logger
	UploadURL     string
	APIKey        string
	Interval      time.Duration // full-doc baseline interval (cold-start/resync)
	DeltaDebounce time.Duration
	HTTPClient    *http.Client
	// ClusterID isolates this cluster's edge baseline in the download-api.
	// Empty at construction; resolved in Start() (kube-system UID unless set).
	ClusterID string

	epoch uint64
	seq   uint64
	index map[string]struct{} // last-emitted set of allow-list lines (diff base)

	lastVersion string
}

func (r *EdgeProducerReconciler) Start(ctx context.Context) error {
	if r.HTTPClient == nil {
		r.HTTPClient = &http.Client{Timeout: 60 * time.Second}
	}
	if r.Interval <= 0 {
		r.Interval = 5 * time.Minute
	}
	if r.DeltaDebounce <= 0 {
		r.DeltaDebounce = 200 * time.Millisecond
	}
	if idleWithoutAPIKey(ctx, r.Log, "edge-producer", r.APIKey) {
		return nil
	}
	r.epoch = uint64(time.Now().UnixNano())
	r.index = map[string]struct{}{}

	r.buildAndUpload(ctx)

	// Edges depend on NetworkPolicies, Pods (label->workload, named ports), and
	// Namespaces (namespaceSelector) — a change to any signals a delta flush.
	dirty := make(chan struct{}, 1)
	signal := func() {
		select {
		case dirty <- struct{}{}:
		default:
		}
	}
	if r.Cache != nil {
		for _, obj := range []client.Object{&networkingv1.NetworkPolicy{}, &corev1.Pod{}, &corev1.Namespace{}} {
			inf, err := r.Cache.GetInformer(ctx, obj)
			if err != nil {
				return fmt.Errorf("edge-producer: get informer for %T: %w", obj, err)
			}
			if _, err := inf.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
				AddFunc:    func(interface{}) { signal() },
				UpdateFunc: func(_, _ interface{}) { signal() },
				DeleteFunc: func(interface{}) { signal() },
			}); err != nil {
				return fmt.Errorf("edge-producer: add event handler for %T: %w", obj, err)
			}
		}
	}

	baseline := time.NewTicker(r.Interval)
	defer baseline.Stop()
	var debounce <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-baseline.C:
			r.buildAndUpload(ctx)
		case <-dirty:
			if debounce == nil {
				debounce = time.After(r.DeltaDebounce)
			}
		case <-debounce:
			debounce = nil
			r.flushDelta(ctx)
		}
	}
}

func (r *EdgeProducerReconciler) LogStartup(log logr.Logger) {
	log.Info("EdgeProducer enabled: event-driven declared-edge deltas + periodic allow-list baseline to download-api",
		"uploadURL", r.UploadURL, "baselineInterval", r.Interval.String())
}

// edgeInputs lists the cluster state edges are derived from.
func (r *EdgeProducerReconciler) edgeInputs(ctx context.Context) (nps []networkingv1.NetworkPolicy, pods []corev1.Pod, namespaces []corev1.Namespace, err error) {
	var npl networkingv1.NetworkPolicyList
	if err = r.List(ctx, &npl); err != nil {
		return nil, nil, nil, fmt.Errorf("list networkpolicies: %w", err)
	}
	var podl corev1.PodList
	if err = r.List(ctx, &podl); err != nil {
		return nil, nil, nil, fmt.Errorf("list pods: %w", err)
	}
	var nsl corev1.NamespaceList
	if err = r.List(ctx, &nsl); err != nil {
		return nil, nil, nil, fmt.Errorf("list namespaces: %w", err)
	}
	return npl.Items, podl.Items, nsl.Items, nil
}

func lineSet(lines []string) map[string]struct{} {
	m := make(map[string]struct{}, len(lines))
	for _, l := range lines {
		m[l] = struct{}{}
	}
	return m
}

func (r *EdgeProducerReconciler) buildAndUpload(ctx context.Context) {
	nps, pods, namespaces, err := r.edgeInputs(ctx)
	if err != nil {
		r.Log.Error(err, "edge-producer: list inputs failed")
		return
	}
	doc, version, edges := buildEdgeDoc(nps, pods, namespaces)
	lines, _ := computeEdgeLines(nps, pods, namespaces)
	r.index = lineSet(lines) // reseed delta diff-base from the baseline
	if version == r.lastVersion {
		return
	}
	if err := r.upload(ctx, []byte(doc), version); err != nil {
		r.Log.Error(err, "edge-producer: upload failed", "version", version)
		return
	}
	r.lastVersion = version
	r.Log.Info("edge-producer: uploaded edge-set", "version", version, "edges", edges, "policies", len(nps))
}

// flushDelta recomputes the allow-list, diffs it against the last-emitted set,
// and POSTs added/removed lines. r.index/r.seq advance only on a successful POST.
func (r *EdgeProducerReconciler) flushDelta(ctx context.Context) {
	nps, pods, namespaces, err := r.edgeInputs(ctx)
	if err != nil {
		r.Log.Error(err, "edge-producer: list inputs failed (delta)")
		return
	}
	lines, _ := computeEdgeLines(nps, pods, namespaces)
	newSet := lineSet(lines)

	var upserts []string
	for l := range newSet {
		if _, ok := r.index[l]; !ok {
			upserts = append(upserts, l)
		}
	}
	var removes []string
	for l := range r.index {
		if _, ok := newSet[l]; !ok {
			removes = append(removes, l)
		}
	}
	if len(upserts) == 0 && len(removes) == 0 {
		return
	}

	delta := EdgeDelta{Epoch: r.epoch, Seq: r.seq + 1, Cluster: r.ClusterID, Upserts: upserts, Removes: removes}
	if err := r.postDelta(ctx, delta); err != nil {
		r.Log.Error(err, "edge-producer: post delta failed", "seq", delta.Seq)
		return
	}
	r.seq = delta.Seq
	r.index = newSet
	r.Log.Info("edge-producer: delta emitted",
		"epoch", r.epoch, "seq", r.seq, "upserts", len(upserts), "removes", len(removes))
}

func (r *EdgeProducerReconciler) postDelta(ctx context.Context, d EdgeDelta) error {
	base := strings.TrimSuffix(r.UploadURL, "/")
	body, err := json.Marshal(d)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/policy-edges/delta", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if r.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+r.APIKey)
	}
	resp, err := r.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("delta returned status %d", resp.StatusCode)
	}
	return nil
}

// computeEdgeLines returns the sorted allow-list lines (the edge-set's unit of
// content) plus the edge count. The line format matches the agent's edge_set
// parser:
//
//	E <srcns>/<srcwl> > <dstns>/<dstwl> : <port>[/udp]
//	G <dstns>/<dstwl>
//	S <srcns>/<srcwl>
//	P udp
//
// A bare port (or `*`) is TCP; `/tcp` is never emitted. `P udp` says the list
// covers UDP, and is always present.
func computeEdgeLines(nps []networkingv1.NetworkPolicy, pods []corev1.Pod, namespaces []corev1.Namespace) ([]string, int) {
	edges := map[string]struct{}{}
	governedDst := map[string]struct{}{}
	governedSrc := map[string]struct{}{}
	walkPolicyEdges(nps, pods, namespaces,
		func(src, dst string, ports []string) {
			for _, port := range ports {
				edges["E "+src+" > "+dst+" : "+port] = struct{}{}
			}
		},
		func(ref string) { governedDst[ref] = struct{}{} },
		func(ref string) { governedSrc[ref] = struct{}{} },
	)

	lines := make([]string, 0, len(edges)+len(governedDst)+len(governedSrc)+1)
	lines = append(lines, "P udp")
	for e := range edges {
		lines = append(lines, e)
	}
	for g := range governedDst {
		lines = append(lines, "G "+g)
	}
	for s := range governedSrc {
		lines = append(lines, "S "+s)
	}
	sort.Strings(lines)
	return lines, len(edges)
}

// buildEdgeDoc returns the serialized allow-list, a content-hash version, and
// the edge count.
func buildEdgeDoc(nps []networkingv1.NetworkPolicy, pods []corev1.Pod, namespaces []corev1.Namespace) (string, string, int) {
	lines, edgeCount := computeEdgeLines(nps, pods, namespaces)

	h := sha256.Sum256([]byte(strings.Join(lines, "\n")))
	version := "edges-" + hex.EncodeToString(h[:])[:16]

	var b strings.Builder
	b.WriteString("# NetworkPolicy-derived declared-edge allow-list\n")
	for _, l := range lines {
		b.WriteString(l)
		b.WriteByte('\n')
	}
	return b.String(), version, edgeCount
}

// walkPolicyEdges walks NetworkPolicies and invokes emit(src,dst,ports) for
// every declared edge, and markGovDst/markGovSrc(ref) for governed workload
// refs (ns/workload). Shared by buildEdgeDoc (the agent allow-list doc) and the
// graph producer, so both derive edges from one NetworkPolicy interpretation.
func walkPolicyEdges(
	nps []networkingv1.NetworkPolicy, pods []corev1.Pod, namespaces []corev1.Namespace,
	emit func(src, dst string, ports []string),
	markGovDst, markGovSrc func(ref string),
) {
	nsLabels := map[string]labels.Set{}
	for i := range namespaces {
		nsLabels[namespaces[i].Name] = labels.Set(namespaces[i].Labels)
	}

	for i := range nps {
		np := &nps[i]
		sel, err := metav1.LabelSelectorAsSelector(&np.Spec.PodSelector)
		if err != nil {
			continue
		}
		// The policy's pods are the DESTINATION for its ingress rules and the
		// SOURCE for its egress rules.
		selPods := podsMatching(pods, np.Namespace, sel)
		selWls := workloadSet(selPods)
		if len(selWls) == 0 {
			continue
		}

		if policyHasIngress(np) {
			for wl := range selWls {
				markGovDst(np.Namespace + "/" + wl)
			}
			for ri := range np.Spec.Ingress {
				rule := &np.Spec.Ingress[ri]
				// Ingress named ports resolve against the destination (selected) pods.
				ports := portStrings(rule.Ports, selPods)
				var srcRefs []string
				if len(rule.From) == 0 {
					srcRefs = []string{"*/*"} // empty from = allow-from-all
				} else {
					for pi := range rule.From {
						srcRefs = append(srcRefs, peerWorkloadRefs(&rule.From[pi], np.Namespace, pods, nsLabels)...)
					}
				}
				for dstWl := range selWls {
					dst := np.Namespace + "/" + dstWl
					for _, src := range srcRefs {
						emit(src, dst, ports)
					}
				}
			}
		}

		if policyHasEgress(np) {
			for wl := range selWls {
				markGovSrc(np.Namespace + "/" + wl)
			}
			for ri := range np.Spec.Egress {
				rule := &np.Spec.Egress[ri]
				var dstRefs []string
				var toPods []corev1.Pod
				if len(rule.To) == 0 {
					dstRefs = []string{"*/*"} // empty to = allow-to-all
				} else {
					for pi := range rule.To {
						toPods = append(toPods, peerPods(&rule.To[pi], np.Namespace, pods, nsLabels)...)
						dstRefs = append(dstRefs, peerWorkloadRefs(&rule.To[pi], np.Namespace, pods, nsLabels)...)
					}
				}
				// Egress named ports resolve against the `to` peer (destination)
				// pods; numeric ports stay exact, unresolved named ports widen.
				ports := portStrings(rule.Ports, toPods)
				for srcWl := range selWls {
					src := np.Namespace + "/" + srcWl
					for _, dst := range dstRefs {
						emit(src, dst, ports)
					}
				}
			}
		}
	}
}

func policyHasEgress(np *networkingv1.NetworkPolicy) bool {
	// Egress applies only when explicitly listed in policyTypes (unlike Ingress,
	// which is the default). The presence of an Egress rule also implies it.
	for _, pt := range np.Spec.PolicyTypes {
		if pt == networkingv1.PolicyTypeEgress {
			return true
		}
	}
	return len(np.Spec.Egress) > 0
}

func policyHasIngress(np *networkingv1.NetworkPolicy) bool {
	if len(np.Spec.PolicyTypes) == 0 {
		return true // default applies to Ingress
	}
	for _, pt := range np.Spec.PolicyTypes {
		if pt == networkingv1.PolicyTypeIngress {
			return true
		}
	}
	return false
}

// peerPods resolves one NetworkPolicy peer (`from`/`to`) to the matching pods.
// ipBlock peers are skipped (not workload-addressable).
func peerPods(peer *networkingv1.NetworkPolicyPeer, policyNs string, pods []corev1.Pod, nsLabels map[string]labels.Set) []corev1.Pod {
	if peer.IPBlock != nil {
		return nil
	}
	// Namespace scope: nil namespaceSelector -> the policy's namespace; set ->
	// every namespace whose labels match.
	var namespaces []string
	if peer.NamespaceSelector == nil {
		namespaces = []string{policyNs}
	} else {
		nsSel, err := metav1.LabelSelectorAsSelector(peer.NamespaceSelector)
		if err != nil {
			return nil
		}
		for ns, lbls := range nsLabels {
			if nsSel.Matches(lbls) {
				namespaces = append(namespaces, ns)
			}
		}
	}

	podSel := labels.Everything()
	if peer.PodSelector != nil {
		s, err := metav1.LabelSelectorAsSelector(peer.PodSelector)
		if err != nil {
			return nil
		}
		podSel = s
	}

	var out []corev1.Pod
	for _, ns := range namespaces {
		out = append(out, podsMatching(pods, ns, podSel)...)
	}
	return out
}

// peerWorkloadRefs resolves one peer to distinct `ns/workload` refs.
func peerWorkloadRefs(peer *networkingv1.NetworkPolicyPeer, policyNs string, pods []corev1.Pod, nsLabels map[string]labels.Set) []string {
	seen := map[string]struct{}{}
	var refs []string
	for _, p := range peerPods(peer, policyNs, pods, nsLabels) {
		wl, _ := workloadIdentity(&p)
		if wl == "" {
			continue
		}
		ref := p.Namespace + "/" + wl
		if _, ok := seen[ref]; !ok {
			seen[ref] = struct{}{}
			refs = append(refs, ref)
		}
	}
	return refs
}

// podsMatching returns the pods in ns whose labels match sel (host-network
// excluded — those share the node IP, not a workload identity).
func podsMatching(pods []corev1.Pod, ns string, sel labels.Selector) []corev1.Pod {
	var out []corev1.Pod
	for i := range pods {
		p := &pods[i]
		if p.Namespace != ns || p.Spec.HostNetwork {
			continue
		}
		if sel.Matches(labels.Set(p.Labels)) {
			out = append(out, *p)
		}
	}
	return out
}

// workloadSet maps a pod list to the set of workload names it covers.
func workloadSet(pods []corev1.Pod) map[string]struct{} {
	out := map[string]struct{}{}
	for i := range pods {
		if wl, _ := workloadIdentity(&pods[i]); wl != "" {
			out[wl] = struct{}{}
		}
	}
	return out
}

// portStrings renders the rule's ports as edge-line port tokens. A TCP port
// (protocol nil or TCP) is its bare number, a UDP port is `N/udp`, and `*` and
// `*/udp` are any port of that protocol. An empty list allows both protocols.
// A NAMED port resolves, by name and container-port protocol, to the
// containerPort number(s) it names on the destination pods; one that resolves
// to nothing widens to any port of its protocol, so a flow on the real port is
// never a false violation. A port with an endPort is a range, which has no
// token, so it widens to any port of its protocol too. SCTP and other protocols have no token: an entry
// that is filtered out emits nothing.
func portStrings(ports []networkingv1.NetworkPolicyPort, dstPods []corev1.Pod) []string {
	if len(ports) == 0 {
		return []string{"*", "*/udp"}
	}
	seen := map[string]struct{}{}
	var out []string
	add := func(s string) {
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	for i := range ports {
		p := &ports[i]
		proto := corev1.ProtocolTCP
		if p.Protocol != nil {
			proto = *p.Protocol
		}
		suffix := ""
		switch proto {
		case corev1.ProtocolTCP:
		case corev1.ProtocolUDP:
			suffix = "/udp"
		default:
			continue
		}
		if p.Port == nil || p.EndPort != nil {
			add("*" + suffix)
			continue
		}
		if p.Port.Type == intstr.Int {
			add(fmt.Sprintf("%d%s", p.Port.IntValue(), suffix))
			continue
		}
		nums := resolveNamedPort(dstPods, p.Port.StrVal, proto)
		if len(nums) == 0 {
			add("*" + suffix) // unresolved named port -> any port of its protocol
			continue
		}
		for _, n := range nums {
			add(fmt.Sprintf("%d%s", n, suffix))
		}
	}
	return out
}

// resolveNamedPort returns the distinct containerPort numbers that carry `name`
// with protocol `proto` across the destination pods (a NetworkPolicy named port
// matches the target pod's named containerPort; an empty container-port
// protocol is TCP).
func resolveNamedPort(pods []corev1.Pod, name string, proto corev1.Protocol) []int32 {
	seen := map[int32]struct{}{}
	var out []int32
	for i := range pods {
		for ci := range pods[i].Spec.Containers {
			for _, cp := range pods[i].Spec.Containers[ci].Ports {
				cpProto := cp.Protocol
				if cpProto == "" {
					cpProto = corev1.ProtocolTCP
				}
				if cp.Name == name && cpProto == proto {
					if _, ok := seen[cp.ContainerPort]; !ok {
						seen[cp.ContainerPort] = struct{}{}
						out = append(out, cp.ContainerPort)
					}
				}
			}
		}
	}
	return out
}

func (r *EdgeProducerReconciler) upload(ctx context.Context, body []byte, version string) error {
	base := strings.TrimSuffix(r.UploadURL, "/")
	url := fmt.Sprintf("%s/policy-edges/upload?version=%s%s", base, version, clusterQuery("&", r.ClusterID))
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "text/plain")
	if r.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+r.APIKey)
	}
	resp, err := r.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("upload returned status %d", resp.StatusCode)
	}
	return nil
}
