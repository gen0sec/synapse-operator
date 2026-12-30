package controllers

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// ReasonNoMatchingNodes is the Ready reason of an agent whose DaemonSet
// selects no node.
const ReasonNoMatchingNodes = "NoMatchingNodes"

// The ClusterIDMatches condition and its reasons.
const (
	ConditionClusterIDMatches = "ClusterIDMatches"
	ReasonClusterMatches      = "Matches"
	ReasonClusterFromOperator = "FromOperator"
	ReasonClusterMismatch     = "Mismatch"
)

// The EastWestObserved condition and its reasons.
const (
	ConditionEastWestObserved = "EastWestObserved"
	ReasonObserving           = "Observing"
	ReasonNothingObserved     = "NothingObserved"

	ConditionEgressIDSApplied  = "EgressIDSApplied"
	ReasonNetworkInterfacesSet = "NetworkInterfacesSet"
)

// agentFieldOwner is the field manager the agent's objects are applied as. It
// is not the proxy's: an apply forced as the same manager could take over an
// object of a SynapseProxy of the same name, if the collision check missed it.
const agentFieldOwner = "synapse-operator-agent"

// SynapseAgentReconciler runs a SynapseAgent: it renders the config into a
// Secret and applies the ServiceAccount and the DaemonSet around it.
//
// Every object is applied server-side as one field manager, as the proxy's
// are. The config Secret keeps its name when its content changes, and the pod
// template carries only the RestartHash: a change to the settings Synapse
// reloads from a changed file (see RenderAgentConfig) reaches the running
// pods through kubelet's refresh of the mounted Secret, and any other change
// rolls them.
//
// What it needs to be allowed is the role in config/agent-controller. A change
// here that asks the API server for something new has to add it there.
type SynapseAgentReconciler struct {
	client.Client
	// Recorder emits Events on the SynapseAgent. May be nil.
	Recorder record.EventRecorder
	// RuleReader reads the ConfigMaps of spec.ids.rules. They are many and
	// not the agent's, so they are read live and not cached whole. Nil means
	// Client.
	RuleReader client.Reader
	// ClusterID is the operator's cluster id.
	ClusterID string
	// Checker has Synapse check a configuration before the agent pods are
	// given it. Nil means no check.
	Checker Checker
	// NoJobs is set when the operator may not use Jobs, and the controller
	// does not watch them.
	NoJobs bool
	// Reader reads the cleanup Jobs and the agent's pods live. Nil means
	// Client.
	Reader client.Reader
	// CleanupImage is the image of the pods that remove the baseline file.
	// Empty means DefaultBaselineCleanupImage.
	CleanupImage string
	// Now is the clock of the cleanup timeout. Nil means time.Now.
	Now func() time.Time
}

func (r *SynapseAgentReconciler) ruleReader() client.Reader {
	if r.RuleReader != nil {
		return r.RuleReader
	}
	return r.Client
}

// agentOutcome is what one reconcile concluded, to be written to status.
type agentOutcome struct {
	configValid metav1.Condition
	ready       metav1.Condition
	// clusterID is the advisory ClusterIDMatches condition, nil when there
	// is none. It is written only when clusterKnown: an invalid spec leaves
	// what is there.
	clusterID    *metav1.Condition
	clusterKnown bool
	// eastWest is the advisory EastWestObserved condition, with the same
	// rules as clusterID.
	eastWest      *metav1.Condition
	eastWestKnown bool
	// egressIDS is the advisory EgressIDSApplied condition, with the same
	// rule.
	egressIDS      *metav1.Condition
	egressIDSKnown bool
	configHash     string
	requeue        time.Duration
	// recordCheck says that configCheck, which may be nil, replaces
	// status.configCheck.
	recordCheck bool
	configCheck *synapsev1alpha1.ConfigCheckStatus
}

func (o *agentOutcome) invalid(reason, message string) {
	o.configValid = metav1.Condition{Type: ConditionConfigValid, Status: metav1.ConditionFalse, Reason: reason, Message: message}
	o.notReady(ReasonConfigInvalid, message)
}

func (o *agentOutcome) notReady(reason, message string) {
	o.ready = metav1.Condition{Type: ConditionReady, Status: metav1.ConditionFalse, Reason: reason, Message: message}
}

func (r *SynapseAgentReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var agent synapsev1alpha1.SynapseAgent
	if err := r.Get(ctx, req.NamespacedName, &agent); err != nil {
		if apierrors.IsNotFound(err) {
			mAgentReady.DeleteLabelValues(req.Namespace, req.Name)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	if !agent.DeletionTimestamp.IsZero() {
		// Everything the agent owns goes with it. What stays on the nodes is
		// removed first when the agent asks for that.
		return r.finalize(ctx, &agent)
	}
	if err := r.syncCleanupFinalizer(ctx, &agent); err != nil {
		return ctrl.Result{}, err
	}

	outcome, err := r.reconcile(ctx, &agent)
	if err != nil {
		return ctrl.Result{}, err
	}
	if err := r.writeStatus(ctx, &agent, outcome); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: outcome.requeue}, nil
}

// reconcile brings the agent's objects in line with its spec, as far as it
// can. A returned error is one worth retrying; anything the user has to fix
// is reported through the outcome instead, with the running objects left as
// they are.
func (r *SynapseAgentReconciler) reconcile(ctx context.Context, agent *synapsev1alpha1.SynapseAgent) (*agentOutcome, error) {
	o := &agentOutcome{}

	var ref *synapsev1alpha1.SecretKeyReference
	if agent.Spec.Platform != nil {
		ref = agent.Spec.Platform.APIKeySecretRef
	}
	apiKey, reason, message, err := resolveAPIKey(ctx, r.Client, agent.Namespace, ref)
	if err != nil {
		return nil, err
	}
	if reason != "" {
		o.invalid(reason, message)
		return o, nil
	}

	headerSecrets, reason, message, err := resolveOTLPHeaders(ctx, r.Client, agent.Namespace, &agent.Spec)
	if err != nil {
		return nil, err
	}
	if reason != "" {
		o.invalid(reason, message)
		return o, nil
	}

	var ruleSources []synapsev1alpha1.AgentIDSRuleSource
	if agent.Spec.IDS != nil {
		ruleSources = agent.Spec.IDS.Rules
	}
	rules, reason, message, err := resolveAgentRules(ctx, ruleReaders{configMaps: r.ruleReader(), secrets: r.Client}, agent, ruleSources)
	if err != nil {
		return nil, err
	}
	if reason != "" {
		o.invalid(reason, message)
		return o, nil
	}

	snippets, reason, message, err := resolveSnippetFiles(ctx, r.ruleReader(), agent)
	if err != nil {
		return nil, err
	}
	if reason != "" {
		o.invalid(reason, message)
		return o, nil
	}

	// A typed homeNet is rendered as it is written; the cluster is read only
	// when there is none.
	homeNet := ""
	if takesHomeNetFromCluster(agent) {
		if homeNet, err = r.clusterHomeNet(ctx); err != nil {
			return nil, err
		}
	}

	if message := validateAgentVolumes(&agent.Spec); message != "" {
		o.invalid(ReasonInvalidVolumes, message)
		return o, nil
	}

	cfg, err := RenderAgentConfig(AgentConfigInput{Agent: agent, APIKey: apiKey, HomeNet: homeNet, ClusterID: r.ClusterID, RuleFiles: agentRuleFileNames(rules), SnippetFiles: agentRuleFileNames(snippets), OTLPSecrets: headerSecrets})
	if err != nil {
		o.invalid(ReasonInvalidConfig, err.Error())
		return o, nil
	}
	if reason, message := checkAgentSecretSize(cfg.YAML, rules, snippets); reason != "" {
		o.invalid(reason, message)
		return o, nil
	}
	o.configValid = metav1.Condition{Type: ConditionConfigValid, Status: metav1.ConditionTrue, Reason: ReasonRendered,
		Message: "spec renders to a Synapse configuration"}

	o.clusterID, o.clusterKnown = clusterIDCondition(agent, r.ClusterID), true
	o.eastWest, o.eastWestKnown = eastWestCondition(agent, cfg.YAML), true
	o.egressIDS, o.egressIDSKnown = egressIDSCondition(agent, cfg.YAML), true

	objects := []client.Object{
		buildAgentConfigSecret(agent, cfg.YAML, append(slices.Clone(rules), snippets...)...),
		buildAgentServiceAccount(agent),
		buildAgentDaemonSet(agent, cfg.RestartHash),
	}
	// All of them, before any is written: half an agent is worse than none.
	// A SynapseProxy of the same name is found here too, through the
	// ServiceAccount it owns under that name.
	for _, obj := range objects {
		if inTheWay, err := objectInTheWay(ctx, r.Client, agent, "SynapseAgent", obj); err != nil {
			return nil, err
		} else if inTheWay != "" {
			o.notReady(ReasonNameCollision, inTheWay)
			o.requeue = collisionRetry
			return o, nil
		}
	}
	// The check comes last before the first write, so that a refused or
	// pending config leaves the Secret and the DaemonSet as they are.
	if held, err := r.checkConfig(ctx, agent, o, cfg.RestartHash, apiKey,
		otlpRedactions(&agent.Spec, headerSecrets), objects[0].(*corev1.Secret).Data); err != nil {
		return nil, err
	} else if held {
		return o, nil
	}
	var appliedGeneration int64
	for _, obj := range objects {
		applied, err := applyObject(ctx, r.Client, agentFieldOwner, obj)
		if err != nil {
			return nil, fmt.Errorf("apply %T %s: %w", obj, obj.GetName(), err)
		}
		if _, isDaemonSet := obj.(*appsv1.DaemonSet); isDaemonSet {
			appliedGeneration = applied.GetGeneration()
		}
	}
	o.configHash = cfg.Hash

	var ds appsv1.DaemonSet
	if err := r.Get(ctx, client.ObjectKeyFromObject(agent), &ds); err != nil {
		if !apierrors.IsNotFound(err) {
			return nil, err
		}
		// Applied a moment ago and not in the cache yet: its creation is
		// an event of its own.
		o.notReady(ReasonRollingOut, "waiting for the DaemonSet to be observed")
		return o, nil
	}
	reason, message = agentRolloutStateAt(&ds, appliedGeneration)
	if reason == ReasonApplied {
		o.ready = metav1.Condition{Type: ConditionReady, Status: metav1.ConditionTrue, Reason: reason, Message: message}
	} else {
		o.notReady(reason, message)
	}
	return o, nil
}

// checkConfig has Synapse check the candidate configuration. It reports
// whether the config is held back: the outcome then says why, and the
// running Secret and DaemonSet stay as they are.
//
// The key is the image and the RestartHash. A change Synapse reloads on its
// own is not checked: it has no startup to refuse it, and the Secret is
// written in place as before.
func (r *SynapseAgentReconciler) checkConfig(ctx context.Context, agent *synapsev1alpha1.SynapseAgent, o *agentOutcome, restartHash, apiKey string, redact []string, data map[string][]byte) (bool, error) {
	if r.Checker == nil {
		return false, nil
	}
	policy := checkPolicy(agent.Spec.ConfigCheck)
	in := agentCheckInput(agent, restartHash, apiKey, policy, data)
	in.Redact = redact
	d, err := decideCheck(ctx, r.Checker, in, agent.Status.ConfigCheck,
		meta.FindStatusCondition(agent.Status.Conditions, ConditionConfigValid))
	if err != nil {
		return false, err
	}
	o.recordCheck, o.configCheck = d.Record, d.Status
	if d.Invalid {
		o.invalid(ReasonCheckConfigFailed, d.Message)
	} else if d.Reason != "" {
		o.configValid = d.Valid()
		o.notReady(d.Reason, d.Message)
	}
	o.requeue = d.Requeue
	if d.Event != "" && r.Recorder != nil {
		r.Recorder.Event(agent, corev1.EventTypeWarning, ReasonCheckConfigNotRun, d.Event)
	}
	return d.Held, nil
}

// agentCheckInput is what checks the agent's candidate config. The check pod
// sees the whole candidate config, in a Secret of its own at the config path,
// and the user's ConfigMap and Secret volumes and the configMap, secret and
// downwardAPI sources of their projected volumes, read-only. It runs as root,
// like the agent that reads the same files, but with no capabilities, no
// hostPath, no host namespaces and no privilege. A projection of a service
// account token, a trust bundle or a pod certificate is left out: the pod
// runs under another identity than the agent's.
//
// A user volume that is mounted and that the check cannot have is named in
// Unmirrored. The volumes and mounts that are mirrored are part of the key,
// because they decide what Synapse reads.
func agentCheckInput(a *synapsev1alpha1.SynapseAgent, restartHash, apiKey string, policy synapsev1alpha1.ConfigCheckPolicy, data map[string][]byte) checkInput {
	var volumes []corev1.Volume
	whole := map[string]bool{}   // mirrored as the user wrote it
	partial := map[string]bool{} // mirrored without some sources
	for _, v := range a.Spec.Volumes {
		switch {
		case v.ConfigMap != nil || v.Secret != nil:
			volumes = append(volumes, v)
			whole[v.Name] = true
		case v.Projected != nil:
			p := v.Projected.DeepCopy()
			p.Sources = slices.DeleteFunc(p.Sources, func(src corev1.VolumeProjection) bool {
				return src.ConfigMap == nil && src.Secret == nil && src.DownwardAPI == nil
			})
			if len(p.Sources) == len(v.Projected.Sources) {
				volumes = append(volumes, v)
				whole[v.Name] = true
			} else if len(p.Sources) > 0 {
				v.Projected = p
				volumes = append(volumes, v)
				partial[v.Name] = true
			}
		}
	}
	var mounts []corev1.VolumeMount
	var unmirrored []string
	for _, m := range a.Spec.VolumeMounts {
		if whole[m.Name] || partial[m.Name] {
			m.ReadOnly = true
			mounts = append(mounts, m)
		}
	}
	for _, v := range a.Spec.Volumes {
		mounted := slices.ContainsFunc(a.Spec.VolumeMounts, func(m corev1.VolumeMount) bool { return m.Name == v.Name })
		if mounted && !whole[v.Name] {
			unmirrored = append(unmirrored, v.Name)
		}
	}
	configHash := restartHash + "/" + agentMountsHash(volumes, mounts, unmirrored)
	extraEnv := egressIDSEnv(a)
	// Added only when set, so that the other agents keep their verdict.
	for _, v := range extraEnv {
		configHash += "/" + v.Name
	}
	return checkInput{
		Owner: a, Kind: "SynapseAgent", Image: a.Spec.Image, APIKey: apiKey, Policy: policy,
		ConfigHash: configHash, ExtraEnv: extraEnv, Generation: a.Generation,
		RunAsRoot:        true,
		Unmirrored:       unmirrored,
		ImagePullSecrets: a.Spec.ImagePullSecrets, NodeSelector: agentNodeSelector(&a.Spec),
		Tolerations: agentTolerations(&a.Spec), Affinity: a.Spec.Affinity,
		Args:    []string{"--config", path.Join(agentConfigDir, agentConfigKey), "--check-config"},
		Volumes: volumes, Mounts: mounts,
		Companion: func(m metav1.ObjectMeta) client.Object {
			return &corev1.Secret{ObjectMeta: m, Type: corev1.SecretTypeOpaque, Data: data}
		},
		CompanionVolume: "config", CompanionMountPath: agentConfigDir,
	}
}

// agentMountsHash identifies what the check mounts, and what it cannot.
func agentMountsHash(volumes []corev1.Volume, mounts []corev1.VolumeMount, unmirrored []string) string {
	raw, err := json.Marshal(struct {
		Volumes    []corev1.Volume
		Mounts     []corev1.VolumeMount
		Unmirrored []string
	}{volumes, mounts, unmirrored})
	if err != nil {
		return "unhashable"
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// clusterIDCondition compares the cluster id the agent reports with the
// operator's, which the producers upload under. It is advice and nothing
// more: it never touches Ready. It is nil when there is nothing to compare,
// that is when neither id is in play or identity is not typed-enabled.
func clusterIDCondition(agent *synapsev1alpha1.SynapseAgent, operator string) *metav1.Condition {
	if !agentIdentityEnabled(&agent.Spec) {
		return nil
	}
	spec := ""
	if p := agent.Spec.Platform; p != nil && p.Identity != nil {
		spec = p.Identity.Cluster
	}
	c := metav1.Condition{Type: ConditionClusterIDMatches}
	switch {
	case spec != "" && spec == operator:
		c.Status, c.Reason = metav1.ConditionTrue, ReasonClusterMatches
		c.Message = "spec.platform.identity.cluster is the operator's cluster id"
	case spec != "":
		c.Status, c.Reason = metav1.ConditionFalse, ReasonClusterMismatch
		if operator == "" {
			c.Message = "spec.platform.identity.cluster is set, and the operator has no cluster id: the operator's producers upload to the shared path, which this agent does not read"
		} else {
			c.Message = "spec.platform.identity.cluster differs from the operator's cluster id: the operator's producers upload to another path than this agent reads"
		}
	case operator != "":
		c.Status, c.Reason = metav1.ConditionTrue, ReasonClusterFromOperator
		c.Message = "the agent takes the operator's cluster id"
	default:
		return nil
	}
	return &c
}

// clusterHomeNet is HOME_NET as the cluster's nodes and services make it.
func (r *SynapseAgentReconciler) clusterHomeNet(ctx context.Context) (string, error) {
	var nodes corev1.NodeList
	if err := r.List(ctx, &nodes); err != nil {
		return "", fmt.Errorf("list nodes: %w", err)
	}
	var services corev1.ServiceList
	if err := r.List(ctx, &services); err != nil {
		return "", fmt.Errorf("list services: %w", err)
	}
	return homeNetFromCluster(nodes.Items, services.Items), nil
}

// agentRolloutStateAt is agentRolloutState for a DaemonSet read from a cache
// that may not hold the generation the operator just applied. Until it does,
// its status describes an older template.
func agentRolloutStateAt(ds *appsv1.DaemonSet, applied int64) (reason, message string) {
	if ds.Generation < applied {
		return ReasonRollingOut, "waiting for the DaemonSet to be observed"
	}
	return agentRolloutState(ds)
}

// agentRolloutState says whether the DaemonSet runs what it was last told to,
// the way `kubectl rollout status` decides it.
func agentRolloutState(ds *appsv1.DaemonSet) (reason, message string) {
	s := ds.Status
	switch {
	case ds.Generation > s.ObservedGeneration:
		return ReasonRollingOut, "waiting for the DaemonSet to be observed"
	case s.DesiredNumberScheduled == 0:
		return ReasonNoMatchingNodes, "no node matches the node selector and tolerations"
	case s.UpdatedNumberScheduled < s.DesiredNumberScheduled:
		return ReasonRollingOut, fmt.Sprintf("%d of %d pods run the current configuration and image", s.UpdatedNumberScheduled, s.DesiredNumberScheduled)
	case s.NumberAvailable < s.DesiredNumberScheduled:
		return ReasonRollingOut, fmt.Sprintf("%d of %d pods are available", s.NumberAvailable, s.DesiredNumberScheduled)
	}
	return ReasonApplied, "the pods run the current configuration and image"
}

// writeStatus records the outcome and what the live DaemonSet shows.
func (r *SynapseAgentReconciler) writeStatus(ctx context.Context, agent *synapsev1alpha1.SynapseAgent, o *agentOutcome) error {
	before := agent.DeepCopy()
	status := &agent.Status
	previousReady := meta.FindStatusCondition(status.Conditions, ConditionReady)
	previousReason := ""
	if previousReady != nil {
		previousReason = previousReady.Reason
	}

	status.ObservedGeneration = agent.Generation
	if o.configHash != "" {
		status.ConfigHash = o.configHash
	}
	if o.recordCheck {
		status.ConfigCheck = o.configCheck
	}
	for _, c := range []metav1.Condition{o.configValid, o.ready} {
		c.ObservedGeneration = agent.Generation
		meta.SetStatusCondition(&status.Conditions, c)
	}

	if o.clusterKnown {
		if o.clusterID != nil {
			c := *o.clusterID
			c.ObservedGeneration = agent.Generation
			meta.SetStatusCondition(&status.Conditions, c)
		} else {
			meta.RemoveStatusCondition(&status.Conditions, ConditionClusterIDMatches)
		}
	}
	if o.eastWestKnown {
		if o.eastWest != nil {
			c := *o.eastWest
			c.ObservedGeneration = agent.Generation
			meta.SetStatusCondition(&status.Conditions, c)
		} else {
			meta.RemoveStatusCondition(&status.Conditions, ConditionEastWestObserved)
		}
	}
	if o.egressIDSKnown {
		if o.egressIDS != nil {
			c := *o.egressIDS
			c.ObservedGeneration = agent.Generation
			meta.SetStatusCondition(&status.Conditions, c)
		} else {
			meta.RemoveStatusCondition(&status.Conditions, ConditionEgressIDSApplied)
		}
	}

	// The running pods are reported whatever the outcome: an invalid spec
	// does not stop what is already there.
	var ds appsv1.DaemonSet
	if err := r.Get(ctx, client.ObjectKeyFromObject(agent), &ds); err == nil && metav1.IsControlledBy(&ds, agent) {
		status.DesiredNumberScheduled = ds.Status.DesiredNumberScheduled
		status.CurrentNumberScheduled = ds.Status.CurrentNumberScheduled
		status.UpdatedNumberScheduled = ds.Status.UpdatedNumberScheduled
		status.NumberReady = ds.Status.NumberReady
		status.NumberAvailable = ds.Status.NumberAvailable
		status.NumberMisscheduled = ds.Status.NumberMisscheduled
	} else if client.IgnoreNotFound(err) != nil {
		return err
	}

	ready := float64(0)
	if o.ready.Status == metav1.ConditionTrue {
		ready = 1
	}
	mAgentReady.WithLabelValues(agent.Namespace, agent.Name).Set(ready)

	if o.ready.Reason != previousReason && r.Recorder != nil {
		eventType := corev1.EventTypeNormal
		switch o.ready.Reason {
		case ReasonConfigInvalid, ReasonNameCollision, ReasonCheckConfigNotRun, ReasonCheckImageNotPulled:
			eventType = corev1.EventTypeWarning
		}
		r.Recorder.Event(agent, eventType, o.ready.Reason, o.ready.Message)
	}

	// A patch with nothing in it changes nothing on the server.
	return r.Status().Patch(ctx, agent, client.MergeFrom(before))
}

// eastWestObservation says whether the rendered config tree observes
// anything, and if not, why and what to change. It follows Synapse: both
// observer backends (tcx, af_packet) need an observe_interfaces entry that is
// not blank, and only an agent on the host network sees the node's
// interfaces. Synapse starts no observer at all when capture.enabled is false.
func eastWestObservation(tree map[string]any, hostNetwork bool) (bool, string) {
	if !hostNetwork {
		return false, "spec.hostNetwork is false: the agent sees only its own pod's network namespace, so nothing is observed; enable hostNetwork"
	}
	capture, _ := tree["capture"].(map[string]any)
	if enabled, ok := capture["enabled"].(bool); ok && !enabled {
		return false, "capture.enabled is false, so no observer starts; remove spec.config.capture.enabled"
	}
	names, _ := capture["observe_interfaces"].([]any)
	for _, n := range names {
		if name, _ := n.(string); strings.TrimSpace(name) != "" {
			return true, "the agent observes pod traffic on " + strings.TrimSpace(name)
		}
	}
	return false, "capture.observe_interfaces is empty, so the observer attaches nowhere (observe_pod_veths needs it too); set spec.capture.cni or spec.capture.observeInterfaces"
}

// egressIDSCondition says that spec.ids.egress is ignored, which Synapse does
// when network.interfaces is set. It is nil otherwise: nothing here can tell
// whether the image has the egress IDS, so there is no True.
func egressIDSCondition(agent *synapsev1alpha1.SynapseAgent, renderedYAML []byte) *metav1.Condition {
	if egressIDSEnv(agent) == nil {
		return nil
	}
	var tree struct {
		Network struct {
			Interfaces any `json:"interfaces"`
		} `json:"network"`
	}
	if err := yaml.Unmarshal(renderedYAML, &tree); err != nil || tree.Network.Interfaces == nil {
		return nil
	}
	return &metav1.Condition{
		Type: ConditionEgressIDSApplied, Status: metav1.ConditionFalse, Reason: ReasonNetworkInterfacesSet,
		Message: "Synapse ignores spec.ids.egress because spec.config sets network.interfaces; " +
			"ids_egress on an interface needs a Synapse image with the egress-ids feature, " +
			"other images refuse to start with it",
	}
}

// eastWestCondition is the advisory EastWestObserved condition, computed from
// the rendered config. It never touches Ready. It is nil unless identity is
// typed-enabled: the observer feeds the identity graph.
func eastWestCondition(agent *synapsev1alpha1.SynapseAgent, renderedYAML []byte) *metav1.Condition {
	if !agentIdentityEnabled(&agent.Spec) {
		return nil
	}
	var tree map[string]any
	if err := yaml.Unmarshal(renderedYAML, &tree); err != nil {
		return nil
	}
	c := metav1.Condition{Type: ConditionEastWestObserved}
	if ok, message := eastWestObservation(tree, agentHostNetwork(&agent.Spec)); ok {
		c.Status, c.Reason, c.Message = metav1.ConditionTrue, ReasonObserving, message
	} else {
		c.Status, c.Reason, c.Message = metav1.ConditionFalse, ReasonNothingObserved, message
	}
	return &c
}
