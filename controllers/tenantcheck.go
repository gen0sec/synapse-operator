package controllers

import (
	"context"
	"errors"
	"sort"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// tenantClaim is the tenant ConfigMap a host chose, and who chose it.
type tenantClaim struct {
	cm   types.NamespacedName
	from string
	// obj is the Ingress or HTTPRoute that carries the annotation.
	obj client.Object
}

// passedTenantSet is a tenant ConfigMap whose pages passed their check, and
// the hosts that chose it.
type passedTenantSet struct {
	Namespace, Name, ID string
	Hosts               []string
	Set                 *responsePageSet
	// Created is the creation time of the ConfigMap; the newest set is
	// dropped first when the routes ConfigMap is full.
	Created time.Time
}

// tenantStep admits the tenant ConfigMaps the hosts of a render chose. Each
// is checked by its own Job, one at a time, and only a set that passed is
// handed on in renderModel.tenantPassed.
type tenantStep struct {
	client   client.Client
	reader   client.Reader
	checker  Checker
	recorder record.EventRecorder
	proxy    *synapsev1alpha1.SynapseProxy

	// Requeue is when to look again; zero means nothing is waiting.
	Requeue time.Duration

	inputs     *tenantInputs
	inputsDone bool

	// now is the clock; nil means time.Now.
	now func() time.Time
}

// tenantInputs is what a tenant check runs against: the proxy's config.
type tenantInputs struct {
	secretName, apiKey string
	redact             []string
}

func (s *tenantStep) clock() time.Time {
	if s.now != nil {
		return s.now()
	}
	return time.Now()
}

func (s *tenantStep) want(d time.Duration) {
	if s.Requeue == 0 || d < s.Requeue {
		s.Requeue = d
	}
}

func (s *tenantStep) warn(obj client.Object, reason, msgFmt string, args ...any) {
	if s.recorder == nil {
		return
	}
	var target client.Object = s.proxy
	if obj != nil {
		target = obj
	}
	s.recorder.Eventf(target, corev1.EventTypeWarning, reason, msgFmt, args...)
}

// loadInputs reads the config Secret and API key a check mounts. nil means
// the proxy has no config to check against yet.
func (s *tenantStep) loadInputs(ctx context.Context) (*tenantInputs, error) {
	if s.inputsDone {
		return s.inputs, nil
	}
	s.inputsDone = true
	p := s.proxy
	var deploy appsv1.Deployment
	if err := s.reader.Get(ctx, client.ObjectKeyFromObject(p), &deploy); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	name := configSecretName(&deploy)
	if name == "" {
		return nil, nil
	}
	var secret corev1.Secret
	if err := s.reader.Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: name}, &secret); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	var ref *synapsev1alpha1.SecretKeyReference
	if p.Spec.Platform != nil {
		ref = p.Spec.Platform.APIKeySecretRef
	}
	apiKey, _, msg, err := resolveAPIKey(ctx, s.reader, p.Namespace, ref)
	if err != nil {
		return nil, err
	}
	if msg != "" {
		apiKey = ""
	}
	s.inputs = &tenantInputs{secretName: name, apiKey: apiKey, redact: proxyConfigRedactions(secret.Data[proxyConfigKey])}
	return s.inputs, nil
}

func (s *tenantStep) checkInput(ts *tenantSet, in *tenantInputs) checkInput {
	pages := &responsePageSet{Sets: ts.Set.Sets, Files: ts.Set.Files}
	ci := proxyCheckInput(s.proxy, in.secretName, "", in.apiKey, synapsev1alpha1.ConfigCheckRequired, pages)
	ci.Part = proxyPartTenantPagesCheck
	ci.Redact = in.redact
	ci.ConfigHash += ":" + in.secretName + ":" + ts.ID + ":" + ts.Hash
	ci.RetryNotRun = true
	return ci
}

// Run reads the claims of m, checks the sets that need it and sets
// m.tenantPassed. A Failed verdict is kept in the ledger, because the Job that
// gave it is soon deleted. A set that could not be checked is kept as NotRun
// and left alone for checkNotRunRetry, so that only a running check holds the
// one-Job slot.
func (s *tenantStep) Run(ctx context.Context, m *renderModel) error {
	s.Requeue = 0
	m.tenantPassed = nil

	hosts := map[types.NamespacedName][]string{}
	for host, c := range m.hostTenantPages {
		if _, ok := m.hosts[host]; ok {
			hosts[c.cm] = append(hosts[c.cm], host)
		}
	}
	cms := make([]types.NamespacedName, 0, len(hosts))
	for k, hs := range hosts {
		sort.Strings(hs)
		cms = append(cms, k)
	}
	sort.Slice(cms, func(i, j int) bool { return cms[i].String() < cms[j].String() })

	ledger, exists, err := readTenantLedger(ctx, s.reader, s.proxy)
	if errors.Is(err, errLedgerTaken) {
		s.warn(nil, "TenantPagesLedgerTaken", "the tenant pages ledger %s: %v; no tenant pages are used", proxyTenantPagesName(s.proxy).Name, err)
		return nil
	}
	if err != nil {
		return err
	}

	next := tenantLedger{}
	busy := false
	for _, k := range cms {
		id := k.Namespace + "/" + k.Name
		var cm corev1.ConfigMap
		if err := s.reader.Get(ctx, k, &cm); err != nil {
			if !apierrors.IsNotFound(err) {
				return err
			}
			s.warn(nil, ReasonResponsePagesSourceNotFound, "the tenant ConfigMap %s does not exist; its pages are not used", id)
			continue
		}
		ts, unknown, reason, message := resolveTenantPages(&cm)
		if len(unknown) > 0 {
			s.warn(&cm, "TenantPagesKeysIgnored", "ConfigMap %s: the keys %s are not page files and are ignored", id, strings.Join(unknown, ", "))
		}
		if reason != "" {
			s.warn(&cm, reason, "%s; its pages are not used", message)
			continue
		}

		entry := ledger[id]
		if entry.Hash != ts.Hash {
			entry = tenantEntry{Hash: ts.Hash}
		}
		in, err := s.loadInputs(ctx)
		if err != nil {
			return err
		}
		if in == nil {
			s.want(checkPendingRetry)
			next[id] = entry
			s.admit(m, ts, hosts[k], entry)
			continue
		}
		ci := s.checkInput(ts, in)
		key, pod := ci.Key(), ci.podHash()
		// An entry without a pod hash keeps its wait.
		samePod := entry.NotRunPod == "" || entry.NotRunPod == pod
		if entry.Result == tenantNotRun && entry.Key == key {
			at, err := time.Parse(time.RFC3339, entry.NotRunAt)
			if wait := checkNotRunRetry - s.clock().Sub(at); samePod && err == nil && wait > 0 {
				next[id] = entry
				s.want(wait)
				continue
			}
			entry = tenantEntry{Hash: ts.Hash}
		}
		if entry.Result == tenantPassed && entry.NotRunKey == key && entry.Key != key {
			at, err := time.Parse(time.RFC3339, entry.NotRunAt)
			if wait := checkNotRunRetry - s.clock().Sub(at); samePod && err == nil && wait > 0 {
				next[id] = entry
				s.admit(m, ts, hosts[k], entry)
				s.want(wait)
				continue
			}
			entry.NotRunKey, entry.NotRunAt, entry.NotRunPod = "", "", ""
		}
		if entry.Result != "" && entry.Key == key {
			next[id] = entry
			s.admit(m, ts, hosts[k], entry)
			continue
		}
		if busy {
			next[id] = entry
			s.admit(m, ts, hosts[k], entry)
			s.want(checkPendingRetry)
			continue
		}
		res, err := s.checker.Check(ctx, ci)
		if err != nil {
			return err
		}
		res = ci.judge(res)
		switch res.State {
		case checkPassed:
			entry = tenantEntry{Hash: ts.Hash, Key: key, Result: tenantPassed}
		case checkFailed:
			entry = tenantEntry{Hash: ts.Hash, Key: key, Result: tenantFailed}
			s.warn(&cm, ReasonCheckConfigFailed, "the pages of ConfigMap %s were refused by the configuration check; see the events of SynapseProxy %s", id, s.proxy.Name)
			s.warn(nil, ReasonCheckConfigFailed, "the pages of ConfigMap %s were refused: %s", id, res.Message)
		case checkPending:
			busy = true
			s.want(checkPendingRetry)
		case checkNotRun:
			at := s.clock().UTC().Format(time.RFC3339)
			stays := entry.Result == tenantPassed
			if stays {
				entry.NotRunKey, entry.NotRunAt, entry.NotRunPod = key, at, pod
			} else {
				entry = tenantEntry{Hash: ts.Hash, Key: key, Result: tenantNotRun, NotRunAt: at, NotRunPod: pod}
			}
			s.want(checkNotRunRetry)
			s.warn(&cm, ReasonCheckConfigNotRun, "the pages of ConfigMap %s could not be checked yet; see the events of SynapseProxy %s", id, s.proxy.Name)
			if stays {
				s.warn(nil, ReasonCheckConfigNotRun, "the pages of ConfigMap %s could not be checked again; the pages that passed before stay in use: %s", id, res.Message)
			} else {
				s.warn(nil, ReasonCheckConfigNotRun, "the pages of ConfigMap %s could not be checked and are not used: %s", id, res.Message)
			}
		default:
			busy = true
			s.want(checkNotRunRetry)
		}
		next[id] = entry
		s.admit(m, ts, hosts[k], entry)
	}

	if !exists && len(next) == 0 {
		return nil
	}
	if !ledgerEqual(ledger, next) {
		if err := writeTenantLedger(ctx, s.client, s.proxy, next); err != nil {
			return err
		}
	}
	sort.Slice(m.tenantPassed, func(i, j int) bool {
		a, b := m.tenantPassed[i], m.tenantPassed[j]
		return a.Namespace+"/"+a.Name < b.Namespace+"/"+b.Name
	})
	return nil
}

// admit hands ts on when its ledger entry says it passed.
func (s *tenantStep) admit(m *renderModel, ts *tenantSet, hosts []string, e tenantEntry) {
	if e.Result != tenantPassed || e.Hash != ts.Hash {
		return
	}
	m.tenantPassed = append(m.tenantPassed, passedTenantSet{Namespace: ts.Namespace, Name: ts.Name, ID: ts.ID, Hosts: hosts, Set: ts.Set, Created: ts.Created})
}

func ledgerEqual(a, b tenantLedger) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || v != w {
			return false
		}
	}
	return true
}
