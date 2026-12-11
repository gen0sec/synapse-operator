package controllers

import (
	"cmp"
	"fmt"
	"net"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"
	gwv1beta1 "sigs.k8s.io/gateway-api/apis/v1beta1"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// Gateway API for a SynapseProxy.
//
// A GatewayClass of ours whose parametersRef names a SynapseProxy hands its
// Gateways to that proxy, as an IngressClass hands over its Ingresses. The
// HTTPRoutes attached to those Gateways become routes of the proxy.
//
// The rule throughout: what is programmed is what was asked for, and what
// cannot be is said in the object's status. Nothing is served more broadly
// than written, and nothing is dropped without a condition saying so. Synapse
// routes on host, path, method, headers and the query string. Of the
// filters it has the ones that change headers.
//
// The routes are written for a Synapse that tries a host's expressions in
// the order of their keys, takes them in a v2 file, and has an expression
// route's own headers follow its requests: 0.8.8 or newer.
//
// What cannot be done is one of two things; see rules. A rule that cannot be
// carried out keeps its requests, which are then answered with an error. A
// match that cannot be evaluated is left out.
//
// These follow from how Synapse routes, and are not per the API:
//   - Routes belong to a host, not to a listener. One attached to a single
//     listener of a Gateway is served on every listener of the proxy.
//   - There is no host that stands for every other. A route has to end up
//     with a host name, its own or its listener's.
//   - A host is written as plain paths or as expressions; see
//     emitGatewayMatches.

// gatewayInputs is what one translation reads: everything of the kinds
// involved, as listed, and lookups for what is referred to by name.
type gatewayInputs struct {
	proxy    *synapsev1alpha1.SynapseProxy
	classes  []gwv1.GatewayClass
	gateways []gwv1.Gateway
	routes   []gwv1.HTTPRoute
	grants   []gwv1beta1.ReferenceGrant
	// namespaces maps each namespace to its labels, for the listeners that
	// choose by them which namespaces may attach routes.
	namespaces map[string]map[string]string
	// service and secret return nil for what does not exist.
	service func(namespace, name string) *corev1.Service
	secret  func(namespace, name string) *corev1.Secret
	// addresses is where the proxy is reached.
	addresses     []string
	clusterDomain string
	// live holds every SynapseProxy there is, and scope the namespace the
	// operator is limited to, or "". The translation reads neither; they
	// are for telling what of ours nothing serves any more.
	live  map[types.NamespacedName]bool
	scope string
}

// gatewayStatuses is what the translation found out about each object, in
// the shape its status takes.
type gatewayStatuses struct {
	classes  map[string][]metav1.Condition
	gateways map[types.NamespacedName]gwv1.GatewayStatus
	// routes holds, per route, the status of the parents that are ours. A
	// route none of whose parents is ours is not in it.
	routes map[types.NamespacedName][]gwv1.RouteParentStatus
	// routeSwitchRefused holds, per route, the route-switch annotations
	// whose value is not true or false.
	routeSwitchRefused map[types.NamespacedName][]string
	// annotationRefused holds, per route, what its annotations ask for that
	// an HTTPRoute of a SynapseProxy Gateway says another way, or cannot carry.
	annotationRefused map[types.NamespacedName][]string
	// annotationEvents holds, per route, what its header, redirect and
	// upstream TLS annotations ask for that is not carried out.
	annotationEvents map[types.NamespacedName][]gwEvent
	// programmed holds, per attached route, what the caller settles after
	// the translation: what needs the cluster (a CA Secret) or the rest of the
	// render (a host's HSTS).
	programmed map[types.NamespacedName]*gwProgrammed
}

// gwProgrammed is what an attached HTTPRoute got programmed.
type gwProgrammed struct {
	// ann is what its annotations say, read as an Ingress's are.
	ann annSettings
	// routes are the routes written for it, each on the host it is under.
	routes []gwProgrammedRoute
	// claimNS is, per host, the namespace of the Gateway it attached with.
	claimNS map[string]string
}

type gwProgrammedRoute struct {
	host string
	rc   *routeCfg
}

// hosts are the hosts a route was written on, in order.
func (p *gwProgrammed) hosts() []string {
	var out []string
	for _, r := range p.routes {
		if !slices.Contains(out, r.host) {
			out = append(out, r.host)
		}
	}
	slices.Sort(out)
	return out
}

// gwEvent is a Warning to raise on an HTTPRoute.
type gwEvent struct{ reason, message string }

const (
	// reasonHostnameConflict is ours: the API has no reason for a host that
	// something of another kind already routes.
	reasonHostnameConflict = "HostnameConflict"

	gatewayGroup = gwv1.GroupName
)

// boundGatewayClasses returns the names of the GatewayClasses that hand
// their Gateways to proxy.
func boundGatewayClasses(classes []gwv1.GatewayClass, proxy *synapsev1alpha1.SynapseProxy) map[string]bool {
	bound := map[string]bool{}
	for i := range classes {
		if named, ok := classProxy(&classes[i]); ok && named == client.ObjectKeyFromObject(proxy) {
			bound[classes[i].Name] = true
		}
	}
	return bound
}

// classProxy returns the SynapseProxy a GatewayClass hands its Gateways to,
// and false for a class that is not ours or names none.
func classProxy(gc *gwv1.GatewayClass) (types.NamespacedName, bool) {
	p := gc.Spec.ParametersRef
	if string(gc.Spec.ControllerName) != ControllerName || p == nil {
		return types.NamespacedName{}, false
	}
	if string(p.Group) != synapsev1alpha1.GroupVersion.Group || string(p.Kind) != "SynapseProxy" {
		return types.NamespacedName{}, false
	}
	// A SynapseProxy is namespaced; a reference without a namespace names
	// none.
	if p.Namespace == nil {
		return types.NamespacedName{}, false
	}
	return types.NamespacedName{Namespace: string(*p.Namespace), Name: p.Name}, true
}

// unserved returns what of ours no proxy serves: the classes that name a
// SynapseProxy that is not there, each with the name it gives, and the
// Gateways of those classes. Their status was written while a proxy served
// them, and nothing else will take it back.
//
// An operator limited to a namespace (scope) sees the proxies of that one
// only. A proxy it does not see elsewhere is not one that is gone.
func unserved(classes []gwv1.GatewayClass, gateways []gwv1.Gateway, live map[types.NamespacedName]bool, scope string) (map[string]types.NamespacedName, map[types.NamespacedName]bool) {
	orphanClasses := map[string]types.NamespacedName{}
	for i := range classes {
		named, ok := classProxy(&classes[i])
		if ok && !live[named] && (scope == "" || named.Namespace == scope) {
			orphanClasses[classes[i].Name] = named
		}
	}
	orphanGateways := map[types.NamespacedName]bool{}
	for i := range gateways {
		if _, orphan := orphanClasses[string(gateways[i].Spec.GatewayClassName)]; orphan {
			orphanGateways[client.ObjectKeyFromObject(&gateways[i])] = true
		}
	}
	return orphanClasses, orphanGateways
}

func condition(kind string, ok bool, reason, message string, generation int64) metav1.Condition {
	status := metav1.ConditionFalse
	if ok {
		status = metav1.ConditionTrue
	}
	return metav1.Condition{Type: kind, Status: status, Reason: reason, Message: message, ObservedGeneration: generation}
}

// gwListener is a Gateway's listener as far as the proxy can serve it.
type gwListener struct {
	spec *gwv1.Listener
	// usable says the proxy listens there and what it needs is in place.
	usable   bool
	hostname string
	attached int32
}

// gwMatch is one way a request can match one rule, on one host.
type gwMatch struct {
	host  string
	kind  gwv1.PathMatchType
	value string
	// regex is a regular expression's value as it is written for Synapse.
	regex  string
	method string
	// conditions are what it asks of the headers and the query string.
	conditions gwConditions

	// refused says the rule cannot be carried out. The match takes its
	// place among the host's, and no route is written for it.
	refused bool
	servers []backend
	headers gwHeaders
	// forwardedFor and circuitBreaker are the route's switches.
	forwardedFor, circuitBreaker *bool
	// conn is what the route's annotations say of the connection.
	conn connSettings
	// redirect and upstreamTLS are what the route's annotations say of its
	// redirect and of its TLS to the back-end; ssl is backend-protocol.
	redirectStatus   *uint64
	redirectLocation string
	ssl              *bool
	upstreamTLS      *upstreamTLSCfg
	// what names the match in a message: "rule 0, match 1".
	what string

	// For telling apart two matches that are equally specific: the older
	// route wins, then the one that sorts first by name, then the order
	// they are written in.
	created  metav1.Time
	route    types.NamespacedName
	position int
}

// translateGateways adds to m the routes and certificates of the Gateways
// handed to in.proxy, and returns the status of every object it looked at.
// It is a function of its inputs: the order they are listed in does not
// change the result.
func translateGateways(in gatewayInputs, m *renderModel) gatewayStatuses {
	out := gatewayStatuses{
		classes:  map[string][]metav1.Condition{},
		gateways: map[types.NamespacedName]gwv1.GatewayStatus{},
		routes:   map[types.NamespacedName][]gwv1.RouteParentStatus{},

		routeSwitchRefused: map[types.NamespacedName][]string{},
		annotationRefused:  map[types.NamespacedName][]string{},
		annotationEvents:   map[types.NamespacedName][]gwEvent{},
		programmed:         map[types.NamespacedName]*gwProgrammed{},
	}
	bound := boundGatewayClasses(in.classes, in.proxy)
	for i := range in.classes {
		if gc := &in.classes[i]; bound[gc.Name] {
			out.classes[gc.Name] = []metav1.Condition{condition(string(gwv1.GatewayClassConditionStatusAccepted), true,
				string(gwv1.GatewayClassReasonAccepted), "served by SynapseProxy "+in.proxy.Namespace+"/"+in.proxy.Name, gc.Generation)}
		}
	}

	// Hosts something else routes already: Ingresses are rendered first.
	taken := map[string]bool{}
	for host := range m.hosts {
		taken[host] = true
	}
	for host := range m.passthroughHosts {
		taken[host] = true
	}

	listeners := map[types.NamespacedName][]*gwListener{}
	gateways := map[types.NamespacedName]*gwv1.Gateway{}
	for i := range in.gateways {
		gw := &in.gateways[i]
		if !bound[string(gw.Spec.GatewayClassName)] {
			continue
		}
		key := types.NamespacedName{Namespace: gw.Namespace, Name: gw.Name}
		gateways[key] = gw
		for j := range gw.Spec.Listeners {
			listeners[key] = append(listeners[key], &gwListener{spec: &gw.Spec.Listeners[j]})
		}
	}

	// Listener status is filled in after the routes, which is when it is
	// known how many attached; whether a listener is usable is needed first.
	listenerConditions := map[*gwListener][]metav1.Condition{}
	for _, key := range sortedKeys(gateways) {
		gw := gateways[key]
		_, refusal := gatewayProblem(gw)
		for _, l := range listeners[key] {
			l.usable, listenerConditions[l] = in.listener(gw, l, m, refusal)
			if l.spec.Hostname != nil {
				l.hostname = strings.ToLower(string(*l.spec.Hostname))
			}
		}
	}

	// What a route's rules come to is known once every route's matches on
	// a host are seen together, so the routes are gone through twice.
	type attached struct {
		rt       *gwv1.HTTPRoute
		parents  []gwv1.RouteParentStatus
		accepted []int
		hosts    int
		// conflicts are, per parent, the hosts left out of it and why.
		conflicts [][]string
		partial   []string
		rules     ruleSet
		// claimNS is, per host, the namespace of the first Gateway the
		// route attached to it through.
		claimNS map[string]string
	}
	var all []attached
	foreign := map[string]bool{}
	// In any order: the matches are put in theirs when they are emitted.
	var matches []gwMatch
	for i := range in.routes {
		rt := &in.routes[i]
		var parents []gwv1.RouteParentStatus
		hosts := map[string]bool{}
		var accepted []int
		var partial []string
		var conflicts [][]string
		claimNS := map[string]string{}
		for _, ref := range rt.Spec.ParentRefs {
			gwKey, ok := parentGateway(rt, ref)
			if !ok || gateways[gwKey] == nil {
				continue
			}
			attach := in.attach(rt, ref, listeners[gwKey], func(host, listener string) string {
				switch {
				case taken[host]:
					return conflictIngress
				case !m.owners.allows(host, gwKey.Namespace):
					return conflictNamespace
				case rt.Namespace != gwKey.Namespace && m.owners.namesMoreSpecifically(gwKey.Namespace, host, listener):
					return conflictNamed
				}
				return ""
			})
			conflicts = append(conflicts, attach.conflicts)
			for host := range attach.hosts {
				hosts[host] = true
				if _, ok := claimNS[host]; !ok {
					claimNS[host] = gwKey.Namespace
				}
				if rt.Namespace != gwKey.Namespace {
					foreign[hostKey(host)] = true
				}
			}
			if attach.reason == "" {
				accepted = append(accepted, len(parents))
			}
			if attach.note != "" && !slices.Contains(partial, attach.note) {
				partial = append(partial, attach.note)
			}
			parents = append(parents, gwv1.RouteParentStatus{
				ParentRef:      ref,
				ControllerName: gwv1.GatewayController(ControllerName),
				Conditions: []metav1.Condition{condition(string(gwv1.RouteConditionAccepted), attach.reason == "",
					cmp.Or(attach.reason, string(gwv1.RouteReasonAccepted)), cmp.Or(attach.message, "attached"), rt.Generation)},
			})
		}
		if len(parents) == 0 {
			continue
		}

		rules := in.rules(rt, sortedKeys(hosts))
		matches = append(matches, rules.matches...)
		all = append(all, attached{rt: rt, parents: parents, accepted: accepted, hosts: len(hosts), conflicts: conflicts, partial: partial, rules: rules, claimNS: claimNS})
	}
	served, written := emitGatewayMatches(m, matches)
	m.foreignWild = foreign

	for _, a := range all {
		rt, parents, rules := a.rt, a.parents, a.rules
		key := types.NamespacedName{Namespace: rt.Namespace, Name: rt.Name}
		notes := slices.Concat(rules.unsupported, a.partial)
		if len(rules.routeSwitchRefused) > 0 {
			out.routeSwitchRefused[key] = rules.routeSwitchRefused
		}
		if len(rules.annotationRefused) > 0 {
			out.annotationRefused[key] = rules.annotationRefused
		}
		if len(rules.events) > 0 {
			out.annotationEvents[key] = rules.events
		}
		out.programmed[key] = &gwProgrammed{ann: rules.ann, routes: written[key], claimNS: a.claimNS}
		for _, n := range a.accepted {
			p := &parents[n]
			switch {
			case served[key] == 0 && len(notes) > 0:
				p.Conditions[0] = condition(string(gwv1.RouteConditionAccepted), false, string(gwv1.RouteReasonUnsupportedValue),
					strings.Join(notes, "; "), rt.Generation)
			case len(notes) > 0 || len(a.conflicts[n]) > 0:
				said := slices.Concat(notes, a.conflicts[n])
				p.Conditions = append(p.Conditions, condition(string(gwv1.RouteConditionPartiallyInvalid), true,
					string(gwv1.RouteReasonUnsupportedValue), "not programmed: "+strings.Join(said, "; "), rt.Generation))
			}
		}
		for n := range parents {
			resolved := condition(string(gwv1.RouteConditionResolvedRefs), rules.refReason == "",
				cmp.Or(rules.refReason, string(gwv1.RouteReasonResolvedRefs)), cmp.Or(rules.refMessage, "every backend was found"), rt.Generation)
			parents[n].Conditions = append(parents[n].Conditions, resolved)
		}
		out.routes[key] = parents
	}

	for _, key := range sortedKeys(gateways) {
		gw := gateways[key]
		status := gwv1.GatewayStatus{}
		usable := 0
		for _, l := range listeners[key] {
			if l.usable {
				usable++
			}
			status.Listeners = append(status.Listeners, gwv1.ListenerStatus{
				Name:           l.spec.Name,
				SupportedKinds: []gwv1.RouteGroupKind{{Group: ptrTo(gwv1.Group(gatewayGroup)), Kind: "HTTPRoute"}},
				AttachedRoutes: l.attached,
				Conditions:     listenerConditions[l],
			})
		}
		reason, refusal := gatewayProblem(gw)
		switch {
		case refusal != "":
			status.Conditions = append(status.Conditions, condition(string(gwv1.GatewayConditionAccepted), false,
				string(reason), refusal, gw.Generation))
		case usable == 0:
			status.Conditions = append(status.Conditions, condition(string(gwv1.GatewayConditionAccepted), false,
				string(gwv1.GatewayReasonListenersNotValid), "the proxy can serve none of the listeners", gw.Generation))
		case usable < len(listeners[key]):
			status.Conditions = append(status.Conditions, condition(string(gwv1.GatewayConditionAccepted), true,
				string(gwv1.GatewayReasonListenersNotValid), "the proxy can serve some of the listeners; see each one", gw.Generation))
		default:
			status.Conditions = append(status.Conditions, condition(string(gwv1.GatewayConditionAccepted), true,
				string(gwv1.GatewayReasonAccepted), "served by SynapseProxy "+in.proxy.Namespace+"/"+in.proxy.Name, gw.Generation))
		}
		switch {
		case usable == 0:
			status.Conditions = append(status.Conditions, condition(string(gwv1.GatewayConditionProgrammed), false,
				string(gwv1.GatewayReasonInvalid), "no listener is programmed", gw.Generation))
		case len(in.addresses) == 0:
			status.Conditions = append(status.Conditions, condition(string(gwv1.GatewayConditionProgrammed), false,
				string(gwv1.GatewayReasonAddressNotAssigned), "the proxy's Service has no address yet", gw.Generation))
		default:
			status.Conditions = append(status.Conditions, condition(string(gwv1.GatewayConditionProgrammed), true,
				string(gwv1.GatewayReasonProgrammed), "rendered into the proxy's routes", gw.Generation))
		}
		for _, a := range in.addresses {
			kind := gwv1.HostnameAddressType
			if net.ParseIP(a) != nil {
				kind = gwv1.IPAddressType
			}
			status.Addresses = append(status.Addresses, gwv1.GatewayStatusAddress{Type: &kind, Value: a})
		}
		out.gateways[key] = status
	}
	return out
}

func ptrTo[T any](v T) *T { return &v }

// sortedKeys returns a map's keys in the order they print in.
func sortedKeys[K comparable, V any](m map[K]V) []K {
	keys := make([]K, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b K) int { return cmp.Compare(fmt.Sprint(a), fmt.Sprint(b)) })
	return keys
}

// listener says whether the proxy can serve a Gateway's listener, with the
// conditions that go into its status. A usable HTTPS listener's certificates
// are added to m.
//
// refusal is what the Gateway as a whole asks for that is not done, when
// there is such a thing: none of its listeners is then served.
func (in gatewayInputs) listener(gw *gwv1.Gateway, l *gwListener, m *renderModel, refusal string) (bool, []metav1.Condition) {
	spec := l.spec
	refs := condition(string(gwv1.ListenerConditionResolvedRefs), true, string(gwv1.ListenerReasonResolvedRefs), "nothing is missing", gw.Generation)
	// finish puts the three conditions together. A listener is programmed
	// when it is accepted and nothing it needs is missing.
	finish := func(reason gwv1.ListenerConditionReason, message string, missing bool) (bool, []metav1.Condition) {
		ok := reason == gwv1.ListenerReasonAccepted
		accepted := condition(string(gwv1.ListenerConditionAccepted), ok, string(reason), message, gw.Generation)
		usable := ok && !missing
		programmed := condition(string(gwv1.ListenerConditionProgrammed), usable, string(gwv1.ListenerReasonProgrammed), "rendered into the proxy's routes", gw.Generation)
		if !usable {
			programmed.Reason, programmed.Message = string(gwv1.ListenerReasonInvalid), "not programmed; see the other conditions"
		}
		return usable, []metav1.Condition{accepted, refs, programmed}
	}

	if refusal != "" {
		return finish(gwv1.ListenerReasonUnsupportedValue, "the Gateway is not served: "+refusal, false)
	}
	var want string
	switch spec.Protocol {
	case gwv1.HTTPProtocolType:
		want = "HTTP"
	case gwv1.HTTPSProtocolType:
		want = "TLS"
	default:
		return finish(gwv1.ListenerReasonUnsupportedProtocol, fmt.Sprintf("protocol %s is not served; HTTP and HTTPS are", spec.Protocol), false)
	}
	if !slices.ContainsFunc(in.proxy.Spec.Listeners, func(pl synapsev1alpha1.Listener) bool {
		return pl.Port == int32(spec.Port) && pl.Protocol == want
	}) {
		return finish(gwv1.ListenerReasonPortUnavailable, fmt.Sprintf("the SynapseProxy has no %s listener on port %d", want, spec.Port), false)
	}
	if spec.TLS != nil && spec.TLS.Mode != nil && *spec.TLS.Mode != gwv1.TLSModeTerminate {
		return finish(gwv1.ListenerReasonUnsupportedValue, "TLS is terminated at the proxy; passing it through is not served", false)
	}
	// Neither is something to leave out quietly: a listener that was to
	// ask clients for a certificate and does not is open to everyone.
	if spec.TLS != nil && len(spec.TLS.Options) > 0 {
		return finish(gwv1.ListenerReasonUnsupportedValue, "TLS options are not supported", false)
	}
	if spec.Protocol == gwv1.HTTPSProtocolType && asksForClientCertificates(gw) {
		return finish(gwv1.ListenerReasonUnsupportedValue,
			"the Gateway asks for client certificates (spec.tls.frontend), and the proxy validates none", false)
	}
	// A host that belongs to another namespace is not this listener's: it
	// serves nothing, and its certificates are not added.
	if spec.Hostname != nil && !m.owners.allows(string(*spec.Hostname), gw.Namespace) {
		return finish(gwv1.ListenerReasonHostnameConflict, "the hostname belongs to another namespace", false)
	}
	// Reported, and no more: the HTTPRoutes it also allows still attach.
	if kinds := allowedKinds(spec); kinds != "" {
		refs = condition(string(gwv1.ListenerConditionResolvedRefs), false, string(gwv1.ListenerReasonInvalidRouteKinds), kinds, gw.Generation)
	}
	if spec.Protocol != gwv1.HTTPSProtocolType {
		return finish(gwv1.ListenerReasonAccepted, "served by the proxy", false)
	}

	if spec.TLS == nil || len(spec.TLS.CertificateRefs) == 0 {
		refs = condition(string(gwv1.ListenerConditionResolvedRefs), false, string(gwv1.ListenerReasonInvalidCertificateRef), "an HTTPS listener needs a certificate", gw.Generation)
		return finish(gwv1.ListenerReasonAccepted, "served by the proxy", true)
	}
	type certificate struct{ namespace, name string }
	var certificates []certificate
	for _, ref := range spec.TLS.CertificateRefs {
		ns := gw.Namespace
		if ref.Namespace != nil {
			ns = string(*ref.Namespace)
		}
		reason, message := gwv1.ListenerConditionReason(""), ""
		switch {
		case (ref.Group != nil && *ref.Group != "" && *ref.Group != "core") || (ref.Kind != nil && *ref.Kind != "Secret"):
			reason, message = gwv1.ListenerReasonInvalidCertificateRef, "a certificate has to be a Secret"
		case ns != gw.Namespace && !in.granted(gatewayGroup, "Gateway", gw.Namespace, "", "Secret", ns, string(ref.Name)):
			reason, message = gwv1.ListenerReasonRefNotPermitted,
				fmt.Sprintf("no ReferenceGrant in %s lets a Gateway in %s use Secret %s", ns, gw.Namespace, ref.Name)
		default:
			sec := in.secret(ns, string(ref.Name))
			if sec == nil || sec.Type != corev1.SecretTypeTLS || len(sec.Data[corev1.TLSCertKey]) == 0 || len(sec.Data[corev1.TLSPrivateKeyKey]) == 0 {
				reason, message = gwv1.ListenerReasonInvalidCertificateRef, fmt.Sprintf("Secret %s/%s is not a TLS Secret with a certificate and a key", ns, ref.Name)
			}
		}
		if reason != "" {
			// One certificate that cannot be used leaves the listener
			// without any: half of what was asked for is not served.
			refs = condition(string(gwv1.ListenerConditionResolvedRefs), false, string(reason), message, gw.Generation)
			return finish(gwv1.ListenerReasonAccepted, "served by the proxy", true)
		}
		certificates = append(certificates, certificate{ns, string(ref.Name)})
	}
	host := ""
	if spec.Hostname != nil {
		host = strings.ToLower(string(*spec.Hostname))
	}
	for _, c := range certificates {
		if stem, hostBound := certStem(host, c.namespace, c.name); hostBound {
			m.addCert(host, stem, c.namespace, c.name, gw)
		} else {
			m.addCert("", stem, c.namespace, c.name, gw)
		}
	}
	return finish(gwv1.ListenerReasonAccepted, "served by the proxy", false)
}

// gatewayProblem returns what a Gateway asks for that is not done and that
// all of it depends on, as the reason and the message of its Accepted
// condition; or two empty strings.
func gatewayProblem(gw *gwv1.Gateway) (gwv1.GatewayConditionReason, string) {
	switch spec := gw.Spec; {
	case len(spec.Addresses) > 0:
		return gwv1.GatewayReasonUnsupportedAddress, "spec.addresses is not supported: the addresses are those of the proxy's Service"
	case spec.Infrastructure != nil && spec.Infrastructure.ParametersRef != nil:
		return gwv1.GatewayReasonInvalidParameters, "spec.infrastructure.parametersRef is not supported: the proxy is configured by its SynapseProxy"
	case spec.TLS != nil && spec.TLS.Backend != nil && spec.TLS.Backend.ClientCertificateRef != nil:
		return gwv1.GatewayReasonInvalid, "spec.tls.backend is not supported: the proxy presents no certificate to a backend"
	}
	return "", ""
}

// asksForClientCertificates reports whether a Gateway wants the clients of
// its HTTPS listeners, of any of them, to present a certificate.
func asksForClientCertificates(gw *gwv1.Gateway) bool {
	if gw.Spec.TLS == nil || gw.Spec.TLS.Frontend == nil {
		return false
	}
	f := gw.Spec.TLS.Frontend
	return f.Default.Validation != nil || slices.ContainsFunc(f.PerPort, func(p gwv1.TLSPortConfig) bool { return p.TLS.Validation != nil })
}

// allowedKinds returns what is wrong with the kinds of route a listener says
// it allows, or "". Only HTTPRoutes are served.
func allowedKinds(l *gwv1.Listener) string {
	if l.AllowedRoutes == nil {
		return ""
	}
	var other []string
	for _, k := range l.AllowedRoutes.Kinds {
		if (k.Group != nil && string(*k.Group) != gatewayGroup) || k.Kind != "HTTPRoute" {
			other = append(other, string(k.Kind))
		}
	}
	if len(other) == 0 {
		return ""
	}
	return "only HTTPRoutes are served, not " + strings.Join(other, ", ")
}

// granted reports whether a ReferenceGrant in toNamespace lets an object of
// the given kind in fromNamespace refer to the named object there.
func (in gatewayInputs) granted(fromGroup, fromKind, fromNamespace, toGroup, toKind, toNamespace, toName string) bool {
	for i := range in.grants {
		g := &in.grants[i]
		if g.Namespace != toNamespace {
			continue
		}
		from := slices.ContainsFunc(g.Spec.From, func(f gwv1beta1.ReferenceGrantFrom) bool {
			return string(f.Group) == fromGroup && string(f.Kind) == fromKind && string(f.Namespace) == fromNamespace
		})
		to := slices.ContainsFunc(g.Spec.To, func(t gwv1beta1.ReferenceGrantTo) bool {
			return string(t.Group) == toGroup && string(t.Kind) == toKind && (t.Name == nil || string(*t.Name) == toName)
		})
		if from && to {
			return true
		}
	}
	return false
}

// parentGateway returns the Gateway a parentRef of a route names, and false
// when it names something that is not a Gateway.
func parentGateway(rt *gwv1.HTTPRoute, ref gwv1.ParentReference) (types.NamespacedName, bool) {
	if (ref.Group != nil && string(*ref.Group) != gatewayGroup) || (ref.Kind != nil && *ref.Kind != "Gateway") {
		return types.NamespacedName{}, false
	}
	ns := rt.Namespace
	if ref.Namespace != nil {
		ns = string(*ref.Namespace)
	}
	return types.NamespacedName{Namespace: ns, Name: string(ref.Name)}, true
}

// attachment is where a route attaches through one parentRef: the hosts it
// is served on there, or the reason it is not.
type attachment struct {
	hosts           map[string]bool
	reason, message string
	// note is what of the attachment is not served, when part of it is.
	note string
	// conflicts say which hosts were left out, and why, one entry for each
	// reason.
	conflicts []string
}

const (
	conflictIngress   = "already routed by an Ingress"
	conflictNamespace = "held by another namespace"
	conflictNamed     = "named more specifically in the Gateway's namespace"
)

// attach works out which listeners of a Gateway a route attaches to through
// one parentRef, counts it on each, and returns the hosts it gets from them.
// conflict says why a host, reached through a listener of that hostname, may
// not be taken, or returns "". Such a host is left out.
func (in gatewayInputs) attach(rt *gwv1.HTTPRoute, ref gwv1.ParentReference, all []*gwListener, conflict func(host, listener string) string) attachment {
	var named, allowed []*gwListener
	for _, l := range all {
		if ref.SectionName != nil && *ref.SectionName != l.spec.Name {
			continue
		}
		if ref.Port != nil && *ref.Port != l.spec.Port {
			continue
		}
		named = append(named, l)
		if l.usable && in.allows(l.spec, rt.Namespace, rt.Namespace == namespaceOf(ref, rt)) {
			allowed = append(allowed, l)
		}
	}
	switch {
	case len(named) == 0:
		return attachment{reason: string(gwv1.RouteReasonNoMatchingParent), message: "the Gateway has no such listener"}
	case len(allowed) == 0:
		return attachment{reason: string(gwv1.RouteReasonNotAllowedByListeners),
			message: "no listener that the proxy serves allows routes from namespace " + rt.Namespace}
	}

	a := attachment{hosts: map[string]bool{}}
	left := map[string][]string{}
	everyHost := false
	for _, l := range allowed {
		var hosts []string
		switch {
		case len(rt.Spec.Hostnames) == 0 && l.hostname == "":
			// Every host there is: nothing Synapse can be told.
			everyHost = true
			continue
		case len(rt.Spec.Hostnames) == 0:
			hosts = []string{l.hostname}
		default:
			for _, h := range rt.Spec.Hostnames {
				if host := hostIntersection(l.hostname, strings.ToLower(string(h))); host != "" {
					hosts = append(hosts, host)
				}
			}
		}
		var kept []string
		for _, h := range hosts {
			if why := conflict(h, l.hostname); why != "" {
				left[why] = append(left[why], h)
				continue
			}
			kept = append(kept, h)
		}
		if len(kept) > 0 {
			l.attached++
		}
		for _, h := range kept {
			a.hosts[h] = true
		}
	}
	for _, why := range []string{conflictIngress, conflictNamespace, conflictNamed} {
		if hosts := left[why]; len(hosts) > 0 {
			slices.Sort(hosts)
			a.conflicts = append(a.conflicts, why+": "+strings.Join(slices.Compact(hosts), ", "))
		}
	}
	const noHost = "neither the route nor its listener names a host, and Synapse routes by host name"
	switch {
	case len(a.hosts) > 0 && everyHost:
		a.note = "not served on a listener that names no host: " + noHost
	case len(a.hosts) > 0:
	case len(a.conflicts) > 0:
		a.reason = reasonHostnameConflict
		a.message = strings.Join(a.conflicts, "; ")
	case everyHost:
		a.reason = string(gwv1.RouteReasonUnsupportedValue)
		a.message = noHost
	default:
		a.reason = string(gwv1.RouteReasonNoMatchingListenerHostname)
		a.message = "none of the route's hostnames is one a listener serves"
	}
	return a
}

func namespaceOf(ref gwv1.ParentReference, rt *gwv1.HTTPRoute) string {
	if ref.Namespace != nil {
		return string(*ref.Namespace)
	}
	return rt.Namespace
}

// allows reports whether a listener lets routes from a namespace attach.
// sameNamespace says the route is in the Gateway's own.
func (in gatewayInputs) allows(l *gwv1.Listener, routeNamespace string, sameNamespace bool) bool {
	if allowedKinds(l) != "" && !slices.ContainsFunc(l.AllowedRoutes.Kinds, func(k gwv1.RouteGroupKind) bool { return k.Kind == "HTTPRoute" }) {
		return false
	}
	from := gwv1.NamespacesFromSame
	var selector *metav1.LabelSelector
	if l.AllowedRoutes != nil && l.AllowedRoutes.Namespaces != nil {
		if l.AllowedRoutes.Namespaces.From != nil {
			from = *l.AllowedRoutes.Namespaces.From
		}
		selector = l.AllowedRoutes.Namespaces.Selector
	}
	switch from {
	case gwv1.NamespacesFromAll:
		return true
	case gwv1.NamespacesFromSame:
		return sameNamespace
	case gwv1.NamespacesFromSelector:
		// One that is not there selects nothing.
		s, err := metav1.LabelSelectorAsSelector(selector)
		if err != nil {
			return false
		}
		nsLabels, known := in.namespaces[routeNamespace]
		return known && s.Matches(labels.Set(nsLabels))
	}
	return false
}

// hostIntersection returns the host a route is served on when its hostname
// meets a listener's, or "" when they have nothing in common. Either may be
// a wildcard, `*.example.com`, which covers every name under example.com.
func hostIntersection(listener, route string) string {
	covers := func(wildcard, name string) bool {
		suffix := strings.TrimPrefix(wildcard, "*")
		return strings.HasPrefix(wildcard, "*.") && strings.HasSuffix(name, suffix)
	}
	switch {
	case listener == "" || listener == route:
		return route
	case covers(listener, route):
		// Covers a wildcard below it as well: the narrower one is served.
		return route
	case covers(route, listener):
		return listener
	}
	return ""
}

// ruleSet is what a route's rules come to on the hosts it attached with.
type ruleSet struct {
	matches []gwMatch
	// unsupported says, for everything that is not served, what and why.
	unsupported []string
	// refReason is why a backend could not be used, when one could not.
	refReason, refMessage string
	// routeSwitchRefused lists the switch annotations that are not true or false.
	routeSwitchRefused []string
	// annotationRefused lists the annotations that ask for what an
	// HTTPRoute says another way, with what to use instead.
	annotationRefused []string
	// events are Warnings for the route: shadowed headers, refused redirect
	// codes and upstream TLS values, and server names that are no use.
	events []gwEvent
	// ann is the route's annotations, as an Ingress's are read.
	ann annSettings
}

// connSettings are the annotations of an HTTPRoute that set how its routes
// are served, read as an Ingress's are.
type connSettings struct {
	http2, forceHTTPS, healthcheck, disableAccessLog             *bool
	connectTimeout, readTimeout, writeTimeout, idleTimeout, body *uint64
}

// routeAnnotations reads the annotations of rt that a route of a SynapseProxy
// Gateway takes, and names the ones it refuses.
func routeAnnotations(rt *gwv1.HTTPRoute) (conn connSettings, refused []string) {
	a := parseAnnotations(rt.Annotations)
	conn = connSettings{
		http2: a.http2, forceHTTPS: a.forceHTTPS, healthcheck: a.healthcheck, disableAccessLog: a.disableAccessLog,
		connectTimeout: a.connectTimeout, readTimeout: a.readTimeout, writeTimeout: a.writeTimeout, idleTimeout: a.idleTimeout,
		body: a.maxBodySize,
	}
	if a.passthrough {
		refused = append(refused, "ssl-passthrough: use a TLSRoute to pass TLS through")
	}
	if len(a.serverAliases) > 0 {
		refused = append(refused, "server-alias: list the hosts in spec.hostnames")
	}
	if a.useRegex {
		refused = append(refused, "use-regex: use a path match of type RegularExpression")
	}
	return conn, refused
}

// withAnnotationHeaders puts the annotation's header lines ("Name: value")
// before the filter's own, as on an Ingress, and drops each that a filter of
// the rule sets, adds to or removes: the filter wins per header name. It
// returns the headers it dropped.
func withAnnotationHeaders(lines, set []string, add, remove []string) (merged, shadowed []string) {
	named := map[string]bool{}
	for _, l := range set {
		named[headerLineName(l)] = true
	}
	for _, h := range add {
		named[headerLineName(h)] = true
	}
	for _, n := range remove {
		named[strings.ToLower(strings.TrimSpace(n))] = true
	}
	for _, l := range lines {
		if name := headerLineName(l); named[name] {
			shadowed = append(shadowed, strings.TrimSpace(strings.SplitN(l, ":", 2)[0]))
		} else {
			merged = append(merged, l)
		}
	}
	return append(merged, set...), shadowed
}

func headerLineName(line string) string {
	name, _, _ := strings.Cut(line, ":")
	return strings.ToLower(strings.TrimSpace(name))
}

// routeAnnotationEvents are the warnings for the values of a route's redirect
// and upstream TLS annotations that Synapse does not take.
func routeAnnotationEvents(a annSettings) []gwEvent {
	var out []gwEvent
	if a.redirectCodeRefused != "" {
		out = append(out, gwEvent{"InvalidRedirectCode", fmt.Sprintf(
			"redirect code %q is not one of 301, 302, 303, 307, 308; the redirect uses its default", a.redirectCodeRefused)})
	}
	for _, refused := range a.upstreamTLS.refused {
		out = append(out, gwEvent{"InvalidUpstreamTLS", fmt.Sprintf(
			"annotation %s cannot be used; the route keeps the default", refused)})
	}
	return out
}

// upstreamTLS is the upstream_tls block of a rule's routes, with the server
// name taken from its Service when the annotations give none, and what to
// say of a name that is no use or that leaves the choice open.
func (in gatewayInputs) upstreamTLS(rt *gwv1.HTTPRoute, rule gwv1.HTTPRouteRule, a annSettings) (*upstreamTLSCfg, []gwEvent) {
	var events []gwEvent
	on := a.ssl != nil && *a.ssl
	if a.upstreamTLS.sni == "" {
		if names := serviceNames(rt, rule, in.clusterDomain); len(names) > 0 && !usableSNI(names[0]) {
			if on {
				events = append(events, gwEvent{"InvalidUpstreamTLS", fmt.Sprintf(
					"back-end %s is no usable TLS server name; the rule sends none. Set upstream-tls-sni", names[0])})
			}
		} else if len(names) > 0 {
			a.upstreamTLS.sni = names[0]
			if len(names) > 1 && on {
				events = append(events, gwEvent{"UpstreamTLSSNIAmbiguous", fmt.Sprintf(
					"rule has back-ends %s; their certificates are checked against %s. Set upstream-tls-sni to name another",
					strings.Join(names, ", "), names[0])})
			}
		}
	}
	a.upstreamTLS.caFile = ""
	return a.upstreamTLSCfg(), events
}

// rules turns a route's rules into matches on each of its hosts.
//
// Two things can be wrong, and they are not treated alike.
//
// A rule the proxy cannot carry out — a filter it does not have, a backend
// that cannot be used — keeps its matches. Its requests are its own: the
// API has them answered with an error, not served by whichever other rule
// also matches them. The matches are marked refused, take their place among
// the host's, and no route is written for them.
//
// A match the proxy cannot evaluate is left out, and what it would have
// matched is served as if it were not there. There is no way to hold its
// place without holding more than it asked for.
func (in gatewayInputs) rules(rt *gwv1.HTTPRoute, hosts []string) ruleSet {
	var set ruleSet
	var forwardedFor, circuitBreaker *bool
	forwardedFor, circuitBreaker, set.routeSwitchRefused = parseRouteSwitches(rt.Annotations)
	conn, refused := routeAnnotations(rt)
	set.annotationRefused = refused
	ann := parseAnnotations(rt.Annotations)
	set.ann = ann
	set.events = routeAnnotationEvents(ann)
	position := 0
	for ri, rule := range rt.Spec.Rules {
		what := fmt.Sprintf("rule %d", ri)
		if rule.Name != nil {
			what = fmt.Sprintf("rule %q", *rule.Name)
		}
		headers, problem := headerModifiers(rule.Filters)
		if problem == "" {
			var shadowed []string
			headers.reqSet, shadowed = withAnnotationHeaders(ann.reqHeaders, headers.reqSet, headers.reqAdd, headers.reqRemove)
			for _, h := range shadowed {
				set.events = append(set.events, gwEvent{"AnnotationShadowed", fmt.Sprintf(
					"%s: request header %s is set by a filter of the rule; the annotation's value is ignored", what, h)})
			}
			headers.respSet, shadowed = withAnnotationHeaders(ann.respHeaders, headers.respSet, headers.respAdd, headers.respRemove)
			for _, h := range shadowed {
				set.events = append(set.events, gwEvent{"AnnotationShadowed", fmt.Sprintf(
					"%s: response header %s is set by a filter of the rule; the annotation's value is ignored", what, h)})
			}
		}
		switch {
		case problem != "":
		case rule.Timeouts != nil:
			problem = "timeouts are not supported"
		case rule.Retry != nil:
			problem = "retries are not supported"
		case rule.SessionPersistence != nil:
			problem = "session persistence is not supported"
		}
		var servers []backend
		if problem == "" {
			// With none and no problem, its backends could not be used,
			// or are to get no traffic. Which is in set.refReason.
			servers, problem = in.backends(rt, rule, &set)
		}
		if problem != "" {
			set.unsupported = append(set.unsupported, what+": "+problem)
		}
		refused := problem != "" || len(servers) == 0
		var tls *upstreamTLSCfg
		if !refused {
			var ev []gwEvent
			tls, ev = in.upstreamTLS(rt, rule, ann)
			set.events = append(set.events, ev...)
		}

		ruleMatches := rule.Matches
		if len(ruleMatches) == 0 {
			ruleMatches = []gwv1.HTTPRouteMatch{{}}
		}
		for mi, mt := range ruleMatches {
			where := fmt.Sprintf("%s, match %d", what, mi)
			kind, value := gwv1.PathMatchPathPrefix, "/"
			if mt.Path != nil {
				if mt.Path.Type != nil {
					kind = *mt.Path.Type
				}
				if mt.Path.Value != nil && *mt.Path.Value != "" {
					value = *mt.Path.Value
				}
			}
			written := ""
			if kind == gwv1.PathMatchRegularExpression {
				var err error
				if written, err = canonicalRegex(value); err != nil {
					set.unsupported = append(set.unsupported, fmt.Sprintf("%s: %q cannot be used as a regular expression: %v", where, value, err))
					continue
				}
			}
			conditions, problem := matchConditions(mt)
			if problem != "" {
				set.unsupported = append(set.unsupported, where+": "+problem)
				continue
			}
			method := ""
			if mt.Method != nil {
				method = string(*mt.Method)
			}
			for _, host := range hosts {
				set.matches = append(set.matches, gwMatch{
					host: host, kind: kind, value: value, regex: written, method: method, conditions: conditions,
					refused: refused, servers: servers, headers: headers, what: where,
					forwardedFor: forwardedFor, circuitBreaker: circuitBreaker, conn: conn,
					redirectStatus: ann.redirectStatus, redirectLocation: ann.redirectLocation, ssl: ann.ssl, upstreamTLS: tls,
					created: rt.CreationTimestamp, route: types.NamespacedName{Namespace: rt.Namespace, Name: rt.Name}, position: position,
				})
			}
			position++
		}
	}
	return set
}

// gwConditions is what a match asks of a request beside its path and its
// method: of its headers and of its query string.
type gwConditions struct {
	// exprs are the conditions as Synapse evaluates them, all of which
	// have to hold.
	exprs []string
	// headers and query count them, for the order of precedence.
	headers, query int
}

// queryLiteral matches a name or a value of a query parameter that reads
// the same before and after percent-encoding. Synapse matches the query
// string as the client sent it, and one that needs encoding can be sent in
// more than one way.
var queryLiteral = regexp.MustCompile(`^[A-Za-z0-9._~-]+$`)

// matchConditions turns a match's headers and query parameters into
// conditions, or says which of them cannot be evaluated.
func matchConditions(mt gwv1.HTTPRouteMatch) (gwConditions, string) {
	var c gwConditions
	// A name given more than once counts the first time, as the API has it.
	seen := map[string]bool{}
	for _, h := range mt.Headers {
		// Synapse holds headers by their names in lower case.
		name := strings.ToLower(string(h.Name))
		if seen["h "+name] {
			continue
		}
		seen["h "+name] = true
		values := "http.request.headers[" + wfString(name) + "][*]"
		switch {
		case h.Type == nil || *h.Type == gwv1.HeaderMatchExact:
			c.exprs = append(c.exprs, fmt.Sprintf("any(%s eq %s)", values, wfString(h.Value)))
		case *h.Type == gwv1.HeaderMatchRegularExpression:
			written, err := canonicalRegex(h.Value)
			if err != nil {
				return c, fmt.Sprintf("header %s: %q cannot be used as a regular expression: %v", h.Name, h.Value, err)
			}
			// All of a value, as a header's value is one thing.
			c.exprs = append(c.exprs, fmt.Sprintf("any(%s matches %s)", values, wfRegex("^(?:"+written+")$")))
		default:
			return c, fmt.Sprintf("header %s: a %s match is not supported", h.Name, *h.Type)
		}
		c.headers++
	}
	for _, q := range mt.QueryParams {
		name := string(q.Name)
		if seen["q "+name] {
			continue
		}
		seen["q "+name] = true
		switch {
		case q.Type != nil && *q.Type != gwv1.QueryParamMatchExact:
			return c, fmt.Sprintf("query parameter %s: a %s match is not supported", name, *q.Type)
		case !queryLiteral.MatchString(name) || !queryLiteral.MatchString(q.Value):
			return c, fmt.Sprintf("query parameter %s: a name or a value that is percent-encoded in a URL is not supported", name)
		}
		// One parameter of the query string, whole: `v=2`, not `xv=2` and
		// not `v=20`.
		c.exprs = append(c.exprs, "http.request.query matches "+
			wfRegex("(^|&)"+regexp.QuoteMeta(name)+"="+regexp.QuoteMeta(q.Value)+"(&|$)"))
		c.query++
	}
	return c, ""
}

// gwHeaders is what a rule's filters do to headers, each way: set a value,
// add one, or remove the header. The first two are "Name: value" lines.
type gwHeaders struct {
	reqSet, reqAdd, reqRemove    []string
	respSet, respAdd, respRemove []string
}

// headersSynapseKeeps are the ones a header rule may not name: the framing
// and hop-by-hop headers, and the two that are a WebSocket handshake's
// proof. Synapse refuses a file with a rule that names one, the whole file.
var headersSynapseKeeps = map[string]bool{
	"content-length": true, "transfer-encoding": true, "connection": true, "keep-alive": true, "te": true,
	"trailer": true, "upgrade": true, "proxy-connection": true, "sec-websocket-key": true, "sec-websocket-accept": true,
}

// headerName matches what can be a header's name: the characters of an
// HTTP token, less the `*`. In a rule that removes headers Synapse reads a
// name ending in `*` as every name that starts so, and takes `*` alone for
// an error.
var headerName = regexp.MustCompile("^[A-Za-z0-9!#$%&'+.^_`|~-]+$")

// headerProblem says what is wrong with a header a filter names, or with
// the value it gives it; "" when Synapse will take it.
//
// What is caught here is caught for one rule. Left to Synapse, a name or a
// value it does not take is an error in the file where a header is added to
// or removed, and the file is every route of the proxy; where a header is
// set, it is left out without a word.
func headerProblem(name, value string) string {
	switch {
	case headersSynapseKeeps[strings.ToLower(name)]:
		return fmt.Sprintf("the header %s cannot be changed", name)
	case !headerName.MatchString(name):
		return fmt.Sprintf("%q is not a header name a rule can be written for", name)
	}
	// Text, without control characters but for the tab. What is outside
	// ASCII Synapse sends on as it is written; what is not valid UTF-8
	// would not be written into the file as it is.
	if !utf8.ValidString(value) {
		return fmt.Sprintf("the value given for %s is not text", name)
	}
	for i := 0; i < len(value); i++ {
		if c := value[i]; c != '\t' && (c < 0x20 || c == 0x7f) {
			return fmt.Sprintf("the value given for %s has a character in it that a header's value cannot", name)
		}
	}
	return ""
}

// headerModifiers returns what a rule's filters do to headers, or what in
// the filters cannot be done.
func headerModifiers(filters []gwv1.HTTPRouteFilter) (gwHeaders, string) {
	var out gwHeaders
	read := func(f *gwv1.HTTPHeaderFilter, set, add, remove *[]string) string {
		if f == nil {
			return ""
		}
		for _, list := range []struct {
			headers []gwv1.HTTPHeader
			into    *[]string
		}{{f.Set, set}, {f.Add, add}} {
			for _, h := range list.headers {
				if problem := headerProblem(string(h.Name), h.Value); problem != "" {
					return problem
				}
				*list.into = append(*list.into, fmt.Sprintf("%s: %s", h.Name, h.Value))
			}
		}
		for _, name := range f.Remove {
			if problem := headerProblem(name, ""); problem != "" {
				return problem
			}
			*remove = append(*remove, name)
		}
		return ""
	}
	for i := range filters {
		problem := ""
		switch filters[i].Type {
		case gwv1.HTTPRouteFilterRequestHeaderModifier:
			problem = read(filters[i].RequestHeaderModifier, &out.reqSet, &out.reqAdd, &out.reqRemove)
		case gwv1.HTTPRouteFilterResponseHeaderModifier:
			problem = read(filters[i].ResponseHeaderModifier, &out.respSet, &out.respAdd, &out.respRemove)
		default:
			problem = fmt.Sprintf("the %s filter is not supported", filters[i].Type)
		}
		if problem != "" {
			return gwHeaders{}, problem
		}
	}
	return out, ""
}

// backends resolves a rule's backendRefs to the servers its requests go to.
//
// It returns none when one of them cannot be used, and records why in set.
// The API has the share of requests that would have gone to that one
// answered with an error. Synapse has no way to fail a share of them, and
// sending them to the others gives those backends traffic nobody asked them
// to take; so the rule is not served. A rule that asks for something
// unsupported is a problem, which is returned.
func (in gatewayInputs) backends(rt *gwv1.HTTPRoute, rule gwv1.HTTPRouteRule, set *ruleSet) ([]backend, string) {
	if len(rule.BackendRefs) == 0 {
		return nil, "it has no backend"
	}
	weighted := slices.ContainsFunc(rule.BackendRefs, func(b gwv1.HTTPBackendRef) bool { return b.Weight != nil })
	var servers []backend
	unusable := false
	for _, br := range rule.BackendRefs {
		if len(br.Filters) > 0 {
			return nil, "filters on a backend are not supported"
		}
		ref := br.BackendObjectReference
		ns := rt.Namespace
		if ref.Namespace != nil {
			ns = string(*ref.Namespace)
		}
		reason, message := gwv1.RouteConditionReason(""), ""
		var svc *corev1.Service
		switch {
		case (ref.Group != nil && *ref.Group != "" && *ref.Group != "core") || (ref.Kind != nil && *ref.Kind != "Service"):
			reason, message = gwv1.RouteReasonInvalidKind, fmt.Sprintf("backend %s is not a Service", ref.Name)
		case ref.Port == nil:
			reason, message = gwv1.RouteReasonUnsupportedValue, fmt.Sprintf("backend %s names no port", ref.Name)
		case ns != rt.Namespace && !in.granted(gatewayGroup, "HTTPRoute", rt.Namespace, "", "Service", ns, string(ref.Name)):
			reason, message = gwv1.RouteReasonRefNotPermitted,
				fmt.Sprintf("no ReferenceGrant in %s lets an HTTPRoute in %s use Service %s", ns, rt.Namespace, ref.Name)
		default:
			if svc = in.service(ns, string(ref.Name)); svc == nil {
				reason, message = gwv1.RouteReasonBackendNotFound, fmt.Sprintf("Service %s/%s does not exist", ns, ref.Name)
			}
		}
		if reason != "" {
			if set.refReason == "" {
				set.refReason, set.refMessage = string(reason), message+"; the rule that names it is not served"
			}
			unusable = true
			continue
		}
		// A cluster IP when there is one: Synapse then has no name to look
		// up, and the address is still right when the pods behind it change.
		host := fmt.Sprintf("%s.%s.svc.%s", ref.Name, ns, cmp.Or(in.clusterDomain, "cluster.local"))
		if ip := svc.Spec.ClusterIP; ip != "" && ip != corev1.ClusterIPNone {
			host = ip
		}
		b := backend{addr: net.JoinHostPort(host, strconv.Itoa(int(*ref.Port)))}
		if weighted {
			weight := int32(1)
			if br.Weight != nil {
				weight = *br.Weight
			}
			if weight <= 0 {
				continue // asked to get no traffic
			}
			b.weight = uint32(weight)
		}
		servers = append(servers, b)
	}
	if unusable {
		return nil, ""
	}
	return servers, ""
}

// rank orders matches the way the API says a request picks between them: an
// exact path first, then the longest prefix, then a match on a method over
// one without, then the one that asks for more headers, then for more query
// parameters, then the older route. A regular expression, which the API
// leaves open, goes between exact and prefix.
func (a gwMatch) rank(b gwMatch) int {
	kind := func(k gwv1.PathMatchType) int {
		return slices.Index([]gwv1.PathMatchType{gwv1.PathMatchExact, gwv1.PathMatchRegularExpression, gwv1.PathMatchPathPrefix}, k)
	}
	length := func(m gwMatch) int {
		if m.kind == gwv1.PathMatchPathPrefix {
			return -len(strings.TrimRight(m.value, "/"))
		}
		return 0
	}
	hasMethod := func(m gwMatch) int {
		if m.method != "" {
			return 0
		}
		return 1
	}
	return cmp.Or(
		cmp.Compare(kind(a.kind), kind(b.kind)),
		cmp.Compare(length(a), length(b)),
		cmp.Compare(hasMethod(a), hasMethod(b)),
		cmp.Compare(b.conditions.headers, a.conditions.headers),
		cmp.Compare(b.conditions.query, a.conditions.query),
		a.created.Compare(b.created.Time),
		cmp.Compare(a.route.String(), b.route.String()),
		cmp.Compare(a.position, b.position),
	)
}

// overlaps reports whether some request can match both a and b. It may say
// yes when there is none, never no when there is one: what a regular
// expression matches is not worked out, nor what two matches ask of the
// headers and the query string.
func (a gwMatch) overlaps(b gwMatch) bool {
	if a.method != "" && b.method != "" && a.method != b.method {
		return false
	}
	// under reports whether path is the prefix or below it.
	under := func(path, prefix string) bool {
		p := strings.TrimRight(prefix, "/")
		return path == p || strings.HasPrefix(path, p+"/")
	}
	exactA, exactB := a.kind == gwv1.PathMatchExact, b.kind == gwv1.PathMatchExact
	switch {
	case a.kind == gwv1.PathMatchRegularExpression || b.kind == gwv1.PathMatchRegularExpression:
		return true
	case exactA && exactB:
		return a.value == b.value
	case exactA:
		return under(a.value, b.value)
	case exactB:
		return under(b.value, a.value)
	}
	return under(strings.TrimRight(a.value, "/"), b.value) || under(strings.TrimRight(b.value, "/"), a.value)
}

// plain reports whether the match is one Synapse's plain paths express: a
// path prefix, any method, nothing asked of headers or of the query string,
// with somewhere to send the request.
func (a gwMatch) plain() bool {
	return a.kind == gwv1.PathMatchPathPrefix && a.method == "" && len(a.conditions.exprs) == 0 && !a.refused
}

// expression is the match as Synapse evaluates it.
func (a gwMatch) expression() string {
	var parts []string
	switch a.kind {
	case gwv1.PathMatchExact:
		parts = append(parts, "http.request.path eq "+wfString(a.value))
	case gwv1.PathMatchRegularExpression:
		// In a group, or the anchor would hold for the first alternative
		// only and `/a|/b` would match every path with /b in it.
		parts = append(parts, "http.request.path matches "+wfRegex("^(?:"+a.regex+")"))
	default:
		if p := strings.TrimRight(a.value, "/"); p != "" {
			parts = append(parts, fmt.Sprintf("(http.request.path eq %s or http.request.path matches %s)",
				wfString(p), wfRegex("^"+regexp.QuoteMeta(p)+"/")))
		}
	}
	if a.method != "" {
		parts = append(parts, "http.request.method eq "+wfString(a.method))
	}
	parts = append(parts, a.conditions.exprs...)
	if len(parts) == 0 {
		// Every request. An expression has to say something.
		return `http.request.path matches "^/"`
	}
	return strings.Join(parts, " and ")
}

// emitGatewayMatches adds the matches to m, host by host.
//
// A host with nothing but path prefixes is written as plain paths, which
// Synapse resolves by the longest one: what the API asks. On any other host
// every match becomes a route chosen by an expression. Synapse tries a
// host's expressions in the order of their keys, and the first that holds
// has the request; so the keys are numbered in the order the API says the
// matches win in.
//
// A refused match has no route, and the requests it would have had are to
// be nobody's. Each match ranked below one, that a request could match as
// well, excludes it.
//
// It returns how many of each route's matches are served.
func emitGatewayMatches(m *renderModel, matches []gwMatch) (map[types.NamespacedName]int, map[types.NamespacedName][]gwProgrammedRoute) {
	served := map[types.NamespacedName]int{}
	written := map[types.NamespacedName][]gwProgrammedRoute{}
	byHost := map[string][]gwMatch{}
	for _, mt := range matches {
		byHost[mt.host] = append(byHost[mt.host], mt)
	}
	// What a route sets goes in with it; what it adds to and removes is
	// written beside that.
	changes := func(rc *routeCfg, mt gwMatch) {
		rc.reqAdd, rc.reqRemove = mt.headers.reqAdd, mt.headers.reqRemove
		rc.respAdd, rc.respRemove = mt.headers.respAdd, mt.headers.respRemove
		rc.forwardedFor = withDefault(mt.forwardedFor, m.defaultForwardedFor)
		rc.circuitBreaker = withDefault(mt.circuitBreaker, m.defaultCircuitBreaker)
		rc.redirectStatus, rc.redirectLocation = mt.redirectStatus, mt.redirectLocation
		rc.ssl, rc.upstreamTLS = mt.ssl, mt.upstreamTLS
		c := mt.conn
		rc.http2, rc.forceHTTPS, rc.healthcheck, rc.disableAccessLog = c.http2, c.forceHTTPS, c.healthcheck, c.disableAccessLog
		rc.connectTimeout, rc.readTimeout, rc.writeTimeout, rc.idleTimeout, rc.maxBodySize = c.connectTimeout, c.readTimeout, c.writeTimeout, c.idleTimeout, c.body
	}
	for _, host := range sortedKeys(byHost) {
		ms := byHost[host]
		slices.SortStableFunc(ms, gwMatch.rank)
		if !slices.ContainsFunc(ms, func(mt gwMatch) bool { return !mt.plain() }) {
			for _, mt := range ms {
				// Its headers are its own: a route of a v2 file has the
				// ones it lists, each way, and no other route's.
				if m.addRoute(host, mt.value, mt.servers, annSettings{}, mt.headers.reqSet, mt.headers.respSet) {
					rc := m.hosts[host][plainPathKey(mt.value)]
					changes(rc, mt)
					served[mt.route]++
					written[mt.route] = append(written[mt.route], gwProgrammedRoute{host, rc})
				}
			}
			continue
		}
		var refused []gwMatch
		var seen []string
		for i, mt := range ms {
			own := mt.expression()
			if slices.Contains(seen, own) {
				continue // the same match, written twice: the first one has it
			}
			seen = append(seen, own)
			if mt.refused {
				refused = append(refused, mt)
				continue
			}
			expr := own
			var excluded []string
			for _, hole := range refused {
				if hole.overlaps(mt) {
					excluded = append(excluded, "("+hole.expression()+")")
				}
			}
			if len(excluded) > 0 {
				expr = fmt.Sprintf("(%s) and not (%s)", own, strings.Join(excluded, " or "))
			}
			// Five digits: the keys are compared as text, and `gateway:10`
			// would come before `gateway:9`.
			label := fmt.Sprintf("gateway:%05d", i)
			if m.addExprRoute(host, label, expr, mt.servers, mt.headers.reqSet, mt.headers.respSet) {
				rc := m.hosts[host][label]
				changes(rc, mt)
				served[mt.route]++
				written[mt.route] = append(written[mt.route], gwProgrammedRoute{host, rc})
			}
		}
	}
	return served, written
}
