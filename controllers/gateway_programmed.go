package controllers

import (
	"cmp"
	"context"
	"slices"

	"sigs.k8s.io/controller-runtime/pkg/client"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"
)

// settleProgrammed gives the HTTPRoutes of a SynapseProxy Gateway what the
// translation leaves to the render: the upstream CA, a host's HSTS policy and
// the sticky-session switch. Each is settled as it is for an Ingress or a
// route of a standalone Gateway, in the routes' name order.
func (r *IngressReconciler) settleProgrammed(ctx context.Context, m *renderModel, routes []gwv1.HTTPRoute, st gatewayStatuses) {
	sorted := make([]*gwv1.HTTPRoute, len(routes))
	for i := range routes {
		sorted[i] = &routes[i]
	}
	slices.SortFunc(sorted, func(a, b *gwv1.HTTPRoute) int {
		if a.Namespace != b.Namespace {
			return cmp.Compare(a.Namespace, b.Namespace)
		}
		return cmp.Compare(a.Name, b.Name)
	})
	for _, rt := range sorted {
		p := st.programmed[client.ObjectKeyFromObject(rt)]
		if p == nil || len(p.routes) == 0 {
			continue
		}
		a := p.ann
		r.reportHSTS(rt, a)
		r.resolveUpstreamCA(ctx, m, rt, &a)
		r.dropStickyWithoutKey(rt, &a)
		if a.sticky {
			m.sticky = true
		}
		if file := a.upstreamTLS.caFile; file != "" {
			// A rule's cfg is shared by its routes and by none of another
			// route's: each route gets a copy of its own.
			for _, pr := range p.routes {
				cfg := upstreamTLSCfg{}
				if pr.rc.upstreamTLS != nil {
					cfg = *pr.rc.upstreamTLS
				}
				cfg.ca = file
				pr.rc.upstreamTLS = &cfg
			}
		}
		for _, host := range p.hosts() {
			// The Gateway's namespace is not proof of ownership: only a route
			// in the host owner's own namespace may set its HSTS, unless
			// delegation lets the owner's Gateway stand for it.
			r.routeProgrammed(m, rt, host, a, p.claimNS[host])
		}
	}
}
