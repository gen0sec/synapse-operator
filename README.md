<p align="center">
  <img src="./images/logo.svg" alt="Gen0Sec" width="280">
</p>

<p align="center">
  <a href="https://github.com/gen0sec/synapse-operator/blob/main/LICENSE"><img src="https://img.shields.io/badge/License-Apache_2.0-green" alt="License - Apache 2.0"></a> &nbsp;
  <a href="https://github.com/gen0sec/synapse-operator/releases"><img src="https://img.shields.io/github/release/gen0sec/synapse-operator.svg?label=Release" alt="Release"></a> &nbsp;
  <img alt="GitHub Downloads (all assets, all releases)" src="https://img.shields.io/github/downloads/gen0sec/synapse-operator/total"> &nbsp;
  <a href="https://docs.gen0sec.com/"><img alt="Documentation" src="https://img.shields.io/badge/gen0sec-documentation-page?style=flat&link=https%3A%2F%2Fdocs.gen0sec.com%2F"></a> &nbsp;
  <a href="https://discord.gg/jzsW5Q6s9q"><img src="https://img.shields.io/discord/1377189913849757726?label=Discord" alt="Discord"></a> &nbsp;
  <a href="https://x.com/gen0sec"><img src="https://img.shields.io/twitter/follow/gen0sec?style=flat" alt="X (formerly Twitter) Follow" /></a>
</p>

<p align="center">
  <a href="https://discord.gg/jzsW5Q6s9q"><img src="https://img.shields.io/badge/Join%20Us%20on-Discord-5865F2?logo=discord&logoColor=white" alt="Join us on Discord"></a>
  <a href="https://gen0sec.substack.com/"><img src="https://img.shields.io/badge/Substack-FF6719?logo=substack&logoColor=fff" alt="Substack"></a>
</p>

---

## Keep Synapse in Sync on Kubernetes

A Go [controller-runtime](https://github.com/kubernetes-sigs/controller-runtime) operator for running [Synapse](https://github.com/gen0sec/synapse) on Kubernetes. It runs in **two modes** from the same binary: a **config-sync controller** that rolls Synapse pods when their config changes, and an **Ingress + Gateway API controller** that renders native Kubernetes routing into Synapse's upstreams.

**What it does:**
- **Config-sync (default)** — hashes every ConfigMap/Secret matching a label selector and stamps the hash onto the Synapse workload, so Kubernetes rolls the pods whenever config content changes (no manual restarts)
- **Ingress / Gateway API mode** (`--ingress-mode`) — reconciles class-matched `Ingress` and Gateway API `HTTPRoute` objects into Synapse's v2 `upstreams.yaml` on a shared volume, hot-reloaded via inotify + `SIGHUP`
- **TLS projection** — projects referenced Ingress/Gateway TLS Secrets into Synapse's certificates directory, operator-owned and hot-reloaded. A certificate that cannot be written does not stop the render: the pair already on disk keeps serving (a new one is left out), a `CertificateNotWritten` event is recorded on the object that references it, and the render is retried after a minute
- **Status & HA** — optionally publishes load-balancer addresses on matched Ingresses and gates shared status writes behind a Lease when running more than one proxy replica
- **Helm-native** — keys off `app.kubernetes.io/name` being `synapse`, `synapse-proxy` or `synapse-agent`, so it plugs straight into Synapse Helm releases
- **SynapseProxy** (`--proxy-controller`, alpha) — runs a Synapse proxy from one typed resource: its configuration, Deployment, Service, routes and certificates. See [SynapseProxy](#synapseproxy)
- **SynapseAgent** (`--agent-controller`, alpha) — runs a Synapse agent on every selected node from one typed resource: its configuration and DaemonSet. See [SynapseAgent](#synapseagent)

> **Go 1.26+** · any conformant **Kubernetes** cluster · Gateway API CRDs required only for `--gateway-api`

---

## Quick start

### Build

```bash
GOOS=linux GOARCH=amd64 go build -o bin/synapse-operator
```

### Test

```bash
make test               # every package
make verify-generated   # fails if the CRDs or deepcopy code are stale
```

The API tests run against a local Kubernetes API server. Its binaries are downloaded on first use; set `KUBEBUILDER_ASSETS` to use ones already on disk.

After changing a type under `api/`, run `make generate manifests` and commit the result.

```bash
make e2e E2E_SYNAPSE_IMAGE=ghcr.io/gen0sec/synapse:<version>
```

runs a `SynapseProxy` end to end: it starts a k3s cluster in a container, installs the operator built from the working tree, and sends requests through the cluster's load balancer to the Synapse pods the operator creates. It needs Docker, `kubectl`, and a Synapse image, 0.8.11 or newer, that the local Docker has or can pull. The cluster gets a kubeconfig of its own; the one `kubectl` uses by default is not touched. See [`test/e2e`](test/e2e/).

`E2E_TIMEOUT` sets the timeout of the whole suite, which takes about 46 minutes (default `55m`). `E2E_RUN` runs only the tests whose names match, and `E2E_KEEP=1` leaves the cluster running afterwards.

### Container

```bash
docker build -t ghcr.io/<org>/synapse-operator:latest .
docker push  ghcr.io/<org>/synapse-operator:latest
```

Update `config/manager.yaml` with the pushed image reference.

### Deploy with Kustomize

```bash
kubectl apply -k config
```

Creates the `synapse-os` namespace, ServiceAccount, RBAC, and a single operator replica.

### Deploy with Helm (alongside Synapse)

```bash
helm repo add gen0sec https://helm.gen0sec.com
helm repo update

export GEN0SEC_API_KEY="REPLACE_ME"
helm upgrade --install synapse-stack gen0sec/synapse-stack \
  -n synapse --create-namespace \
  --set global.namespaces.synapse="synapse" \
  --set global.namespaces.operator="synapse-os" \
  --set synapse.image.repository="ghcr.io/gen0sec/synapse" \
  --set synapse.image.tag="latest" \
  --set synapse.synapse.gen0sec.apiKey="$GEN0SEC_API_KEY" \
  --set operator.enabled=true \
  --set operator.image.repository="ghcr.io/<org>/synapse-operator" \
  --set operator.image.tag="latest"
```

Verify, then trigger a config change and watch the rollout:

```bash
kubectl -n synapse-os rollout status deployment/synapse-operator
kubectl -n synapse edit configmap synapse-stack          # change any key
kubectl -n synapse rollout status deployment/synapse-stack
# the pod annotation synapse.gen0sec.com/config-hash updates
```

---

## Modes

The operator runs as **one** of three controllers per process, selected by `--ingress-mode` or `--config-sync`. All share the same manager, health probes, and optional namespace scoping.

> **Config-sync** is the default — it never touches routing, it only forces rollouts when watched config changes.
>
> **Ingress / Gateway API** turns native Kubernetes routing objects into Synapse's `upstreams.yaml` and keeps Synapse hot-reloaded in place.

| | Config-sync | Ingress / Gateway API |
|---|:---:|:---:|
| Flag | _(default)_ | `--ingress-mode` |
| Watches | ConfigMaps + Secrets (by label) | `Ingress` (+ `HTTPRoute` with `--gateway-api`) |
| Action | stamp config hash → roll workload | render `upstreams.yaml` → inotify + `SIGHUP` |
| TLS Secret projection | — | ✅ via `--certs-out` |
| Publishes LB status on Ingress | — | ✅ via `--publish-status-address` |
| One-shot initContainer prime | — | ✅ `--render-once` |
| Multi-replica shared-status HA | — | ✅ `--status-leader-election` |

> **The routes file is always a v2 file.** `--ingress-mode` and `--gateway-api` used to write Synapse's v1 schema unless an Ingress had `ssl-passthrough`. They now write the v2 schema every time, the file a `SynapseProxy` writes. Synapse MUST be 0.8.9 or newer: an older one refuses a v2 file with a TLS back-end, a host without a certificate, a `use-regex` path or `healthcheck: "false"`, and does not start on a refused first file. These modes never write a sticky route now: `sticky-sessions` is ignored with a `StickySessionsUnavailable` warning. See the upgrade-order note below for the two upgrades. The file name and `upstream.conf` do not change.
>
> What stops working: `server-alias: "*"` and a mid-name wildcard such as `www.*.example.com` are no longer a catch-all or a pattern; they are left out with `InvalidServerAlias`. A `use-regex` path (or a Gateway `RegularExpression` path) the operator refuses is left out with `UnsupportedMatch`: one Go cannot parse; one with a character class holding a character outside ASCII; one with a case-insensitive character outside ASCII; one with a character above 0x7f written by its number, or a character outside ASCII that cannot be printed; and one longer than 1024 bytes once written out. A path without header annotations no longer takes the headers of the path above it; set them on each Ingress. `--config-sync --ensure-files` creates a v2 placeholder (Synapse 0.7.0 or newer).
>
> Every `use-regex` path and every Gateway `RegularExpression` path is written in Go's canonical form. For the few expressions the two engines read differently, such as `\<` (a literal character in Go, a word boundary in Synapse), the meaning follows Go's reading. One exception: under `(?i)`, Go matches `s` and `k` to `ſ` (U+017F) and the Kelvin sign (U+212A) as well; Synapse matches ASCII letters only.
>
> What stays: every annotation means what it meant: plain HTTP unless `backend-protocol` asks for TLS, a probe unless `healthcheck: "false"`, 120 s to send, no fingerprints forwarded.
>
> A file that was already v2 because of passthrough now says the v1 values. A route with no TLS setting says `ssl_enabled: false` (plain HTTP, not chosen by port). `healthcheck: "true"` uses the global probe, not a TCP probe. `healthcheck: "false"` writes `type: none`. The read timeout is 120 s, not 60 s. Client fingerprints are not forwarded.
>
> To roll back, run operator 0.1.x again; the next render rewrites the file in v1.

### Path matching

In `--ingress-mode`, each Ingress/HTTPRoute path is rendered into a Synapse route by path type:

| Source | Rendered as |
|---|---|
| Ingress `Prefix` · Gateway `PathPrefix` | Synapse longest-prefix path (key = the path) |
| Ingress `Exact` · Gateway `Exact` | Approximated as a prefix (Synapse matches longest-prefix) + a warning event |
| Ingress `ImplementationSpecific` + `nginx.ingress.kubernetes.io/use-regex: "true"` | Regex route — `match_expr: http.request.path matches "<regex>"`, with `<regex>` in its canonical form |
| Gateway `RegularExpression` | Regex route — `match_expr: http.request.path matches "<regex>"`, with `<regex>` in its canonical form |
| `/.well-known/acme-challenge/<token>` (cert-manager HTTP-01 solver) | A plain-HTTP path of the host that serves the solver's name (`ssl_enabled: false`). A solver for the whole challenge directory on a host that has regex routes is a `match_expr` route under the key `acme:challenge` |

A solver's path is reached with **Synapse 0.7.1 or newer**. Before that, Synapse answered every path under `/.well-known/acme-challenge/` itself, ahead of any host's routes.

The canonical form is the expression as Go's regexp parser writes it back, which Synapse's engine reads the same way: `/v[0-9]+/.*` becomes `(?-s:/v[0-9]+/.*)`. An expression the operator refuses (Go cannot parse it, it holds a non-ASCII character class, a case-insensitive non-ASCII letter or a non-ASCII character written by its number or one that cannot be printed, or it is over 1024 bytes written out) is left out with an `UnsupportedMatch` warning, in every mode. Regex paths are **anchored at the start** (`^`) since they match from the beginning of the request path (the Kubernetes Ingress spec also requires the stored path to begin with `/`, so the leading `^` is supplied by the renderer). The path-map key for a regex route is a unique label; matching is driven entirely by `match_expr`. Header / method / query-param match conditions are not representable in Synapse's host+path model and are dropped with a warning event.

---

## SynapseProxy

> **Alpha** (`synapse.gen0sec.com/v1alpha1`): the API can still change. Off unless the operator runs with `--proxy-controller`.

A `SynapseProxy` is a Synapse proxy described by one resource. The operator renders its configuration, creates its Deployment, Service and ServiceAccount, and renders the routes and TLS certificates of the Ingresses that belong to it. Nobody edits a ConfigMap.

```yaml
apiVersion: synapse.gen0sec.com/v1alpha1
kind: SynapseProxy
metadata:
  name: edge
  namespace: edge
spec:
  image: ghcr.io/gen0sec/synapse:<version>   # 0.8.9 or newer
  replicas: 2
  service:
    type: LoadBalancer
  listeners:
    - name: http
      port: 80
      protocol: HTTP
    - name: https
      port: 443
      protocol: TLS
---
apiVersion: networking.k8s.io/v1
kind: IngressClass
metadata:
  name: edge
spec:
  controller: gen0sec.com/synapse
  parameters:            # which proxy serves this class
    apiGroup: synapse.gen0sec.com
    kind: SynapseProxy
    scope: Namespace
    namespace: edge
    name: edge
```

An Ingress with `ingressClassName: edge` is then served by that proxy, with the certificates its `tls` section names. It can be in any namespace the operator watches.

```console
$ kubectl get synapseproxies -n edge
NAME   READY   REASON    DESIRED   AVAILABLE   ADDRESS        AGE
edge   True    Applied   2         2           203.0.113.10   2m
```

`READY` is true when the pods run the spec as it is written. When they do not, `REASON` and the resource's conditions say why: a configuration that cannot be rendered, a rollout in progress, an object of the same name in the way.

### Install

```bash
kubectl apply -k config                    # the operator
kubectl apply -k config/proxy-controller   # the CRD, and the role the controllers need
```

then add `--proxy-controller` to the operator's arguments in `config/manager.yaml`. [`test/e2e/operator`](test/e2e/operator/) is a kustomization that does all three. When it starts, the operator checks that it can read `SynapseProxy` resources, and exits if it cannot, saying whether the CRD is missing or the role is. A role that is bound but incomplete gets past that: the controller that is refused something stops the operator a couple of minutes later, naming the kind it could not read.

### What to know

- **The pod is privileged and runs as root,** as the Helm chart's does, with packet capture, the firewall and the IDS on. Whoever may create a `SynapseProxy` in a namespace gets such a pod there, running the image they name. Whoever may create or change one also chooses `spec.hostNetwork`, `spec.nodeSelector`, `spec.tolerations` and `spec.affinity`. They choose which nodes the pod lands on, tainted ones included. They choose whether it joins the network namespace of its node. Create, update and patch rights on `SynapseProxy` MUST therefore go only to principals you trust with a root pod on those nodes.
- **Pod Security `baseline` or `restricted` refuses the pods, not the Deployment.** The Deployment is created, the pods never are, and the proxy never becomes Ready. The operator has no condition for this. `kubectl get synapseproxy` shows `Ready` as `False` with the reason `RollingOut`, and after the Deployment's progress deadline (ten minutes by default) `ProgressDeadlineExceeded`. The refusal itself is in the events and the `ReplicaFailure` condition of the Deployment's ReplicaSet (`kubectl describe replicaset`). Label the namespace `pod-security.kubernetes.io/enforce: privileged` for a proxy to run there. The label lifts Pod Security for every pod in the namespace, so run proxies in a namespace of their own.
- **A host belongs to one namespace.** The class decides which proxy gets an Ingress, and a class is cluster-scoped on purpose: a proxy receives the TLS private keys of every Ingress of its classes, from every namespace. Within one proxy, a host goes to the namespace that claimed it first, by when the proxy first saw the claim (then namespace and name). The proxy keeps that in a ConfigMap it controls, `<proxy>-host-claims`, with one line per namespace and host. Editing an old object to name a host is a new claim, aged from the render that sees it, and the object's creationTimestamp does not count; the first time the ledger is made, it is filled from the creation timestamps. A line stays for one hour after nothing claims the host, so that deleting and recreating an Ingress does not lose it; the host passes to the next claimant at once. A line expires an hour after a render first saw its claim absent, whether or not a render has run since: a claim that comes back after that hour is a new claim, aged from the render that sees it. A claim that was never seen absent keeps its age however old the line. While host ownership is off the ledger is neither read nor written; when it is turned on again, the lines keep their first-seen times and claims made in between are aged from that render. A namespace holds at most 1024 lines: its newest claims past that are not recorded and are aged afresh on every render, with a `HostClaimQuotaExceeded` warning on the proxy, so one namespace that names thousands of hosts cannot fill the ledger and make every later claim tie; if the ledger is still too big, lines new in that render are dropped first, then lines of claims no longer made, then the rest, each time from the namespace with the most bytes, and every line counts as long as it can get, with the longest time a claim can have been absent, so that a claim going absent never makes the ledger too big. New lines are therefore refused first, and a line that was there before is dropped only from a ledger that was already over the cap, for instance one edited by hand. What remains is that, while the ledger is full, two contested claims that are both new tie by namespace name. Deleting the ledger resets every age to the object's creation time, and whoever may write ConfigMaps in the proxy's namespace may write the ledger. A ledger that cannot be read fails the render and keeps the last routes; one that cannot be written does not stop the routes, is counted in `synapse_operator_host_claim_ledger_errors_total` and is retried in a minute. The names are the `rules[].host`, the `server-alias` values and the `spec.tls[].hosts` of its Ingresses, compared without case and without a trailing dot. Another namespace's Ingress that names the host loses that rule, alias or certificate, whatever its path or annotations (`use-regex`, `ssl-passthrough`, an ACME solver path), and gets a `HostnameConflict` warning that names the owner's namespace; `synapse_operator_host_conflicts_total` counts them. A wildcard held by an older claim holds the hosts it covers, but a newer wildcard does not take a host an older claim holds: a held name that the file has no routes for (its backend cannot be resolved, or an Ingress names it only in `spec.tls` or `server-alias`) and that a wildcard of another namespace or of none covers is written with no paths, and the proxy answers 404 for it itself. A namespace may spread its host over any number of Ingresses. Ownership is per proxy: two proxies can serve the same host to different namespaces. A Gateway's listener and route hosts are claims too (see "A host belongs to one namespace, Gateways included" below). When the owner's last Ingress for a host goes, the host passes to the next oldest claimant on the next render. An Ingress that names hosts in its rules and may use none of them shows no address in its status, and gets no `Programmed` event. Set `spec.hostOwnership` to `None` on a SynapseProxy to turn this off for it, so that namespaces share hosts as before; the default is `Namespace`.
- **Routes and certificates take about a minute to reach running pods.** They are delivered through mounted volumes, which the kubelet refreshes on its own schedule.
- **Sticky sessions use a signing key the operator generates.** Each `SynapseProxy` gets a Secret `<proxy>-sticky-key` (key `sticky.key`, 32 random bytes), mounted read-only into every replica, and the routes file names it as `sticky_sessions.secret_file`. A Secret of that name that you made yourself is used as it is when it holds at least 32 bytes; a shorter one stops the proxy with `Ready=False` and the reason `StickyKeyUnusable`, and is not touched. To rotate the key, delete the Secret and run `kubectl rollout restart deployment/<proxy>`. The first rollout after an upgrade adds the mount. Until it finishes, an old replica that reloads a routes file with sticky sessions cannot read the key, refuses the file and keeps its last routes; a route change reaches it once it is replaced. With `--ingress-mode` and `--config-sync` there is no such file, so `sticky-sessions` is ignored with a `StickySessionsUnavailable` warning.
- **It takes Synapse 0.8.9 or newer.** An older Synapse refuses the routes file when a route is sticky or reaches its back-end over TLS, since it does not know `sticky_sessions.secret_file` or `upstream_tls`. It also refuses the file when a host has no certificate, a route is chosen by a regular expression or `healthcheck` is `false`. A refused file means none of its routes are served: a running pod keeps its previous routes, and a new pod serves nothing.
- **Upgrade order: neither order is clean.** An operator older than 0.2.0 writes `sticky_sessions` without `secret_file` for a sticky route. With `--resolve-backend-cluster-ips` or `--resolve-backend-endpoints` it also addresses back-ends by IP. Synapse 0.8.9 refuses that sticky file, and checks the certificate of a TLS back-end against its address, which an in-cluster certificate rarely names. Operator 0.2.0 writes `secret_file` and `upstream_tls`, which Synapse 0.8.8 and older refuse. So Synapse first breaks sticky and TLS routes until the operator follows, and the operator first breaks routes with `upstream_tls` (and those of a `SynapseProxy` with sticky sessions) until Synapse follows. A refused file means a running pod keeps its previous routes and a new pod serves nothing. You SHOULD upgrade both in one change: upgrade the operator, then raise the `SynapseProxy` image to 0.8.9 or newer right after, or roll the Synapse image of your `--ingress-mode` sidecar at once. Alternatively, remove the `sticky-sessions` and `backend-protocol: HTTPS` annotations first, upgrade, and add them back.
- **Synapse sets `X-Forwarded-Proto` on every request to a back-end,** `https` when the client used TLS and `http` otherwise. A value the client sent is replaced, unless the client is in `spec.trustedProxies`. Behind a load balancer that ends TLS itself and sends plain HTTP on, list the balancer in `spec.trustedProxies` so that its `X-Forwarded-Proto` passes through. With `proxy.forwarded_proto: false` in `spec.config`, Synapse leaves the header as the client sent it.
- **`spec.clientIPHeader` names a header that carries the client's address alone,** such as `CF-Connecting-IP`, `True-Client-IP` or `X-Real-IP`. It takes Synapse 0.8.11 or newer. From 0.8.11 Synapse believes none of those headers unless one is named here. The name MUST be a valid HTTP header name, in any case, and `X-Forwarded-For` is refused; the CRD allows at most 256 characters. The header is believed only when the connecting peer is in `spec.trustedProxies`, it appears once and holds one IP address. Otherwise the `X-Forwarded-For` chain decides, so the field does nothing without `trustedProxies`, and the operator does not warn about that. Set it only when every trusted proxy in front overwrites that header: one that passes it through lets a client choose its own address. `proxy.client_ip_header` is refused in `spec.config`. A change rolls the pods, as any config change does.
- **`spec.tlsHandshakeTimeoutMs` bounds a TLS handshake on a terminating listener,** in milliseconds, from 100 to 60000. It takes Synapse 0.8.11 or newer. Synapse closes a client that sends part of a ClientHello and stalls, and without the field it waits 10000 ms. The operator renders `proxy.tls_handshake_timeout_ms` only when the field is set, and refuses the key in `spec.config`. Synapse applies it at start: a SIGHUP reload does not, and a change rolls the pods as any config change does.
- **`spec.logging.redactQueryParams` names the query parameters masked as `[REDACTED]` in logs and events.** It takes Synapse 0.8.11 or newer. Unset keeps Synapse's built-in list (`api_key`, `token`, `password`, `secret`, `signature`, `session` and similar). A list replaces the built-in one, names match in any case, and an empty list (`redactQueryParams: []`) turns masking off. A blank name is refused, since Synapse drops it silently. `logging.redact_query_params` is refused in `spec.config`.
- **`spec.logging.accessLog` samples the access-log records the local sinks write** (stdout, the log file, syslog, CEF), not the ones sent to the platform. It takes Synapse 0.8.11 or newer. `sampleRate` is a string holding a decimal from 0 to 1, such as `"0.1"` (a plain decimal: no sign, exponent or `NaN`), and unset keeps Synapse's default of `1`, every record. `alwaysKeepErrors` writes every record with a status of 400 to 599 whatever the rate; unset keeps Synapse's default, `true`. Records with a 2xx or 3xx status, and passthrough tunnel records, are sampled. Synapse reads both at start, so a change rolls the pods. Only `logging.access_log.sample_rate` and `logging.access_log.always_keep_errors` are refused in `spec.config`; other keys under `logging.access_log` are passed on.
- **An annotation does what it does in `--ingress-mode`.** Both write the same v2 file, which says plain HTTP to a backend unless `backend-protocol` asks for TLS, a probe unless `healthcheck` is `false`, 120 seconds for a backend to send, and nothing about the client in the request to it. `request-headers` and `response-headers` are for the routes of the Ingress that carries them: a path of another Ingress never takes them. A `server-alias` value with a space, a newline or another character a host cannot have is left out, with an `InvalidServerAlias` warning on the Ingress. So is a `*` anywhere but as the first label, as in `*.example.com`, and a bare `*` is no catch-all.
- **A back-end that speaks TLS is checked, and a CA can be named.** With `backend-protocol: HTTPS` Synapse verifies the back-end's certificate against the system roots. `synapse.gen0sec.com/upstream-tls-ca` (nginx: `nginx.ingress.kubernetes.io/proxy-ssl-secret`) names a Secret whose `ca.crt` is the CA to trust instead. The Secret MUST be in the namespace of the Ingress or HTTPRoute: another namespace is refused with an `UpstreamCAForbidden` warning, and a Secret that is missing, has no `ca.crt` or holds no certificate gives `UpstreamCAUnusable`. In both cases the route writes no `ca`, so Synapse checks it against the proxy-wide `upstream_tls.ca` when that is set, else the system roots: a back-end of a private CA fails closed, and the other routes are served. The CA is written next to the routes file as `ca-<sha256[:16]>.pem`, in the same ConfigMap as `upstreams.yaml`, and a change to the Secret renders again. A CA over 64 KiB, the distinct CA files of one namespace over 128 KiB together, or CA files over 512 KiB together, are refused. The proxy-wide CA (`spec.upstreamTLS.caSecretRef`) is taken first, so only its own size can refuse it; the CAs of the routes count after it, in the order of namespace and name, so which route is refused is stable. The routes file and the CA files together MUST stay under 1 MiB less 16 KiB. CA files that would push the routes ConfigMap over that are dropped. The one added last goes first. The proxy-wide CA is added first, so it goes last; the CAs of the routes are added in the order of namespace and name, Ingresses before Gateway routes. The owners of a dropped CA get `UpstreamCAUnusable`, once the render has succeeded. Their hosts fall back to the proxy-wide `upstream_tls.ca` when that is set, else to the system roots. Verification stays on. When the routes alone are over that size, no CA is dropped: the render fails with `RoutesTooLarge`, and the ConfigMap is left as it was. A Secret with a CA under another key than `ca.crt` is watched only when `spec.upstreamTLS.caSecretRef` names it; otherwise it is picked up at the next render only. It takes Synapse 0.8.9 or newer.
- **Two switches turn a Synapse default off for a route.** `synapse.gen0sec.com/forwarded-for: "false"` stops Synapse writing `X-Forwarded-For` to the back-end, and `synapse.gen0sec.com/circuit-breaker: "false"` turns the circuit breaker off. Each takes `true` or `false`, in any case, with spaces around it ignored. Only `false` is written to the routes file (`forwarded_for: false`, `circuit_breaker: false`); `true` writes nothing, since it is what Synapse does without the key. Any other value is ignored with an `InvalidRouteSetting` warning on the Ingress or HTTPRoute, and the route keeps the default. The annotations apply to the routes of the object that carries them, and are read on an Ingress and on an HTTPRoute in `--ingress-mode` and `--gateway-api`, and on an HTTPRoute attached to a SynapseProxy Gateway, where they are read with the connection annotations of the next item; a passthrough host takes neither. **Warning:** with `forwarded-for: "false"` Synapse does not write the header, so a client-sent `X-Forwarded-For` reaches the back-end untouched: the back-end MUST NOT trust it for the client address on that route. It takes Synapse 0.8.10 or newer: an older Synapse refuses the whole routes file as soon as either switch is `false` (a refused file means a running pod keeps its previous routes and a new pod serves nothing).
- **An HTTPRoute attached to a SynapseProxy Gateway reads some route annotations.** On a route chosen by its path and on one chosen by an expression alike, it reads `http2`, `force-https` (or `ssl-redirect`), `healthcheck`, `disable-access-log`, `proxy-body-size`, `connect-timeout`, `read-timeout`, `write-timeout` and `idle-timeout`, with the same keys, the same values and the same silent skip of a value that cannot be read as on an Ingress, together with the two switches above. `healthcheck: "false"` is written only on a route chosen by its path: Synapse does not probe a route chosen by an expression, so there it changes nothing. An annotation on one HTTPRoute is for its own routes only and does not reach another HTTPRoute on the host. A rule of an HTTPRoute that sets `timeouts` is refused whole, so the timeout annotations never meet a native timeout. Three annotations ask for what an HTTPRoute says another way: `ssl-passthrough` (use a TLSRoute), `server-alias` (list the hosts in `spec.hostnames`) and `use-regex` (use a path match of type `RegularExpression`). Each is refused with an `AnnotationNotSupported` warning on the HTTPRoute that names the replacement, and the route is served without it. It also reads `request-headers` and `response-headers`, the redirect annotations (`permanent-redirect`, `temporal-redirect` and their `-code` variants), `backend-protocol`, `upstream-tls-verify` and `upstream-tls-sni`, with the same keys, values and events as on an Ingress. A header of the annotation goes before the HTTPRoute's own; when a header filter of the same rule sets, adds or removes a header of the same name (in any case), the filter wins, the annotation's header is dropped and an `AnnotationShadowed` warning on the HTTPRoute names it. The annotation's other headers still apply, and the rule's other rules are not touched. A redirect annotation turns every match of the HTTPRoute into that redirect, as on an Ingress. A `RequestRedirect` filter is still refused, with its rule, so no served rule has both. With `backend-protocol: HTTPS` and no `upstream-tls-sni`, the server name is taken from the rule's first backend Service, and `InvalidUpstreamTLS` and `UpstreamTLSSNIAmbiguous` warnings appear as on an Ingress. It also reads `upstream-tls-ca` (nginx: `proxy-ssl-secret`), the `hsts*` annotations and `sticky-sessions`, with the same values, size limits and events as on an Ingress: the CA Secret MUST be in the HTTPRoute's own namespace, an HTTPRoute sets the HSTS of a host only when its own namespace owns the host (see the HSTS item), and `sticky-sessions` on any route turns sticky sessions on for the whole proxy. They are settled after the routes are programmed, so a route that is dropped sets none of them. No annotation is left unread on such an HTTPRoute, other than the three refused above. It takes Synapse 0.8.9 or newer.
- **`spec.routeDefaults` sets the two switches for the whole proxy.** `forwardedFor` and `circuitBreaker` are each `true`, `false` or unset. Synapse has only per-route keys, so the operator writes an effective `false` onto every route the proxy serves: Ingress routes, redirect routes and the routes of a SynapseProxy Gateway HTTPRoute, whether a path or an expression chooses them. A route's own annotation wins over the default, so `synapse.gen0sec.com/forwarded-for: "true"` turns the header back on for one route under a `false` default, and `false` turns it off for one route when the default is unset or `true`. A value of `true`, or unset, writes nothing. A passthrough host and the ACME solver routes never take a default. `--ingress-mode` and `--gateway-api` have no SynapseProxy, so they take none. **Warning:** with `forwardedFor: false` Synapse does not write `X-Forwarded-For`, so a client-sent value reaches the back-end untouched: a back-end MUST NOT trust it for the client address on any route that has not turned the header back on. Synapse's own WAF and access log still read the header as the client sent it, so a client can put a false address in both. It takes Synapse 0.8.10 or newer: an older Synapse refuses the whole routes file as soon as either switch is `false`.
- **`spec.routeDefaults.passiveHealth` sets how a failing back-end is passed over, for every route.** `maxConnectFailures` is how many connect failures in a row pass a server over (`0` turns it off) and `ejectionSeconds` is how long it is then skipped (1 to 86400; Synapse refuses more than a day). Each is written as `max_connect_failures` and `ejection_secs` under the top-level `passive_health` of the routes file, and only when set, so an unset knob keeps Synapse's own default of 3 failures and 30 seconds. With no `passiveHealth` the routes file has no `passive_health` key. The block counts against the routes ConfigMap size like the other top-level keys. `--ingress-mode` and `--gateway-api` have no SynapseProxy, so they take none. It takes Synapse 0.8.11 or newer: an older Synapse may refuse a routes file with the key.
- **Two annotations set the passive health of one route.** `synapse.gen0sec.com/passive-health-max-connect-failures` is how many connect failures in a row pass a server over (an integer of 0 or more; `0` turns it off), and `synapse.gen0sec.com/passive-health-ejection-seconds` is how long it is then skipped (an integer from 1 to 86400). They are written as the route's `passive_health`, only for the one that is set. Synapse layers each knob on its own, so a route's annotation wins over `spec.routeDefaults.passiveHealth` for that knob only, and the other knob keeps the proxy's value. A value that is not an integer in range is ignored with an `InvalidRouteSetting` warning on the Ingress or HTTPRoute, and the route keeps the default. They are read beside the timeout annotations: on an Ingress, on an HTTPRoute in `--ingress-mode` and `--gateway-api`, and on an HTTPRoute attached to a SynapseProxy Gateway; they apply to the routes of the object that carries them, and a passthrough host takes neither. Synapse also takes `passive_health` on a host, but the operator sets it per route only. With neither annotation the routes file is unchanged. It takes Synapse 0.8.11 or newer: an older Synapse refuses a routes file with the key.
- **`spec.upstreamTLS` sets the default for the back-ends of the proxy.** `verify` turns checking on or off, and `caSecretRef` (`name`, and `key`, which defaults to `ca.crt`) names a Secret in the namespace of the `SynapseProxy`. A route's own annotations win. It is written as the top-level `upstream_tls` of the routes file.
- **HSTS is set for the whole proxy or per host.** `spec.hsts` (`maxAgeSeconds`, `includeSubdomains`, `preload`) writes the top-level `hsts` of the routes file. `preload` MUST come with `maxAgeSeconds` of at least 31536000 and `includeSubdomains: true`, or the API server refuses the proxy. On an Ingress or HTTPRoute, `synapse.gen0sec.com/hsts` (`off` or `false` turns it off for the host), `hsts-max-age`, `hsts-include-subdomains` and `hsts-preload` write the `hsts` of each of its hosts, and a host's setting replaces the proxy-wide one as a whole. A per-host policy needs `hsts-max-age`. A value that is not valid, or a `hsts-preload` without a `hsts-max-age` of at least 31536000 and `hsts-include-subdomains`, drops that setting with an `InvalidHSTS` warning. Only the namespace that owns a host may set its HSTS. Under `hostOwnership` that is the namespace that holds the host: for an Ingress its own namespace, for an HTTPRoute the namespace of the Gateway it is attached to, since a route claims its hosts through the Gateway; so an HTTPRoute sets HSTS only from the owner's namespace, which on a shared Gateway is the Gateway's namespace, and an HTTPRoute of another namespace attached to it is refused, unless delegation is on (below); otherwise it is the namespace of the first object, in render order, to program a route on it, whether or not that object sets HSTS. An object sets HSTS for a host only once its own route on the host is programmed, so a dropped route or an unresolved backend sets nothing. A setting from another namespace is refused, unless delegation is on (below), with a `HostSettingConflict` warning that names the owner. Within the owner namespace, when two objects set different HSTS for one host, the first in order of namespace and name wins, and the other gets the same warning. **Opt in to delegation with `spec.gatewayHSTSDelegation: true` on the SynapseProxy, or `--gateway-hsts-delegation` with `--gateway-api`; it is off by default.** An HTTPRoute that attached to a host through a Gateway of the host owner's namespace then sets that host's HSTS from any namespace. Only the first Gateway the route attached to the host with, in `parentRefs` order, counts: a route whose first Gateway is in another namespace is refused, whatever its later parents are. A route on another Gateway, or on a host that the Gateway's namespace does not own, is refused. Delegation only fills a gap: the owner namespace's own setting replaces a delegated one, and the displaced route gets a `HostSettingConflict` warning. Ingresses render before Gateway routes. Among the owner's objects, and among delegated routes, the first in order of namespace and name wins. **The risk is across tenants:** with it on, every namespace that can attach an HTTPRoute to the shared Gateway can set, or turn off with `hsts: off`, the HSTS of the hosts that Gateway's namespace owns, and a browser keeps a policy it was served for its max age. Turn it on only when every such namespace is trusted with those hosts. On a SynapseProxy, the listeners' `allowedRoutes` limit which namespaces can attach. With `--gateway-api` nothing limits them: the older path does not read `allowedRoutes`, so every namespace whose HTTPRoute names the Gateway can do it. A passthrough host takes no per-host HSTS. They are read on an HTTPRoute attached to a SynapseProxy Gateway under this rule: the Gateway's namespace is not proof of ownership for a route outside it. It takes Synapse 0.8.9 or newer.
- **To take traffic on a node's own address,** set `spec.hostNetwork: true`. The pods then run in the network namespace of their node and each listener binds that node's port, as a DaemonSet with `hostNetwork` did, so a load balancer that connects to a node's public address reaches a real socket on the host and not the cluster's host-port rules (which a `LoadBalancer` Service on k3s uses). A node runs one such pod per listener port; a pod stays Pending on a node where the port is taken, for example by an older proxy, which is how a node is handed over: keep the old one off it. A rollout replaces the pods in place, one at a time (`maxSurge: 0`, `maxUnavailable: 1`), since a new pod cannot start beside the old one. The Service has to be of type `ClusterIP`. Synapse's internal services bind the node's loopback, so a second such proxy on a node needs its own `proxy.internal_services.port` in `spec.config`.
- **To cap the TCP MSS of a listener,** set `tcpMSS` (88 to 32767) on it. Synapse lowers the MSS of the connections that listener accepts, in both directions, in a TC stage of its BPF firewall. A client that offers less keeps it. The listener's address selects the packets, so every host on the listener is clamped. It needs Synapse 0.8.9 or newer with `firewall.mode` `auto` or `xdp`, on Linux. With `none`, `nftables` or `iptables`, or where the stage cannot attach, nothing is clamped: Synapse logs an error per listener and serves anyway. The field is unset by default, which renders nothing.
- **To tune the proxy server,** set `spec.server`. Synapse reads these at start, so a change rolls the pods. It needs Synapse 0.8.10 or newer. Every field is optional, and an unset one renders no key, which leaves Synapse's default:
  - `threads` (1 to 1024, or `auto`) is the number of request threads. An explicit value always wins. Unset, when `spec.resources` has a CPU request and no CPU limit (a LimitRange default is not seen), the operator renders the request rounded up (`500m` gives 1, `1500m` gives 2; above 1024 it is capped), because `auto` would count every CPU of the node. With a CPU limit, or no request, nothing is rendered and `auto` follows the container's CPU quota. Synapse 0.8.9 ran one thread; an operator upgrade rolls the pods once for a proxy that has a CPU request and no limit. A value above the CPU count is allowed, and Synapse logs a warning.
  - `workStealing` (Synapse's default is `true` before 0.8.11 and `false` from 0.8.11), `upstreamKeepalivePoolSize` (1 to 65536, default 128) and `listenerTasksPerFD` (1 to 64, default 1).
  - The four keys under `proxy.server` are refused in `spec.config`, as is the `pingora` alias.
- **Rule tags.** `spec.tags` and `spec.excludeTags` render Synapse's top-level `tags` and `exclude_tags`. The proxy then loads only the platform rules whose tags match; an untagged rule always loads. A selector is 1 to 64 characters of `a-z`, `0-9`, `_` and `-`, and MAY end in `*` to match a prefix (`web-*`). Each list holds up to 64 selectors. An empty list means no filter. A selector that is well formed but matches no tag is accepted, and the proxy then loads only the untagged rules: a typo silently drops every tagged WAF, firewall and access rule. Check the rule match counts Synapse reports after a change. An exclude never removes an untagged rule. They need Synapse 0.8.10 or newer; the operator does not check the image version. A change rolls the pods. Both keys are refused in `spec.config`.
- **To run Lua snippets in the proxy,** set `spec.snippet.accessByAxon`, `spec.snippet.flowByAxon` or both. It works as [the agent's snippets](#lua-snippets) do: each phase names a ConfigMap in the proxy's namespace and 1 to 16 keys of it, in run order. At least one phase MUST be set. The operator renders `snippet.enabled: true` and `snippet.access_by_axon.files` or `snippet.flow_by_axon.files`, and copies the files into the config Secret as `axon.access.<i>…` and `axon.flow.<i>…`. A change to a file gives it a new name, so the Secret changes and the Deployment rolls.
  - **The ConfigMap is trusted code.** The proxy pod is not privileged, but it handles all the traffic and holds its secrets (TLS private keys, the sticky key). Whoever can edit the ConfigMap runs Lua there. Give it the same RBAC as the SynapseProxy itself, in a namespace only proxy admins can write. Synapse's sandbox bounds a buggy script, not a hostile one.
  - **Ownership holds only while `spec.snippet` is set.** Then `snippet.enabled` is refused in `spec.config`, and so are `file`, `files` and `block` of each phase that is set. A typed setting below is owned the same way, but only while it is set. Every other key under `snippet` passes through, and so does a key whose typed setting is unset. A phase that is not set is not owned.
  - **A change reaches the pods only through a roll.** The config Secret is immutable and named after the hash of its content, so a new file means a new Secret and a new Deployment revision. A pod the roll has not reached keeps the old files, and kubelet does not change them. A file Synapse cannot compile or vets as unsafe is logged and the proxy runs without it, unless `spec.snippet.required` is `true`: then the pod fails to start and the roll stalls.
  - **The typed settings are the same as the agent's,** under [Lua snippets](#lua-snippets), with the phase settings on each phase that is set.
  - **`filters` belong to the flow phase.** Synapse refuses `snippet.access_by_axon.filters`, and the CRD refuses `spec.snippet.accessByAxon.filters`. Use `spec.snippet.flowByAxon.filters`, or put the logic in a file.
  - **A source the operator cannot read changes nothing that runs.** `ConfigValid` is false with `SnippetSourceNotFound`, `SnippetKeyNotFound` or `SnippetTooLarge`, and the Deployment stays as it was. A file is at most 256 KiB, and the config and the snippet files together MUST stay under 1,000,000 bytes.
- **Behind a layer 4 load balancer that sends the PROXY protocol,** set `spec.proxyProtocol.enabled: true` (and, if the default does not suit, `timeoutMs`). The proxy then reads the header, v1 or v2, before the TLS handshake and takes the client address from it. `proxy.protocol` is refused in `spec.config`.
  - **`spec.proxyProtocol.trustedSources` names the peers whose header is accepted:** IP addresses or CIDRs, at most 64, and it needs `enabled: true`. It takes Synapse 0.8.11 or newer. From 0.8.11 Synapse ignores the header from every peer that is not listed, and with no list from all of them, so the proxy sees the load balancer's address. An enabled proxy with no sources is not refused, because that would break existing objects at upgrade. It raises a Warning event, `ProxyProtocolUntrusted`, when the proxy enters that state; the next bullet describes the condition behind it. The list is not copied from `trustedProxies`: that one names the layer 7 hops that forward a client address, this one the layer 4 peers that send the header. A change rolls the pods, as any config change does.
  - **The `ProxyProtocolTrusted` condition says when the trust is wrong.** It is `False` with `NoTrustedSources` while the protocol is on and the list is empty, and with `TrustsEveryPeer` when an entry has prefix length 0 (`0.0.0.0/0`, `::/0`): Synapse accepts it, but then any client can forge its address with a PROXY protocol header. The condition is absent otherwise. Each time an object enters one of these states it gets a Warning event, `ProxyProtocolUntrusted` or `ProxyProtocolTrustsAll`. An object that was already in the state when the operator was upgraded is reported on its next reconcile.
- **`spec.config` takes the Synapse settings that have no field.** A key the operator owns, such as `mode` or the listeners, is refused there and reported in the `ConfigValid` condition; it is never silently overridden. An invalid configuration changes nothing that is running.
- **`spec.telemetry.otlp` sets where the proxy sends its telemetry, and the headers it sends.** It takes the same fields as [the agent's OTLP export](#otlp-export). A header takes its value from `value` or from a Secret, never both. Use a Secret for a credential.
  - The Secret key holds the whole header value, `Bearer ` included. It MUST be in the proxy's namespace. Surrounding whitespace is trimmed.
  - The operator writes the value into the proxy's configuration Secret. Whoever may read that Secret can read it.
  - A missing Secret or key, or an empty value, is reported in the `ConfigValid` condition. Nothing that is running changes.
  - A change to the Secret rolls the pods.
  - `headers` needs `endpoint`. A name MUST NOT appear twice, whatever its case. There are at most 16 headers.
  - While `spec.telemetry.otlp` is set, `spec.config` MUST NOT set `telemetry.otlp`. Other `telemetry` keys stay yours.
- **`spec.captcha` sets the provider and the keys of the captcha challenge.** `provider` is `hcaptcha`, `recaptcha`, `turnstile`, `prosopo` or `gen0sec`, and has no default. Synapse needs the site key, the secret key and the JWT secret.

  ```yaml
  spec:
    captcha:
      provider: turnstile
      siteKey: <public site key>
      secretKeySecretRef: {name: captcha, key: secret-key}
      jwtSecretSecretRef: {name: captcha, key: jwt-secret}
  ```

  - Set exactly one of `siteKey` and `siteKeySecretRef`. `secretKeySecretRef` and `jwtSecretSecretRef` are required. `gen0sec` is the exception, as the next bullet says.
  - **`gen0sec` takes all three keys or none.** It needs Synapse 0.8.12 or newer. With no keys, Synapse fetches them with the platform API key, so `spec.platform.apiKeySecretRef` is required, and `spec.config` MUST NOT set `platform.enabled: false` or an empty `platform.base_url`. A partial set of keys is refused.
  - `baseURL` is for `gen0sec` only and sets the captcha service. Unset, it is `https://challenge.gen0sec.com` with your own keys, and the address the platform sends with fetched keys. With static keys for your own server, `baseURL` MUST be set; otherwise the secret key and tokens go to `https://challenge.gen0sec.com`. Visitors load the widget from it, so they MUST be able to reach it. It MUST be an https URL, or http on localhost or a loopback address, without userinfo, query or fragment.
  - The JWT secret signs the token of a visitor who solved the captcha. It MUST be at least 32 characters. A new one makes visitors solve the captcha again.
  - A Secret MUST be in the proxy's namespace. Surrounding whitespace is trimmed. A value MUST be one line.
  - The operator writes the values into the proxy's configuration Secret. Whoever may read that Secret can read them.
  - A missing Secret or key, or a value the operator refuses, is reported in the `ConfigValid` condition. Nothing that is running changes.
  - A change to a Secret rolls the pods.
  - While `spec.captcha` is set, `spec.config` MUST NOT set `proxy.captcha.enabled`, `provider`, `site_key`, `secret_key`, `jwt_secret`, `secret_key_file` or `jwt_secret_file`. `token_ttl`, `cache_ttl`, `one_shot` and `verify_url` stay yours, and so does `base_url` unless `spec.captcha.baseURL` is set. Without `spec.captcha`, all of them are yours.

  A `gen0sec` captcha with its keys from the platform needs Synapse 0.8.12 or newer. Put the platform API key in a Secret, for example with `kubectl create secret generic gen0sec-platform --from-file=api-key=<file>`:

  ```yaml
  spec:
    image: <Synapse 0.8.12 or newer>
    platform:
      apiKeySecretRef: {name: gen0sec-platform, key: api-key}
    captcha:
      provider: gen0sec
  ```

  With your own keys, for example for a self-hosted captcha server, set all three and `baseURL`. Without `baseURL`, the secret key and tokens go to `https://challenge.gen0sec.com`:

  ```yaml
  spec:
    image: <Synapse 0.8.12 or newer>
    captcha:
      provider: gen0sec
      baseURL: https://captcha.example.com
      siteKeySecretRef: {name: captcha, key: site-key}
      secretKeySecretRef: {name: captcha, key: secret-key}
      jwtSecretSecretRef: {name: captcha, key: jwt-secret}
  ```
- **Certificates come from the Ingresses' TLS Secrets,** for example from cert-manager. Synapse's built-in ACME client is not used. A certificate for a concrete host is stored as `<host>.crt` and `<host>.key`; one for a wildcard or no host as `<namespace>_<secret>.crt` and `.key`. A host named `cert`, `chain`, `fullchain` or `default` is stored the same way: Synapse names a file of the first three after its directory, and `default` is what a config written for an older operator may still name as its default certificate. The operator's own default certificate is `_default`, which no host can take. A custom `proxy.default_certificate` SHOULD name `_default` or a `<namespace>_<secret>` stem. A name longer than 249 characters is cut to 232 and followed by `_` and 16 hex digits of its hash, so that it fits a Secret key and a file name.
- **The proxy has a default certificate of its own.** The operator generates a self-signed one (CN `synapse-default`, no SANs, valid for a year) and stores it as `_default.crt` and `_default.key` beside the others. It is generated again only when it is missing, unparseable or within 30 days of expiry. A `SynapseProxy` serves it by default (`proxy.default_certificate: _default`; `spec.config` can name another). With `--ingress-mode`, the config is yours: set `default_certificate: _default` in it, or Synapse serves whichever certificate it reads first, which can be any tenant's. A client that sends no SNI, or a name no certificate matches, gets this certificate and sees it as untrusted.
- **Ingresses and, where its CRDs are installed, the Gateway API.** See [below](#gateway-api-for-a-synapseproxy) for what of it is served.
- **Not together with `--ingress-mode` or `--config-sync`** in one operator process.
- **With `--namespace`, only that namespace is seen.** A proxy elsewhere is not run, and an Ingress elsewhere is not served, whatever its class; nothing reports either.
- **Synapse 0.8.10 changes three behaviours that a `SynapseProxy` meets.**
  - A route whose servers are all down answers `503`. It no longer falls through to a shorter route such as `/`. The body is the `error` response page when one is set, and the text `503 Service Unavailable` otherwise. Synapse counts each such answer in `synapse_route_all_down_total{host,route}`. If you relied on the fall-through as a fail-over, list the fail-over servers in the route itself.
  - Without `HOME_NET`, Synapse counts `10.0.0.0/8`, `172.16.0.0/12` and `192.168.0.0/16` as home. The operator renders no `HOME_NET` for a `SynapseProxy`, so this applies to every one. A rule such as `ids.src_home_net == 1` now matches private sources too, and a rule written for internet sources only (`ids.src_home_net == 0`) no longer matches them. To decide it yourself, set `ids.address_vars.HOME_NET` in `spec.config`. The operator does not own that key on a `SynapseProxy`. Synapse's own default is written `[10.0.0.0/8,172.16.0.0/12,192.168.0.0/16]`.
  - A `force_https` redirect answers `308` to a method other than GET and HEAD, which keep `301`, so a client repeats a POST as a POST. `:443` is left out of the `Location` header.
- **Synapse 0.8.11 changes behaviours that a `SynapseProxy` or `SynapseAgent` meets.** The fields below take effect only from 0.8.11. Read this before you move the image.
  - **PROXY protocol headers are applied only from `spec.proxyProtocol.trustedSources`.** Before, a header from any client set its source address. Now a header from a peer outside the list is ignored, and an empty list ignores every header. Set `trustedSources` BEFORE you move the image to 0.8.11, or the proxy sees the load balancer's address and its requests fail. The `ProxyProtocolTrusted` condition is `False` while the list is empty or trusts every peer.
  - **`CF-Connecting-IP`, `True-Client-IP` and `X-Real-IP` are no longer believed.** The client is found from `X-Forwarded-For`, walked from the right past `spec.trustedProxies`. If you relied on one of the three headers, set `spec.clientIPHeader` to its name, and only when every trusted proxy overwrites it.
  - **`work_stealing` now defaults to `false`.** With it off, each request thread accepts on its own copy of every listening socket and serves what it accepts. `listenerTasksPerFD` is then ignored. Idle upstream connections are kept per thread and are not shared, so upstream idle sockets can grow. A few very heavy connections can load one thread unevenly. To keep the old behaviour, set `spec.server.workStealing: true`. A proxy that sets the field is unchanged. The operator renders no key when the field is unset, so every proxy that leaves it unset is affected.
  - **A server that fails to connect three times in a row is skipped for 30 seconds.** Connect timeouts, refusals and TLS handshake failures count. A route whose servers are all skipped picks among them as before. `spec.routeDefaults.passiveHealth` changes the numbers or turns it off (`maxConnectFailures: 0`), and two annotations do the same for one route. They are described above.
  - **Synapse refuses a stricter routes file.** A repeated key at any depth, a route with `respond` and upstreams, a host on a listener the proxy does not have (or on `listeners: []`) and `tls.terminate.key` are errors now. On a reload the previous routes are kept. On a first start nothing is served. The operator renders none of `respond`, `listeners` or `tls.terminate.key`. A routes file from another source is at risk. Run `synapse --check-config` on it before the upgrade, or turn on `spec.configCheck.routes`.
  - **Secret query parameters are masked in logs and events.** The value of `api_key`, `token`, `password`, `secret`, `signature`, `session` and the other names of Synapse's built-in list is written as `[REDACTED]`. `query_hash` is computed from the masked query, so it changes for such URLs, and a dashboard or rule keyed on the old hash stops matching. `spec.logging.redactQueryParams` replaces the list, and `[]` turns masking off.
  - **`/v1/metrics` on the control socket answers `403` to a peer that is neither root nor the daemon's user.** A scraper that reads it as another user MUST run as one of them. In proxy mode the HTTP `/metrics` endpoint is the alternative. The operator does not scrape the socket.
  - **The lateral-movement pack has 15 rules.** Three new `log` rules, `lm-new-snmp`, `lm-new-ipmi` and `lm-new-tftp`, fire on a UDP service that is new for a source. They need `spec.eastWest.baseline` and `udp.enabled`, and stay silent while the baseline learns.

### Configuration check

Before a configuration reaches the Deployment, the operator runs the proxy's own image with `synapse --check-config` against it, in a Job. The Job mounts the same rendered configuration as the workload, API key, OTLP header values and captcha keys included, and an empty routes file. It has no certificates, no sticky-session key and no data directory. It runs as a non-root user with a read-only root filesystem and no capabilities. With `spec.volumes` set it runs as root, as the proxy does, and also gets [some of those volumes](#extra-proxy-volumes). The image MUST be Synapse 0.8.9 or newer; an older one has no such flag, and the check cannot run.

`spec.configCheck.policy` says what to do when the check gives no answer:

| Policy | Check could not run (Jobs forbidden, the check Job refused by the API server, no verdict in 120 s, any exit code but 0 and 1) |
| --- | --- |
| `IfPossible` (default) | The configuration is applied, with a Warning event `CheckConfigNotRun`. |
| `Required` | The configuration is held, with `ConfigValid` Unknown and reason `CheckConfigNotRun`, and after 5 minutes a new Job replaces the one that gave no answer, and runs the check again. |
| `Off` | No Job is created. |

There is one exception under `IfPossible`: when the API server refuses the check Job, the configuration is held as under `Required`, because the workload is built from the same spec. A change to the spec runs the check again at once.

Whatever the policy, a refusal (exit 1) holds the configuration: `ConfigValid` is False with reason `CheckConfigFailed` and Synapse's error lines, with the API key, the OTLP header values and the captcha keys redacted. A check still running holds it with reason `CheckPending`, and an image that cannot be pulled with `CheckImageNotPulled`. A held configuration leaves the running Deployment and its configuration Secret as they are, and nothing is pruned.

A check is valid for one image and one configuration. `status.configCheck` records which, and its result, so a finished check is not run again once its Job is gone. A newer spec replaces a check still running for an older one. An image that cannot be pulled keeps that verdict after the Job's deadline has removed its pod.

The operator needs the `batch` `jobs` grants (get, list, watch, create, delete and patch, and `jobs/finalizers`) and `pods` read access, all in `config/proxy-controller/rbac.yaml`. The operator asks the API server at startup whether it may list, watch, create, delete and patch Jobs. If it may not, it starts without watching Jobs and runs no check: policy `IfPossible` applies the configuration with the `CheckConfigNotRun` warning, and `Required` holds it. The log says which verbs are missing. The check is made once, at startup: restart the operator after the role is fixed.

### Checking routes changes

By default a change to an Ingress or Gateway is written to `<name>-upstreams` without a check, and Synapse validates it when it reloads. `spec.configCheck.routes: true` makes the route controller run `synapse --check-config` on every changed routes file first, in a Job of its own, with the proxy's rendered configuration and the candidate routes file. Only a file that passes is written. It is off by default, and `policy: Off` turns it off too.

- **Every routes change waits for the check.** On the P25 measurements (one machine, k3s in Docker) the median was about 3.5 s from the edit to the verdict, and the worst case 6.4 s. That is the delay each change gets with the opt-in on, and it is not a promise for another cluster.
- **A refusal keeps the routes that run.** The candidate is not written, nothing about it is announced, and the proxy controller sets `RoutesValid` to False with reason `CheckConfigFailed` and Synapse's message. A Warning event `CheckConfigFailed` goes on the `SynapseProxy`, once per verdict. A later good change is checked and written as usual. Changes that arrive together are checked as one: a newer candidate replaces the Job of an older one.
- **The objects of a refused change are warned.** The Ingress or HTTPRoute whose route or host is in the refused candidate, and not in the routes in use, gets a Warning `RoutesChangeRefused`, once per verdict. It names that object's own hosts and points to the `RoutesValid` condition of the `SynapseProxy`. It never carries Synapse's message, which can name other tenants. No object is warned when more than 20 changed, when the routes in use were refused, or when the change cannot be attributed to an object: a removed route, or a change of a proxy-wide setting.
- **The policy is the one of the [configuration check](#configuration-check).** Under `IfPossible` a check that gives no answer, a refused check Job included, lets the routes through with a Warning `CheckConfigNotRun`, and `RoutesValid` is Unknown. It is asked again on the next change. Under `Required` the routes are held and the check is retried every 5 minutes.
- **Only the first routes file is not checked.** While neither `<name>-upstreams` nor the proxy's Deployment exists, the file is written at once with a Warning `RoutesNotChecked`: the proxy waits for its routes, so holding them would hold it for ever. After that, a missing Deployment (with routes present), a missing configuration Secret or a missing sticky-session Secret lets the routes through unchecked under `IfPossible` and holds them under `Required`, retried every 10 seconds. A missing `<name>-upstreams` with a Deployment is checked as usual. A missing API key Secret does not stop the check: the key is only redacted from Synapse's message.
- **A hold is visible.** A routes change held without a verdict (the image cannot be pulled, the check could not run under `Required`, a Secret is missing) is a Warning on the `SynapseProxy` once, and `RoutesValid` is `Unknown` with that reason and message, also in `status.routesCheck.reason`.
- **A verdict is for one proxy configuration.** It is keyed on the image, the candidate, the configuration Secret the check mounts and, when `spec.volumes` is set, the volumes and mounts. A change to the proxy's configuration checks the held routes again.
- **Held routes are not reported as programmed.** While a change is held, the statuses of a Gateway and an HTTPRoute that already have one are left as they were, as the routes that run are the old ones. A new Gateway shows `Programmed=False` with the reason `RoutesHeld`.
- **The check pod can read the sticky-session key,** but only when the candidate routes use sticky sessions. This widens the rule that the check pod holds no sticky-session key, under this opt-in only. The Secret is mounted with its default mode, which every user can read, as the check pod runs as a non-root user with no group the file could belong to.
- **The check pod sees the certificate names, not the certificates.** Synapse 0.8.11 refuses a `tls.terminate.cert` that the certificates directory does not provide, and it looks at file names only. So the check pod gets an empty file for each key of `<name>-certs` at `/etc/synapse/certs`, carried in the check's own ConfigMap. No certificate or private key is copied, and that Secret is not mounted. A certificate added or removed checks the routes again; a pass recorded for routes that already run stays until the new check returns. A missing `<name>-certs` Secret is treated as a missing input, like the configuration Secret.
- **No per-object Warnings yet.** A refusal is reported on the `SynapseProxy`, not on the Ingress or Gateway that caused it.

`RoutesValid` appears on the `SynapseProxy` only while `spec.configCheck.routes` is set and a verdict is recorded in `status.routesCheck`. It is `True` (`RoutesChecked`) after a pass, `False` (`CheckConfigFailed`) for a refusal and `Unknown` for a change applied without a check (`CheckConfigNotRun`) or held without a verdict. A pass, or an unknown verdict from a check that could not run, stays while the routes it is about are the ones that run. A write without any check clears the condition. It goes when another change is checked or the opt-in is removed.

### Extra proxy volumes

`spec.volumes` and `spec.volumeMounts` add volumes to the proxy pod. The volumes follow the operator's own in the pod. The mounts go into the Synapse container, in spec order. Each list takes at most 16 entries. Volumes are keyed by `name` and mounts by `mountPath`, so one volume MAY be mounted at several paths, and two mounts on one path are refused when you create the resource.

```yaml
spec:
  volumes:
    - name: rules
      configMap:
        name: my-rules
  volumeMounts:
    - name: rules
      mountPath: /etc/synapse/rules
      readOnly: true
```

A `hostPath` mount gives the proxy pod access to the node's files. The pod is privileged and runs as root, so whoever may create or change a `SynapseProxy` can read and change what the mount holds.

The operator refuses the spec with `ConfigValid=False`, reason `InvalidVolumes`, when:

- a volume name is not a DNS label, or a volume sets no source or more than one;
- a volume is named `config`, `upstreams`, `certs`, `sticky-key`, `data` or `cert-names`, which the operator uses;
- a mount names a volume that `spec.volumes` does not hold;
- a mount path is not absolute, or equals, contains or lies inside `/etc/synapse/config`, `/etc/synapse/upstreams`, `/etc/synapse/certs`, `/etc/synapse/sticky` or `/var/lib/synapse`;
- a mount sets `subPath` or `subPathExpr`. Kubelet does not refresh such a mount.

The message names the entry. What runs is left as it is.

Adding, removing or changing a volume or a mount changes the pod template, so it rolls the pods. The operator does not check the volume sources. A missing ConfigMap or Secret keeps the pod from starting.

The [configuration check](#configuration-check), the [routes check](#checking-routes-changes) and the tenant response pages check get the ConfigMap, Secret and projected volumes, read-only. They run as root while `spec.volumes` is set, still with no capabilities. A projected volume is mirrored without its other sources, such as a service account token. The check cannot mount any other volume, such as a `hostPath`, an `emptyDir`, a persistent volume claim or a CSI volume, and a projected volume that lost a source counts as one. While such a volume is mounted, a refusal by Synapse is no verdict, since the missing files may be its cause. **Under the default policy, `IfPossible`, the refused configuration or routes file is then applied with only a `CheckConfigNotRun` warning.** If you mount such a volume, you SHOULD set `spec.configCheck.policy: Required`, which holds it instead. The tenant response pages check does not depend on the policy: pages that never passed stay unused and are checked again later, and pages that passed before stay in use.

While the operator refuses `spec.volumes`, the routes and tenant response pages checks mount none of them. If the spec mounts any, a refusal is no verdict either.

A change to the content of a mounted volume does not run a check again. A change to the `SynapseProxy` spec runs a refused configuration check again, even when the configuration is the same. It does not by itself run a refused [routes check](#checking-routes-changes) or tenant pages check again. Each of those runs again after a change to the image, the proxy's configuration, the mounted volumes or their mounts. The routes check also runs again when the routes or the certificate file names change, and the tenant pages check when the pages of that tenant change.

### Custom response pages

`spec.responsePages` replaces the pages Synapse answers with. It names a ConfigMap in the proxy's namespace and, for each of `block`, `deny`, `challenge`, `challengeFailed`, `rateLimited`, `error` and `requestError`, the keys that hold the `html`, `json` and `text` templates. Each page MAY set `csp`, or `disableCSP: true`, but not both. These are the global pages. At least one page or one set MUST be set, and so MUST at least one field of it.

```yaml
spec:
  responsePages:
    configMapRef: {name: edge-pages}
    block:
      html: block.html
      json: block.json
      csp: "default-src 'none'; style-src 'nonce-{nonce}'"
    challenge:
      html: challenge.html
```

Synapse ships reference templates in `crates/synapse-waf/templates/response_pages/`: `block`, `deny`, `error`, `rate_limited` and `request_error`, each as `.html`, `.json` and `.txt`, and `challenge.html`. A `challenge` page MUST call `captcha_form()` exactly once.

- **Pages need Synapse 0.8.10.** Synapse 0.8.9 refuses the `response_pages` key, so the check below refuses the configuration.
- **A file is at most 256 KiB, and the files together are at most 256 KiB.** They MUST be UTF-8. `ConfigValid` is false with `ResponsePagesSourceNotFound`, `ResponsePagesKeyNotFound`, `ResponsePagesTooLarge` or `ResponsePagesInvalid` when the ConfigMap or a key is missing, or a file breaks a limit. The Deployment stays as it was.
- **The templates travel in the routes ConfigMap `<name>-upstreams`,** as `page.global.<page>.<html|json|txt>`, beside `upstreams.yaml`. Synapse reloads a template when it changes, so an edit rolls no pod and leaves `upstreams.yaml` as it was. A change of the `csp` settings or of the set of pages changes `upstreams.yaml`, which Synapse reloads as well.
- **A set is served only after the configuration check passed it.** The check Job compiles the set from a copy of the routes file that holds the pages, and its key includes the content of every file. Only a set that passed is copied to `<name>-response-pages`, which the operator owns and no pod mounts. The routes controller reads that copy and never your ConfigMap. A refused or unchecked edit leaves the set that passed in place.
- **A passed set waits for an image rollout.** When the edit changes the image, or pods of another image still run, the copy is written only once the Deployment has rolled out; until then the previous set stays. A stuck image rollout holds new pages until it completes. A page-only edit with an unchanged image is accepted at once, whatever state the pods are in.
- **When the check cannot run** under `IfPossible`, the configuration applies and the new pages are held, with the `CheckConfigNotRun` warning. A held set is checked again every 5 minutes. The retry holds nothing but the pages, and a later pass accepts them. With no access to Jobs the pages are never applied: fix the role and restart the operator, or set the policy to `Off`. Under `Required`, or when the API server refuses the check Job, the whole configuration is held.
- **With `spec.configCheck.policy: Off` the pages are served unchecked.** Check them by hand first, with `synapse --check-config --upstream-conf <routes file>`, against a routes file that holds the `response_pages` block.
- **Unsetting `spec.responsePages` stops the pages.** The copy is emptied, and the routes ConfigMap loses its `page.*` keys. Keys that are not the operator's are left alone.
- **The routes ConfigMap counts the page files** towards its size limit. When the routes, the CA files and the pages do not fit, the pages are dropped first, with a `ResponsePagesTooLarge` warning on the proxy, and Synapse serves its built-in pages. The CA files are dropped only if the routes still do not fit. A `<name>-response-pages` ConfigMap that is not the operator's is left alone while no pages are set; with pages set, it gives `NameCollision`. Older modes that render no routes ConfigMap serve no pages.

#### Page sets per host

`spec.responsePages.sets` lists named sets, up to 16. A set has a DNS-label `name`, unique in the list, and the same page fields as the global pages. A proxy MAY set only `sets`, with no global page. The sets read their keys from the same ConfigMap, `spec.responsePages.configMapRef`.

```yaml
spec:
  responsePages:
    configMapRef: {name: edge-pages}
    block: {html: block.html}
    sets:
      - name: strict
        block: {html: strict-block.html, json: strict-block.json}
```

An Ingress or an HTTPRoute picks a set with the annotation `synapse.gen0sec.com/response-pages: strict`. Synapse then serves that set on the hosts of the object.

- **A set page replaces only the formats it names.** A format the set does not name, and a page it does not set, come from the global pages.
- **Only the owner of a host picks.** The owner is the namespace that holds the host's first route, as for HSTS. A pick from another namespace is ignored, and delegation does not apply. The host keeps the global pages, and the object gets a `Warning` event with the reason `ResponsePageSetNotOwner`.
- **An unknown set gives the host the global pages,** with a `Warning` event with the reason `ResponsePageSetUnknown`. The route is never refused.
- **Two different picks for one host conflict.** The first one wins, and the other object gets a `HostSettingConflict` event.
- **A set is served only after the check passed it,** like the global pages. Its files are `page.set.<set>.<page>.<html|json|txt>` in the routes ConfigMap, and they count towards its size limit. An edit of a set's file rolls no pod and leaves `upstreams.yaml` as it was. A removed set loses its files. Synapse reads the per-host reference from `upstreams.yaml`, so it needs 0.8.10, and no host reference is written on a passthrough host.

#### Page sets chosen by a tenant

A tenant MAY bring its own pages. The proxy admin turns it on with `spec.responsePages.allowTenantConfigMaps: true`. It is off by default. It needs `spec.configCheck.routes: true` and a `configCheck.policy` other than `Off`, and the API server refuses the proxy otherwise. The admin pages (`spec.responsePages`) MUST be set too: a tenant set renders only while they are.

An Ingress or an HTTPRoute names a ConfigMap of its own namespace with the annotation `synapse.gen0sec.com/response-pages-configmap: <name>`. The ConfigMap uses the keys of the global pages (`block.html`, `block.json` and so on). It is read as one set and MUST NOT hold more than 64 KiB.

- **Each set is checked first.** Synapse checks the set in a Job of its own, and a set serves only when that check passed. This holds under every `configCheck.policy`. The whole candidate then goes through the routes check like any other change.
- **A set that is pending or refused leaves its host on the global pages.** The same holds for an edited set, until its new content passed both checks. The route is never refused.
- **Only the owner of a host picks,** as for the sets above. A pick from another namespace is ignored, with a `Warning` event with the reason `ResponsePagesConfigMapNotOwner`. A name that is not a ConfigMap of the object's namespace gives `ResponsePagesConfigMapRefused`. A proxy that has not turned it on gives `ResponsePagesConfigMapNotAllowed`.
- **The admin wins.** An object that carries both `response-pages` and `response-pages-configmap` uses the admin set, with a `ResponsePagesConfigMapIgnored` warning. A host that an admin `response-pages` claim holds never takes a tenant set. A tenant set never reaches the host of another tenant.
- **The files are `page.tenant.<id>.<page>.<html|json|txt>`** in the routes ConfigMap. The `<id>` is the first 16 hex characters of the SHA-256 of `<namespace>/<name>`. They count towards the size limit of that ConfigMap.
- **When the routes do not fit, the newest tenant set is dropped first.** Newest means the latest `creationTimestamp` of the ConfigMap, and the later `<namespace>/<name>` when two are equal. An edit does not make a set newer. A dropped set gives its objects a `ResponsePagesTenantTooLarge` warning that names no other tenant, and its hosts serve the global pages. Only then are the global pages dropped, as above.
- **With the switch off nothing changes.** The routes and the ConfigMap are the same as without the feature, and the annotation is ignored with a warning.

### Gateway API for a `SynapseProxy`

Where the cluster has the Gateway API's CRDs, a proxy serves Gateways as well. A `GatewayClass` names the proxy, as an `IngressClass` does:

```yaml
apiVersion: gateway.networking.k8s.io/v1
kind: GatewayClass
metadata:
  name: edge
spec:
  controllerName: gen0sec.com/synapse
  parametersRef:          # which proxy serves this class
    group: synapse.gen0sec.com
    kind: SynapseProxy
    namespace: edge
    name: edge
---
apiVersion: gateway.networking.k8s.io/v1
kind: Gateway
metadata:
  name: web
  namespace: edge
spec:
  gatewayClassName: edge
  listeners:
    - name: http
      port: 80            # a port the SynapseProxy listens on
      protocol: HTTP
      allowedRoutes:
        namespaces:
          from: All
    - name: https
      port: 443
      protocol: HTTPS
      hostname: shop.example.com
      tls:
        certificateRefs:
          - name: shop-tls
      allowedRoutes:
        namespaces:
          from: All
```

An `HTTPRoute` attached to that Gateway is then served by the proxy. The rule the operator follows: what is programmed is exactly what was asked for, and what cannot be is said in the object's status. Nothing is routed more broadly than written.

| | Served |
|---|---|
| Listeners | `HTTP` and `HTTPS` (terminated), on a port the `SynapseProxy` listens on with that protocol |
| Who may attach | `allowedRoutes` by namespace (`Same`, `All`, `Selector`); a parent's `sectionName` and `port` |
| Hosts | exact names and wildcards; a route that names no host takes its listener's |
| Matches | `PathPrefix`, `Exact` and `RegularExpression` paths, `method`, headers (`Exact` and `RegularExpression`) and query parameters (`Exact`), in the precedence the API gives them |
| Backends | Services, with weights; one in another namespace needs a `ReferenceGrant` |
| Certificates | a listener's `certificateRefs`; one in another namespace needs a `ReferenceGrant` |
| Filters | request and response headers: `set`, `add` and `remove` |
| Status | `Accepted`, `Programmed`, `ResolvedRefs` and `PartiallyInvalid`; attached routes per listener; the proxy's addresses |

**What cannot be done is one of two things, and they are not treated alike.**

- **A rule the proxy cannot carry out keeps its requests.** They are answered `404`, and are not served by another rule that happens to match them too: a rule for `/admin` that cannot be served does not hand `/admin` to the rule for `/`. The route says `PartiallyInvalid`, or `Accepted: False` when nothing of it is served. This is a rule with:
  - a redirect, URL-rewrite or mirror filter, or a filter on a backend;
  - a header filter Synapse does not take: one that names a framing or hop-by-hop header (`Content-Length`, `Transfer-Encoding`, `Connection`, `Keep-Alive`, `TE`, `Trailer`, `Upgrade`, `Proxy-Connection`) or `Sec-WebSocket-Key` or `Sec-WebSocket-Accept`, a name that is not a header's or has a `*` in it, or a value with a control character in it;
  - timeouts, retries or session persistence;
  - a backend that cannot be used: one that does not exist, is not a Service, or is in another namespace without a `ReferenceGrant`. One such backend among several is enough. Synapse cannot fail a share of the requests, and the other backends were not asked to take them. The route says which in `ResolvedRefs`.
- **A match the proxy cannot evaluate is left out,** and what it would have matched is served as if the match were not there, by the route's other matches and by other routes. This is a query parameter matched by a regular expression, a query parameter whose name or value would be percent-encoded in a URL, and a regular expression that cannot be used.

**Limits that come from how Synapse routes:**

- **A header's value is matched whole, and as it is.** `Exact` is the value byte for byte, case included. A header sent on several lines matches when one of them fits; one line with commas in it is one value.
- **A query parameter is matched as the client wrote it.** `beta=1` matches that parameter wherever it stands in the query string, and not `beta=10`. It does not match `beta=%31`, which says the same in another spelling; a name or a value that has to be percent-encoded is not served for that reason. A parameter given more than once matches when one of its values does.
- **Regular expressions are ASCII, and bounded.** Synapse's regex engine runs without Unicode: a character class may not hold a character outside ASCII, and a letter outside ASCII has no other case. An expression may be 1024 bytes with its classes written out as ranges. A `RegularExpression` match ranks between `Exact` and `PathPrefix`.
- **A route belongs to a host, not to a listener.** One attached to a single listener of a Gateway is served on every listener of the proxy, the plain-HTTP ones included.
- **A route that names no host needs a listener that names one.** Synapse has no host that stands for all others. On a listener without a hostname such a route is not served, and says so.
- **A host an Ingress of the same proxy routes is taken.** An `HTTPRoute` for it is not accepted (`HostnameConflict`).
- **A host belongs to one namespace, Gateways included.** A listener's `hostname` is claimed for the Gateway's namespace, and so are a route's hosts through a listener that admits the route (`allowedRoutes`), whatever the route's own namespace is. Ownership is per namespace across all its Gateways: routes of several namespaces on one Gateway do not refuse each other, but a route of another namespace cannot reach, through a listener with no hostname or a wildcard, a host that the Gateway's namespace names more specifically through its own Ingresses, listeners or routes. A claim is aged by the ledger like an Ingress's, under the Gateway's namespace. When the ledger is first made, it is seeded from the later of the object's and the Gateway's creation time. When an older claim of another namespace holds the host, the listener says `Accepted: False` (`HostnameConflict`) and is not programmed, and a route says `HostnameConflict` (also for a host named more specifically in the Gateway's namespace), or `PartiallyInvalid` when it keeps other hosts. An older Gateway also wins a host from a newer Ingress of another namespace. A name the Gateway's namespace names, that has no route of its own under a wildcard any route of another namespace brings in, is written with no paths, so that the wildcard does not serve it.
- **`/health` is Synapse's own.** It answers that path itself, on every host, and a backend's `/health` is not reached through the proxy.

**A Gateway that asks for more than is done says so.**

- With `spec.addresses`, `spec.infrastructure.parametersRef` or `spec.tls.backend` the Gateway is not accepted, and none of its listeners is served.
- With client certificates (`spec.tls.frontend`) or with `tls.options` an HTTPS listener is not served. A listener that was to ask for a client certificate and does not would be open to everyone.
- TLS passthrough, and every kind of route but `HTTPRoute`, are not served.
- `BackendTLSPolicy`, `ListenerSet` and default Gateways (`useDefaultGateways`) are not implemented. Such objects get no status from this controller.

**Statuses are taken back.** When a `GatewayClass` names a `SynapseProxy` that does not exist, the class says `InvalidParameters`, its Gateways go back to `Pending` without addresses, and routes lose their entries for those Gateways.

**When the operator starts** it looks for the Gateway API's CRDs. Installed later, they are found after a restart. If they are there and the operator's role does not let it read them, it serves Ingresses only and logs what it is missing: the role is in `config/proxy-controller`.

The Gateway API conformance suite has not been run against it.

---

## Architecture

```mermaid
flowchart TD
    subgraph K8s[Kubernetes API]
        CM[ConfigMaps / Secrets]
        ING["Ingress / HTTPRoute<br/>(+ Gateway API)"]
        TLS[TLS Secrets]
    end

    subgraph OP[synapse-operator · controller-runtime]
        direction TB
        C1[Config-sync controller]
        C2["Ingress / Gateway controller<br/>(--ingress-mode)"]
    end

    CM --> C1
    ING --> C2
    TLS --> C2

    C1 -->|patch synapse.gen0sec.com/config-hash| WL[Synapse workload<br/>Deployment / DaemonSet / StatefulSet]
    WL -->|rolls pods| SYN[Synapse pods]
    C2 -->|render upstreams.yaml + project certs| SHV[(Shared volume)]
    SHV -->|inotify| SYN
    C2 -.SIGHUP.-> SYN
```

---

## SynapseAgent

> **Alpha** (`synapse.gen0sec.com/v1alpha1`): the API can still change. Off unless the operator runs with `--agent-controller`.

A `SynapseAgent` is a Synapse agent (packet capture, firewall and IDS, no proxy) that runs on every node it selects, described by one resource. The operator renders its configuration into a Secret and creates the ServiceAccount and the DaemonSet. Nobody edits a ConfigMap.

```yaml
apiVersion: synapse.gen0sec.com/v1alpha1
kind: SynapseAgent
metadata:
  name: agent
  namespace: synapse
spec:
  image: ghcr.io/gen0sec/synapse:<version>
  platform:
    apiKeySecretRef:          # optional
      name: gen0sec-api-key
      key: api-key
```

Only `spec.image` is required. Without `spec.platform.apiKeySecretRef` the agent runs with no platform API key. The Secret MUST be in the agent's namespace.

```console
$ kubectl get synagent -n synapse
NAME    READY   REASON    NODES   READY-PODS   UPDATED   AGE
agent   True    Applied   3       3            3         2m
```

`synagent` is the short name of `synapseagents`. `-o wide` adds `IMAGE` and `CONFIG` (the hash of the rendered configuration). `READY` is true when the DaemonSet runs the spec as it is written. It does not say that Synapse loaded the configuration, or that it attached to every interface (see Status). When it is not true, `REASON` and the resource's conditions say why.

### Install

```bash
kubectl apply -k config                    # the operator
kubectl apply -k config/crd                # the CRDs
kubectl apply -k config/agent-controller   # the role the agent controller needs
```

Where the `SynapseProxy` controller is installed too, `config/proxy-controller` already carries both CRDs: apply it and `config/agent-controller`, and skip `config/crd`. Then add `--agent-controller` to the operator's arguments in `config/manager.yaml`. The ClusterRole and its binding are both named `synapse-operator-agent-controller`, and bind the ServiceAccount `synapse-operator` in `synapse-os`. When it starts, the operator checks that it can read `SynapseAgent` resources, and exits with an error if it cannot. The error names `config/crd` when the CRD is missing, and `config/agent-controller` when the listing is forbidden. It is refused with `--ingress-mode` and `--config-sync`, with exit 1.

### What to know

- **The pod is privileged and runs as root,** as the Helm chart's agent does, because packet capture, the kernel firewall and the IDS need it. The container is `privileged`, adds `SYS_ADMIN`, `NET_ADMIN`, `BPF`, `SYS_RESOURCE`, `SYS_PTRACE`, `DAC_READ_SEARCH` and `PERFMON` (the last three let SSL attribution read other processes' socket fds through hostPID and attach uprobes), runs with `hostNetwork` unless `spec.hostNetwork` is `false`, and with `hostPID` unless `spec.hostPID` is `false`. Its seccomp and AppArmor profiles are `Unconfined`. Whoever may create or change a `SynapseAgent` chooses the image, the nodes and the pod's scheduling. Create, update and patch rights on `SynapseAgent` MUST therefore go only to principals you trust with a root pod on those nodes.
- **Pod Security `baseline` or `restricted` refuses the pods, not the DaemonSet.** Label the namespace `pod-security.kubernetes.io/enforce: privileged`, and run agents in a namespace of their own.
- **It takes Kubernetes 1.30 or newer,** because the pod sets the `appArmorProfile` field. There is no annotation fallback.
- **Three hostPaths are mounted** (two with `spec.hostNetwork: false`, which drops `/sys/fs/bpf`): `/sys/fs/bpf` (bidirectional, for the BPF pins), `/sys/kernel/debug` (read-write) and `/lib/modules` (read-only). Each is created when it is missing. Only `/lib/modules` is read-only. `/sys/kernel/btf` is not mounted, on purpose: a privileged pod already sees the host's sysfs, and Synapse treats BTF as optional.
- **The node's kernel MUST support eBPF and XDP.** XDP needs IPv6 on the interface to attach. Where it is off, Synapse writes `0` to `/proc/sys/net/ipv6/conf/<iface>/disable_ipv6` and retries. That changes the node's interface setting, and it stays changed. The attach fails only if that write fails or IPv6 is disabled at boot (`ipv6.disable=1`). Synapse then falls back without XDP (AF_PACKET capture) and `READY` still goes `True`. Check the pod's log.
- **There is no Service and there are no probes.** An agent listens on nothing. `READY` follows the DaemonSet, not a health check. The ServiceAccount has no token mounted and no RBAC: the agent never talks to the Kubernetes API.
- **Defaults of the spec:**
  - `spec.tolerations` unset tolerates every taint, so the agent runs on every selected node. An explicit `tolerations: []` tolerates none.
  - `spec.hostNetwork` unset is `true`.
  - `spec.hostPID` unset is `true`.
  - `spec.ids.enabled` unset is `true`. Synapse's own default is `false`.
  - `spec.ids.egress` unset is `false`.
  - `spec.updateStrategy` unset is a rolling update with `maxUnavailable: 1`, one node at a time.
  - `spec.nodeSelector` always gets `kubernetes.io/os: linux`. A selector that says another value is refused.
- **`spec.hostNetwork: false` takes the agent off the node's network.** The pod gets its own network namespace and no bpffs of the node. With `network.iface: auto` the agent picks the pod's own interface. It inspects and protects only the traffic of that pod. Synapse's XDP dispatcher always pins under `/sys/fs/bpf/hillock/xdp`, so without a bpffs XDP never attaches. Capture uses AF_PACKET and the firewall uses nftables or iptables. IDS hot changes, HOME_NET changes from node churn included, take effect only at the next restart. Switching an existing agent leaves the XDP link, tc programs and pinned maps of the earlier pod on the node. To clear them, wait until the switch has rolled that node (its pod runs with `hostNetwork: false`), then drain the node and reboot it. Before that, kubelet restarts the old pod after the reboot and it pins again. The bpffs lives in memory, and XDP and tc attachments do not survive a reboot. `synapse --force-stop`, run once the node has rolled, is an alternative only on a node where no CNI uses tc or XDP. It sweeps the whole node. It detaches every XDP program and removes every clsact qdisc, with all its tc filters, on every interface, the CNI's included. It removes all Synapse and hillock pins. It stops every Synapse process on the node, proxies included (SIGTERM, then SIGKILL after 10 s if one is still alive). Run it in the node's network and PID namespaces with the node's `/sys/fs/bpf`: a node shell, or a privileged pod with `hostNetwork`, `hostPID` and a `/sys/fs/bpf` hostPath. HOME_NET is still computed cluster-wide.
- **`spec.config` takes the Synapse settings that have no field,** in the shape of Synapse's own configuration file. A key the operator owns is refused and reported in the `ConfigValid` condition. It is never silently overridden. An invalid configuration changes nothing that is running. The owned keys are `mode`, `daemon.enabled`, `proxy.enabled`, `proxy` and its alias `pingora`, `arxignis` (use `platform`), `firewall.ids` (use the top-level `ids`), `logging.level`, `logging.redact_query_params` (use `spec.logging.redactQueryParams`), `logging.access_log.sample_rate` and `logging.access_log.always_keep_errors` (use `spec.logging.accessLog`), `proxy.tls_handshake_timeout_ms` (use `spec.tlsHandshakeTimeoutMs`), `logging.eve_log` (use `spec.logging.eve`), `platform.api_key`, `platform.identity.enabled`, `platform.identity.cluster`, `network.ifaces`, `ids.enabled`, `ids.enforce_block`, `ids.address_vars.HOME_NET`, `tags` (use `spec.tags`) and `exclude_tags` (use `spec.excludeTags`). `telemetry.otlp` is refused only when `spec.telemetry.otlp` is also set. Other keys under these sections, such as `ids.address_vars.CUSTOM`, are allowed. `platform.policy_edges.enabled` is refused only when `spec.platform.policyEdges.enabled` is also set. That field needs `spec.platform.identity.enabled: true` when set to true. A raw `platform.policy_edges` block with no `enabled` keeps Synapse's default, which is on; set `spec.platform.policyEdges.enabled: false` to turn it off.
- **`network.ip_version` has no field.** Synapse does not act on it. It MAY be set in `spec.config`.
- **`spec.capture.interfaces` writes `network.ifaces`.** Synapse ignores `network.iface` beside it, so a raw `network.iface` in `spec.config` is refused when interfaces are set.
- **`spec.capture.cni` fills in the east-west observer.** `cilium` writes `capture.observe_interfaces: [cilium_vxlan]`, `capture.observe_egress_interfaces: [auto]` and `capture.observe_mode: tcx`. `cilium` fits Cilium's default VXLAN tunnel mode only. With native routing or Geneve (`cilium_geneve`), set `spec.capture.observeInterfaces`. `bridge` writes `[cni0]`, `[auto]`, `tcx` and `capture.observe_pod_veths: true`. `none`, or empty, writes nothing. `spec.capture.observeInterfaces`, `observeEgressInterfaces`, `observeMode` and `observePodVeths` each replace the preset's value for their key. A raw `capture.observe_*` key in `spec.config` is refused only when the preset or a typed field also writes it. The tcx observer needs Linux 6.6 or newer and a non-empty `observe_interfaces`, even with `observe_pod_veths`. The `af_packet` backend taps only the first `observe_interfaces` entry. It ignores `observe_egress_interfaces` and `observe_pod_veths`. Only `tcx` uses them.
- **HOME_NET.** A typed `spec.ids.homeNet` wins. Its entries MUST be IP addresses or CIDRs; the operator refuses anything else, such as `any`, a comma or a bracket, and names the entry. Without it the operator computes HOME_NET from the nodes' addresses, their PodCIDRs and the LoadBalancer IPs of Services, plus the private-network supernets, and follows the cluster as it changes. With `ids.enabled` false, every such change (a node joins or leaves, a load balancer IP changes) rolls the DaemonSet on every node. A typed `spec.ids.homeNet` stops that.
- **CONTROL_PLANE_NET.** The operator also fills `ids.address_vars.CONTROL_PLANE_NET` in a config ConfigMap labelled `synapse.gen0sec.com/resolve-netvars: "true"`. The list holds the ClusterIP of `default/kubernetes`, the addresses of its EndpointSlices and the InternalIPs of the nodes labelled `node-role.kubernetes.io/control-plane`. With no such Service the variable is left out. Two annotations on that ConfigMap govern both HOME_NET and CONTROL_PLANE_NET:
  - `synapse.gen0sec.com/home-net` and `synapse.gen0sec.com/control-plane-net` pin the variable to the annotation's value verbatim.
  - `synapse.gen0sec.com/netvars-managed` and `synapse.gen0sec.com/control-plane-net-managed` record that the operator wrote the current value (`auto`). While the marker is `auto`, the operator re-derives the variable and overwrites an edit made to it in `config.yaml`. A non-empty value with no `auto` marker is taken as your pin and kept. To pin the current value of CONTROL_PLANE_NET, remove its `-managed` annotation by hand, or use the override annotation.
- **Egress IDS.** `spec.ids.egress: true` turns on the detection on traffic that leaves the node. The IDS MUST be on: the API server refuses `egress` with `spec.ids.enabled: false`. The operator sets `SYNAPSE_EGRESS_IDS=1` on the agent and on its configuration check. A change rolls the DaemonSet. It needs a Synapse image built with the `egress-ids` feature. **The published image is not, so on that image the switch does nothing,** and Synapse 0.8.11 does not report it. When `spec.config` sets `network.interfaces`, Synapse ignores the variable and the `EgressIDSApplied` condition says so; the interfaces' `ids_egress` feature decides there. Set `ids_egress` only with a Synapse image built with the `egress-ids` feature: other images refuse to start with it.
- **A typed `spec.ids.homeNet` replaces the computed list.** HOME_NET also feeds Synapse's never-ban guard. A short list can let `enforceBlock` ban the cluster's own nodes or a load balancer IP. The list SHOULD cover the nodes, the pods and the load balancers.
- **Rule tags.** `spec.tags` and `spec.excludeTags` render Synapse's top-level `tags` and `exclude_tags`. The agent then loads only the platform rules whose tags match; an untagged rule always loads. A selector is 1 to 64 characters of `a-z`, `0-9`, `_` and `-`, and MAY end in `*` to match a prefix (`web-*`). Each list holds up to 64 selectors. An empty list means no filter. A selector that is well formed but matches no tag is accepted, and the agent then loads only the untagged rules: a typo silently drops every tagged rule. Check the rule match counts Synapse reports after a change. An exclude never removes an untagged rule. They need Synapse 0.8.10 or newer; the operator does not check the image version. A change rolls the DaemonSet.
- **With `--namespace`, only that namespace is seen.** An agent elsewhere is not run, and nothing reports it. The agent controller caches Secrets whole and ConfigMaps as metadata only. It reads a rule ConfigMap from the API server at each reconcile. The computed HOME_NET counts only the LoadBalancer Services of that namespace.
- **The agent owns three objects:** the Secret `<name>-config`, the ServiceAccount `<name>` and the DaemonSet `<name>`. Each has an owner reference to the agent, and they go with it.
- **Synapse 0.8.10 needs a newer kernel for the BPF firewall on some hosts.** On an architecture other than x86-64, the BPF firewall refuses to load below Linux 5.17. Nodes of such an architecture MUST run a kernel from 5.17 or later. On x86-64 the supported kernels are 5.10 LTS and later.
- **Synapse 0.8.10 without `HOME_NET` counts the private ranges as home.** The operator always renders `HOME_NET` for a `SynapseAgent`, from `spec.ids.homeNet` or from the cluster, so this default does not apply to it.

### Configuration check

Before a configuration that restarts the pods reaches the agent's Secret and DaemonSet, the operator runs the agent's own image with `synapse --check-config` against it, in a Job. The image MUST be Synapse 0.8.9 or newer.

`spec.configCheck.policy` and `status.configCheck` work as for a [`SynapseProxy`](#configuration-check): `IfPossible` (default), `Required` and `Off`, and the same reasons on `ConfigValid`. A refusal holds the configuration, and the running DaemonSet and its Secret are left as they are. So does a check Job that the API server refuses, under `IfPossible` too, with the reason `CheckConfigNotRun`.

- **It is not a canary.** The Job runs without the host. It does not mount `hostPath` volumes, which includes the baseline and the EVE log, and it has no host network or PID, no privilege and no capabilities. A failure that is specific to a node (a missing device, an interface that does not exist, a kernel without XDP) is not found by it, and still stalls the roll at the first node.
- **The check pod runs as root with no capabilities,** like the agent reads its files: a `*_file` secret that only root can read is then read as it is by the agent. The root filesystem is read-only and privilege escalation is off. In a namespace whose Pod Security level is `restricted`, the pod is refused admission, so the check gets no verdict and does not run. `IfPossible` applies the configuration with the `CheckConfigNotRun` warning while `Required` holds it.
- **What it mounts.** It mounts your `spec.volumes` that are ConfigMaps or Secrets, and the `configMap`, `secret` and `downwardAPI` sources of projected ones, read-only, at the paths of `spec.volumeMounts`. A projected `serviceAccountToken`, `clusterTrustBundle` or `podCertificate` is left out, so the check never holds an identity the agent's pods have.
- **A volume it cannot mirror is not a verdict.** A volume of another kind that a mount uses (an `emptyDir`, a persistent volume, a CSI volume, a `hostPath`), or a projected volume that lost a source, is missing from the check. When Synapse refuses the configuration with such a volume mounted, the refusal may come from it: the result is `NotRun`. `IfPossible` applies the configuration with a `CheckConfigNotRun` warning that names the volumes, and `Required` holds it and tries again. A pass is a pass.
- **Hot IDS changes are not checked,** while the configuration is accepted. The check is keyed by the image, the restart hash, the mirrored volumes and mounts, and `spec.ids.egress`, so a change to HOME_NET or the rules runs no Job and the Secret is written in place. A change to a volume or a mount is a new key, and is checked before the DaemonSet rolls. While a check is refused, hot changes are held with it.
- **A refusal is checked again when the spec changes.** `status.configCheck.generation` is the `metadata.generation` it was reached at. A later generation runs the check once more against the candidate and what the volumes hold now, so that fixing a Secret or ConfigMap the check mounts, together with any spec edit, ends the hold.
- **An image bump is checked against the configuration that is running.**
- **The Job mounts the same configuration as the workload, API key included.** The candidate configuration is a Secret owned by the Job, which its time to live removes. Anyone who may read Secrets in the namespace may read it until then.
- **Without access to Jobs,** the operator starts without watching them and checks nothing: `IfPossible` applies the configuration with the `CheckConfigNotRun` warning, and `Required` holds it. Restart the operator after fixing the role.

The Job and pod rules are in `config/agent-controller/rbac.yaml`.

### Pause

`spec.paused: true` stops the operator writing the agent's config Secret, ServiceAccount and DaemonSet. The default is `false`. The configuration is still rendered and checked. `ConfigValid` reports the result, and `READY` is `False`.

- **A new agent gets no pods.**
- **A running agent keeps running.** Its objects stay as they are, and every change the operator would write waits. That includes a rotated API key, which rolls the pods after unpausing, and hot changes such as rules and HOME_NET. `synapse_operator_agent_ready` is 0.
- **A check that cannot run holds the configuration under `IfPossible` too,** with the reason `CheckConfigNotRun`. The operator tries again, as under `Required`.
- **A check that passed still counts after unpausing.** A new one runs only for a new key (see [Configuration check](#configuration-check-1)). A hot IDS change, or an edit to a ConfigMap or Secret that `spec.volumes` mounts, makes no new key: the pods get it unchecked.
- **Deleting a paused agent works as usual.**

### Custom IDS rules

`spec.ids.rules` lists up to 16 sources of rule files. Each source is a `configMapRef` or a `secretRef` in the agent's namespace, and may name `keys`. Without `keys`, every key that ends in `.rules` is used.

```yaml
spec:
  ids:
    rules:
      - configMapRef: {name: local-rules}
        keys: [web.rules]
      - secretRef: {name: paid-rules}
```

- **The operator copies the files into the config Secret.** Each one is listed in `ids.rule_paths` after the configured `rule_paths`, as `/etc/synapse/config/rules.<n>.<key>.<hash>.rules`. The hash is of the content.
- **`spec.config.ids.rule_paths` still works** for paths the operator does not manage. A `rule_paths` there replaces the default glob, and the copied files follow that list.
- **A source MUST NOT be a SynapseAgent's own config Secret,** or any Secret a SynapseAgent controls. It holds copies of rules. The operator refuses it with `RulesSourceInvalid`.
- **A ConfigMap's `binaryData` keys count** like its `data` keys.
- **An edit is hot.** The rules change the config Secret in place and no pod is replaced. See "Hot reload and rollouts" for the delay and for AF_PACKET.
- **At most 256 files, and 900 KiB together.** The config Secret also holds `config.yaml`, which lists every file, so the two together stay under 1,000,000 bytes. Keep larger sets in the platform's rules.
- **A source the operator cannot read changes nothing that runs.** `ConfigValid` is false with `RulesSourceNotFound` (a missing ConfigMap or Secret), `RulesKeyNotFound` (a named key that is absent), `RulesSourceInvalid` or `RulesTooLarge`.
- **The operator needs `get`, `list` and `watch` on ConfigMaps.** `config/agent-controller/rbac.yaml` grants it.

### Lua snippets

`spec.snippet.flowByAxon` runs Lua snippets in Synapse's flow phase. It names a ConfigMap in the agent's namespace and 1 to 16 keys of it, in run order.

```yaml
spec:
  snippet:
    flowByAxon:
      configMapRef: {name: flow-snippets}
      keys: [enrich.lua, limit.lua]
```

- **The operator copies the files into the config Secret.** It renders `snippet.enabled: true` and `snippet.flow_by_axon.files`. Each file is `/etc/synapse/config/axon.flow.<i>.<stem>.<hash>.lua`. The stem is a sanitised form of the key: anything outside letters, digits, `-` and `_` becomes `_`, and a `.lua` suffix is dropped. The hash is of the content.
- **An edit rolls the pods.** The name changes, so `config.yaml` changes, and so does the restart hash, which snippets are not excluded from. The new pods load the new files at start. A pod the roll has not reached yet also reloads, because Synapse watches `config.yaml` and re-applies `snippet` on a change. That happens once kubelet has synced the Secret, which takes up to about a minute. A reload that fails keeps the previous snippets running.
- **`spec.config.snippet` still passes through** for any key that has no typed field set. While `spec.snippet` is set, `snippet.enabled` and `snippet.flow_by_axon.file`, `files` and `block` are refused there with `ConfigValid` false, and so is each key of the typed settings below that is set. With `spec.snippet` unset, nothing is owned.
- **A file is at most 256 KiB,** and the config Secret holds everything under 1,000,000 bytes.
- **A source the operator cannot read changes nothing that runs.** `ConfigValid` is false with `SnippetSourceNotFound`, `SnippetKeyNotFound` or `SnippetTooLarge`. The DaemonSet stays as it was.
- **Fail open, unless `required`.** A file Synapse cannot compile or vets as unsafe is logged, and the agent runs with no snippets. With `spec.snippet.required: true` the agent fails to start. On a rolling update that stalls the roll on the first node, and the other nodes keep the old pods.
- **Typed settings.** Each is optional, and an unset one renders no key, so Synapse's default applies. A set one is refused in `spec.config`, with `ConfigValid` false.
  - On `spec.snippet`: `required`, `hotReload`, `reloadDebounceMs`, `memoryLimitMB`, `deadlineMs`, `breakerThreshold` and `sharedDicts` (a list of `name` and `entries`; a name is letters, digits, `-` and `_`, without the `axon_` prefix, and unique). They render `snippet.required`, `hot_reload`, `reload_debounce_ms`, `memory_limit_mb`, `deadline_ms`, `breaker_threshold` and `shared_dicts`.
  - On a phase: `instructionLimit`, `deadlineMs`, `allowBlock` and, for the flow phase only, `filters` (a map of name to wirefilter expression). They render `instruction_limit`, `deadline_ms`, `allow_block` and `filters` under `snippet.<phase>_by_axon`.
  - `memoryLimitMB`, `instructionLimit` and `entries` MUST be at least 1. `memoryLimitMB` is at most 4096 and `entries` at most 10,000,000. At most 64 `filters` are allowed, and each expression is 1 to 4096 characters: Synapse rejects an empty one when it loads the snippets, and then runs without them.
  - **`allowBlock` is per phase and off by default.** Off, a snippet's `block` verdict is only logged and counted, never enforced. On `flowByAxon`, a block drops the source IP through the smart firewall, behind its never-ban guards, and it never overrides an explicit smart-firewall allow. On `accessByAxon` (a proxy only), a block answers 403, except on a path where the WAF does not run (the ACME HTTP-01 challenge and the captcha verify endpoint) and where an explicit WAF allow applies.
  - **`hotReload` is for development only.** In the operator the snippet files are a copy mounted from the config Secret, so the watcher has nothing useful to follow. A change reaches the pods through a roll.
- **The ConfigMap is trusted code.** Whoever can edit it runs Lua in the privileged, host-network agent on every selected node. Give it the same RBAC as the SynapseAgent itself, and use a dedicated ConfigMap in a namespace only agent admins can write. Synapse's sandbox bounds a buggy script, not a hostile one.
- **The files pass Synapse's vetting.** A mounted Secret file is owned by root and is not world-writable.
- **Two `axon.ctx` fields can be nil since Synapse 0.8.10.** `axon.ctx.direction` is `client_to_server` for a SYN, a ClientHello or an HTTP request, `server_to_client` for a SYN-ACK or a ServerHello, and nil for any other frame. `axon.ctx.ja4` and `axon.ctx.ja4t` are nil for a connection whose fingerprint is only borrowed from another connection of the same address. Check for nil before you compare the value or use it as a string. A string operation on nil raises, and the snippet then gives no verdict.

### OTLP export

`spec.telemetry.otlp` sets where the agent sends its telemetry, and the headers it sends. A header takes its value from `value` or from a Secret, never both. Use a Secret for a credential:

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: otlp-auth
  namespace: synapse-agents
stringData:
  authorization: Bearer <token>
---
apiVersion: synapse.gen0sec.com/v1alpha1
kind: SynapseAgent
metadata:
  name: node-agent
  namespace: synapse-agents
spec:
  image: ghcr.io/gen0sec/synapse:<version>
  telemetry:
    otlp:
      endpoint: https://collector.example.com
      headers:
        - name: Authorization
          valueFrom:
            secretKeyRef:
              name: otlp-auth
              key: authorization
        - name: x-tenant
          value: blue
```

- The Secret key holds the whole header value, `Bearer ` included. It MUST be in the agent's namespace. Surrounding whitespace is trimmed.
- The operator writes the value into the Secret `<name>-config`. Whoever may read that Secret can read it.
- A missing Secret or key is reported in the `ConfigValid` condition. Nothing that is running changes.
- A change to the Secret rolls the DaemonSet.
- `headers` needs `endpoint`. A name MUST NOT appear twice, whatever its case. There are at most 16 headers.
- While `spec.telemetry.otlp` is set, `spec.config` MUST NOT set `telemetry.otlp`. Other `telemetry` keys stay yours.

### EVE log

`spec.logging.eve` turns on Synapse's EVE log: alert, http and stats events as JSON lines. It is off unless `enabled` is true. `spec.config.logging.eve_log` is refused.

```yaml
spec:
  logging:
    eve:
      enabled: true
      output: stdout            # stdout (the default), stderr or file
      eventTypes: [alert, stats]  # alert, http, stats; empty means all
```

- **`stdout`** is the default. It carries little else by default.
- **`stderr`** carries Synapse's own JSON logs and its block events. Filter on `event_type`.
- **`file`** writes `eve.json` to a node directory, `/var/log/synapse` unless `hostPath` names another. The directory MUST be under `/var/log/`, and the operator creates it. For example, `hostPath: /var/log/synapse-agents`. `hostPath` is a guard against accidents, not a security boundary: the pod is privileged.
- **Nothing rotates the file,** and Synapse keeps it open. A logrotate rule for it MUST use `copytruncate`. Only one agent per node SHOULD write to a directory.
- **Any change to `eve` rolls the DaemonSet.**

### Extra volumes

`spec.volumes` and `spec.volumeMounts` add volumes to the agent pod. The volumes follow the operator's own in the pod. The mounts go into the Synapse container, in spec order. Each list takes at most 16 entries. Volumes are keyed by `name` and mounts by `mountPath`, so one volume MAY be mounted at several paths, and two mounts on one path are refused when you create the resource.

```yaml
spec:
  volumes:
    - name: rules
      configMap:
        name: my-rules
  volumeMounts:
    - name: rules
      mountPath: /etc/synapse/rules
      readOnly: true
```

This mounts the ConfigMap `my-rules` at `/etc/synapse/rules`. The default `ids.rule_paths` is `/etc/synapse/rules/*.rules`, so Synapse loads every `*.rules` file in it. A `rule_paths` in `spec.config` replaces that default, so it MUST list the mount path too, or the mounted rules are not loaded.

The operator refuses the spec with `ConfigValid=False`, reason `InvalidVolumes`, when:

- a volume name is not a DNS label, or a volume sets no source or more than one;
- a volume is named `config`, `data`, `bpffs`, `debugfs`, `modules` or `eve-log`, which the operator uses;
- a mount names a volume that `spec.volumes` does not hold;
- a mount path is not absolute, or equals, contains or lies inside `/etc/synapse/config`, `/var/lib/synapse`, `/sys/fs/bpf`, `/sys/kernel/debug`, `/lib/modules` or `/var/log/synapse-eve`;
- a mount sets `subPath` or `subPathExpr`. Kubelet does not refresh such a mount, so a changed ConfigMap or Secret would never reach the pod.

The message names the entry. What runs is left as it is.

Adding, removing or changing a volume or a mount changes the pod template, so it rolls the DaemonSet. The operator does not check the volume sources. A missing ConfigMap or Secret keeps the pod from starting, and `READY` stays `False`.

An edit to a mounted rule file does not reload by itself: Synapse rebuilds its rules only on a reload signal or when `config.yaml` changes. It takes effect at the next restart, or whenever Synapse rebuilds its rules first, which happens only under XDP with the IDS on. Synapse rebuilds them on a change to `spec.ids.rules`, HOME_NET or another rule or variable setting, on an update of the platform-managed rules, and on SIGHUP. An `enforceBlock` change alone does not rebuild them. At a rebuild, every pod loads the mounted files as soon as its kubelet has synced the volume. So an edit staged in a mounted ConfigMap MAY go live on some nodes before you restart. To roll it out, run `kubectl -n <ns> rollout restart daemonset/<name>` right after the edit. Use `spec.ids.rules` when you want the edit to reload at once.

### Hot reload and rollouts

Six IDS settings are hot: `rule_paths`, `address_vars` (HOME_NET included), `port_vars`, `flow_timeout_secs`, `max_flows` and `enforce_block`, under `ids` and `firewall.ids`. A change confined to them updates the config Secret in place. The pods are not replaced. Synapse reloads the file once kubelet has synced the mounted Secret, which takes up to about a minute.

Every other change rolls the DaemonSet, one node at a time by default. The pod template carries a hash of the configuration without the six settings (`synapse.gen0sec.com/restart-config-hash`), so only a change to the rest replaces pods. A new image, a new resource limit and the like roll it in the usual way.

When `ids.enabled` is false, every change rolls, since no IDS worker would reload the file.

The hot swap runs only in the XDP IDS worker. Under AF_PACKET, a hot change never reaches a running pod. It takes effect at the next restart, including a HOME_NET change, which also feeds the never-ban guard. Restart it yourself: `kubectl -n <ns> rollout restart daemonset/<name>`.

### East-west visibility

East-west visibility shows which workload talks to which inside the cluster. Two halves make it work. The operator's producers build the cluster's identity and declared-edge data and upload it. The agent downloads that data and observes pod traffic.

**The producers.** `--identity-producer` uploads a workload-identity MMDB (pod IP to workload, namespace and app). `--edge-producer` compiles the cluster's NetworkPolicy into a declared-edge allow-list and uploads it. Both are off by default and compose with the other modes. The default install runs them in their own Deployment, `synapse-operator-producers` (`config/manager-producers.yaml`).

- **Both read the API key from `SYNAPSE_API_KEY`.** The key MUST hold the `identity:write` scope. The agent's key, `spec.platform.apiKeySecretRef`, MUST hold `identity:read`.
- **A producer without a key starts, logs once and stays idle.** It reads the key at start, so creating the Secret later changes nothing until the producers restart: `kubectl -n synapse-os rollout restart deployment/synapse-operator-producers`.
- **`--download-api-url`** is the base URL they upload to. It defaults to `https://api.gen0sec.com/v1`, the same URL the agent downloads from. If you change it, the agent MUST download from the same place: set `platform.identity.url` and `platform.policy_edges.url` in `spec.config`.

**RBAC.** `config/rbac-producers.yaml` grants what the producers read. A producer needs `list` and `watch` on:

| Producer | Resources |
|---|---|
| `--identity-producer` | `pods`, `services`, `ingresses`, `serviceaccounts`, `roles`, `rolebindings`, `clusterroles`, `clusterrolebindings` |
| `--edge-producer` | `pods`, `namespaces`, `networkpolicies` |

- The grants MUST be cluster-wide. With `--namespace`, the namespaced resources MAY be granted in that namespace only.
- From operator 0.3.0 the identity producer reads `serviceaccounts`, `roles`, `rolebindings`, `clusterroles` and `clusterrolebindings`. A Helm install MUST use the helm-charts `synapse-operator` chart 3.0.0 or later (or `synapse-stack` 0.15.0 or later). Enable `identityProducer` / `edgeProducer` in its values.
- With an API key set, a missing grant stops the operator at startup. The error `producers cannot run` names the ServiceAccount and every missing `verb group/resource`. Grant them, and the pod starts on its next restart.

**The declared-edge format.** `--edge-producer` writes one line per declared edge and per governed workload:

```
E <srcns>/<srcwl> > <dstns>/<dstwl> : <port>
G <dstns>/<dstwl>
S <srcns>/<srcwl>
P udp
```

- A bare port (`53`) or `*` is TCP. A UDP port is `53/udp`, and any UDP port is `*/udp`. The producer never writes `/tcp`.
- A rule with no `ports` allows both protocols and writes `*` and `*/udp`. A port entry with a protocol and no port writes `*` or `*/udp`.
- A named port resolves by its name and the container port's protocol. One that resolves to nothing widens to any port of its protocol.
- A port with `endPort` is a range. It has no token, so it widens to `*` for TCP or `*/udp` for UDP. An SCTP range is skipped.
- SCTP ports are skipped. A rule whose every port is skipped writes no `E` line, and its workloads stay governed.
- `P udp` is always present. It says the list covers UDP.
- Release note: a TCP flow to a port that a policy opens only for UDP or SCTP is no longer declared. Earlier versions wrote such a port as TCP.
- The agent MUST run Synapse 0.9.0 or later to read `/udp` ports and `P udp`. An older agent rejects those lines and counts them. It then gives UDP no verdict, and a TCP flow to a port that a policy opens only for UDP reads as undeclared.

**The cluster id.** Several clusters in one workspace overwrite each other's data unless each has its own id. `--cluster-id` (or the `SYNAPSE_CLUSTER_ID` variable, which a given flag beats, an empty flag included) scopes the uploads of the producers. Empty is the shared path. An id with a control character is refused at start.

- The agent MUST read the same id. `spec.platform.identity.cluster` sets it. Left empty on an agent with `spec.platform.identity.enabled: true`, it takes the operator's id.
- The id is part of the upload path. With different ids, the agent downloads another path than the producers fill. The `ClusterIDMatches` condition reports it.

**What the agent downloads.** With `spec.platform.identity.enabled: true`, the operator fills in the feed's settings unless `spec.config` has them:

| Key | Default |
|---|---|
| `platform.identity.url` | `https://api.gen0sec.com/v1` |
| `platform.identity.path` | `/var/lib/synapse/identity.mmdb` |
| `platform.policy_edges.url` | `https://api.gen0sec.com/v1` |
| `platform.policy_edges.path` | `/var/lib/synapse/policy-edges.txt` |

The two `policy_edges` defaults apply only when `spec.platform.policyEdges.enabled` is also `true`. A raw value in `spec.config` is kept. A raw `""` leaves the key out: with no `url` nothing is downloaded, and with no `path` the feed does not load. Synapse starts a feed only with a platform API key.

**The observer.** `spec.capture.cni` fills in the observer for a CNI, and the typed `observe*` fields replace single values:

| `cni` | `observe_interfaces` | `observe_egress_interfaces` | `observe_mode` | `observe_pod_veths` |
|---|---|---|---|---|
| `cilium` | `[cilium_vxlan]` | `[auto]` | `tcx` | not written |
| `bridge` | `[cni0]` | `[auto]` | `tcx` | `true` |
| `none` or empty | not written | not written | not written | not written |

- `cilium` fits Cilium's default VXLAN tunnel mode only. With native routing or Geneve, leave `cni` unset and set `spec.capture.observeInterfaces` (for example `cilium_geneve`). `bridge` fits flannel, kindnet and other veth-bridge CNIs.
- `spec.capture.observeInterfaces`, `observeEgressInterfaces`, `observeMode` and `observePodVeths` each replace the preset's value for their key. A raw `capture.observe_*` key in `spec.config` is refused when the preset or a typed field also writes it.
- The `tcx` observer needs Linux 6.6 or newer, and a non-empty `observe_interfaces`. `observePodVeths` does not replace it.
- With `observeMode: af_packet`, the agent taps only the first `observeInterfaces` entry. It ignores `observeEgressInterfaces` and `observePodVeths`.
- The observer sees only the node's interfaces. With `spec.hostNetwork: false` it observes nothing.

**Passthrough only.** These have no typed field. Set them in `spec.config`, in Synapse's own shape:

- `platform.identity.url`, `.path`, `.headers` and `.refresh_secs`.
- `platform.policy_edges.url`, `.path` and the other keys beside `enabled`.
- `platform.service_graph`, Synapse's upload of the observed edges. Synapse leaves it off.
- Every `capture` key except the four `observe_*` keys above.

Keys with a typed field are refused in `spec.config`: `platform.identity.enabled`, `platform.identity.cluster`, `platform.policy_edges.enabled` (when `spec.platform.policyEdges.enabled` is set) and the `observe_*` keys the preset or a typed field writes.

**Detections.** Synapse 0.8.10 runs a built-in lateral-movement rule pack by default. Its twelve rules only log. From 0.8.11 the pack has 15 rules (see the Synapse 0.8.11 bullet above). Nine of them stay silent without `east_west.baseline`. To turn the pack off, set `spec.eastWest.detections.enabled: false`. With the field set, `east_west.detections.enabled` in `spec.config` is refused; with it unset, the key passes through as before. Synapse applies a change without a restart, so it does not roll the pods. The other `east_west.detections` keys stay in `spec.config`.

**Checking it.** Two advisory conditions say whether the setup is sound. Neither touches `Ready`, and neither looks at what Synapse does at run time. Both are absent unless `spec.platform.identity.enabled` is `true`. See Status for the reasons.

### Edge baseline

`spec.eastWest.baseline` keeps the edge baseline that Synapse learns in a file on the node, so it survives a pod roll. It is off unless `enabled` is true. With the field set, `east_west.baseline.enabled`, `.path`, `.learning_secs` and `.new_edge_ttl_secs` in `spec.config` are refused, and so is `east_west.baseline.udp.enabled` while `udp` is set. With it unset, those keys pass through as before.

```yaml
spec:
  eastWest:
    baseline:
      enabled: true
      learningSeconds: 86400     # at least 3600; unset leaves Synapse's default
      newEdgeTTLSeconds: 3600    # 60 to 604800; unset leaves Synapse's default
      udp:
        enabled: true            # optional: also learn UDP edges; Synapse 0.8.11 or newer
      hostPath: /var/lib/synapse-agents/edge   # optional, under /var/lib/
      removeOnDelete: true       # optional: remove the file when the agent is deleted
      cleanupTimeoutSeconds: 300 # 10 to 3600: how long a delete waits for the nodes
```

- **Every node learns for itself.** The file is per node. A node younger than `learningSeconds` reports nothing. A new node, or one whose file was removed, starts the window again.
- **`udp.enabled` learns UDP edges. It takes Synapse 0.8.11 or newer.** The field renders `east_west.baseline.udp.enabled` only when `udp` is set, and only with the baseline enabled. Synapse keeps the UDP edges in a second file, `edge-baseline.bin.udp`, beside the baseline file in the same directory. With `udp` unset, nothing is rendered and Synapse's default stands. Synapse applies the key at start only, so a change rolls the DaemonSet. On an AF_PACKET capture with the default `capture.filter`, Synapse then keeps every UDP datagram in the filter. It needs no capability beyond those the agent already has.
- **The file lives on the node.** The operator mounts a node directory read-write at `/var/lib/synapse-baseline` and sets the file to `edge-baseline.bin` in it. The directory is `/var/lib/synapse-operator/agents/<namespace>/<name>` unless `hostPath` names another under `/var/lib/`. The operator creates it.
- **Deleting the agent leaves the file, unless it asks otherwise.** To remove it by hand, run this on each node: `rm -rf /var/lib/synapse-operator/agents/<namespace>/<name>`. With a `hostPath`, remove only the file: `rm -f <hostPath>/edge-baseline.bin <hostPath>/edge-baseline.bin.udp`. A `hostPath` SHOULD be a directory that only this agent uses: two agents on one node that share it write the same file.
- **`removeOnDelete: true` removes the file when the agent is deleted.** It is off by default, and then the agent has no finalizer and a delete is never held. With it on, the agent holds the finalizer `synapse.gen0sec.com/baseline-cleanup`. When the agent is deleted, the operator takes these steps in order. It records the nodes that run one of the agent's pods in the annotation `synapse.gen0sec.com/cleanup-nodes`. It deletes the agent's DaemonSet, because a running Synapse writes the file again every 300 seconds and when it stops. It does so only when the agent controls the DaemonSet, and by UID: a DaemonSet of the same name that the agent does not control is left alone, and its pods count as pods that stand. Deleting the agent with `--cascade=orphan` still deletes its DaemonSet, as long as the operator controls it. A node gets its Job once no agent pod is left on it. A pod that does not stop holds back its own node only. Then it runs one Job on each such node. A Job of an older agent of the same name is replaced, not trusted. Each Job runs `rm -rf -- <namespace>/<name>` on the default directory. With a `hostPath` it runs `rm -f -- edge-baseline.bin edge-baseline.bin.udp` and nothing else: the directory is not the operator's to remove. The command is built by the operator from the validated spec, and no field of the spec adds to it. The Jobs are not owned by the agent, so a foreground delete does not remove them first. The operator deletes them when the delete ends, including a Job still pending when it gives up, and `ttlSecondsAfterFinished` removes any it left. Turning `removeOnDelete` off on a live agent removes the finalizer.
- **Only the nodes that run an agent pod at delete time are cleaned.** A node the agent ran on earlier, and a directory under an earlier `hostPath`, keep their file. Remove those by hand.
- **The finalizer needs the operator to release it.** While `--agent-controller` is off, after the operator is uninstalled, or after a downgrade to a version without this feature, nothing removes the finalizer, and a delete of the agent stays pending. Set `removeOnDelete: false` on the agent before any of these, and the operator removes the finalizer. Once it is stuck, remove it by hand. Check the list with `kubectl get synapseagent <name> -n <namespace> -o jsonpath='{.metadata.finalizers}'`. When `synapse.gen0sec.com/baseline-cleanup` is the only entry, run `kubectl patch synapseagent <name> -n <namespace> --type=json -p '[{"op":"remove","path":"/metadata/finalizers/0"}]'`. Otherwise use the index of that entry in place of `0`. The file then stays on the nodes.
- **The cleanup pod is hardened.** It runs as root, so that it can remove a file that Synapse wrote as root. It drops every capability, has a read-only root filesystem, no privilege escalation and no ServiceAccount token, and mounts only the baseline directory. It is pinned to its node and tolerates what the agent tolerates.
- **`cleanupTimeoutSeconds` bounds the wait.** It takes 10 to 3600, and the default is 300. The time counts from the delete and covers the wait for the agent's pods too. After that time a node that has not answered, or whose agent pod has not stopped, is skipped, for example because it is down. The finalizer is removed anyway, and so it is when the API server refuses the Job for good, for example because the namespace is being deleted. A Warning event `BaselineCleanupSkipped` names the skipped nodes and the nodes where the removal failed. When every node has removed the file, a Normal event `BaselineRemoved` says so.
- **`--baseline-cleanup-image` sets the image of the cleanup pods.** The default is `busybox:1.37` pinned by digest. A tenant cannot choose it. The pods use the `imagePullSecrets` of the agent, so those MUST reach the registry of that image. When they do not, or the nodes cannot reach Docker Hub, point the flag at a mirror.
- **Without Jobs, nothing waits.** An operator that may not use Jobs (see [the check](#configuration-check-1)) cannot run the cleanup. It does not give the agent the finalizer, so a delete is never held, and it raises a Warning event `BaselineCleanupUnavailable`. The file stays on the nodes. The role that allows Jobs is in `config/agent-controller/rbac.yaml`.
- **An agent of the same name resumes.** A re-created agent with the same namespace and name finds the file and carries on. Use a new name for a fresh baseline.
- **A Synapse older than 0.8.10 has no edge baseline.** After a rollback it ignores the block and reports no new edges. The file stays on the node, and 0.8.10 resumes from it.
- **`hostPath` is a guard against accidents, not a security boundary:** the pod is privileged. The path MUST be under `/var/lib/`, with no `.` or `..` segment, and it is allowed only with `enabled: true`.
- **Any change to the baseline rolls the DaemonSet.** The name `edge-baseline` and the path `/var/lib/synapse-baseline` are reserved in `spec.volumes` and `spec.volumeMounts` while the baseline is on.

### Status

| Condition | Meaning |
|---|---|
| `ConfigValid` | `True` (`Rendered`) when the spec renders to a Synapse configuration. `False` carries `InvalidConfig` (a refused key, an entry that is not an address, bad text), `InvalidVolumes` (a volume or mount the operator refuses), `SecretNotFound` or `SecretKeyNotFound` (the API-key reference), `RulesSourceNotFound`, `RulesKeyNotFound`, `RulesSourceInvalid` or `RulesTooLarge` (`spec.ids.rules`), `CheckConfigFailed`, `CheckPending`, `CheckConfigNotRun` or `CheckImageNotPulled` (the configuration check) |
| `Ready` | The DaemonSet runs the spec as it is written |
| `ClusterIDMatches` | Advisory. Present only with `spec.platform.identity.enabled: true`, and only when a cluster id is in play. `True` with `Matches` (`spec.platform.identity.cluster` equals the operator's id) or `FromOperator` (the agent takes the operator's id). `False` with `Mismatch`: the two differ, or the agent sets an id and the operator has none, so the producers upload to another path than the agent reads. Never touches `Ready` |
| `EastWestObserved` | Advisory. Present only with `spec.platform.identity.enabled: true`. `True` with `Observing`: the rendered configuration names a non-blank `capture.observe_interfaces` entry. `False` with `NothingObserved`: `spec.hostNetwork` is `false`, `capture.enabled` is `false`, or `observe_interfaces` is empty. The message says what to change. It reads the rendered configuration, not the node. Never touches `Ready` |
| `EgressIDSApplied` | Advisory. Present only when `spec.ids.egress` is `true` and the rendered configuration sets `network.interfaces`. `False` with `NetworkInterfacesSet`: Synapse ignores `spec.ids.egress`. It is never `True`, because the operator cannot tell whether the image has egress IDS. Never touches `Ready` |

Reasons of `Ready`:

| Reason | Meaning |
|---|---|
| `Applied` | The DaemonSet runs the current template and every pod is available. The Secret is applied, but kubelet may not have synced the file yet, and Synapse may not have reloaded it. A hot change is not confirmed by this |
| `RollingOut` | The DaemonSet is not yet observed, or not every pod runs the current template or is available |
| `NoMatchingNodes` | No node matches the node selector and tolerations |
| `Paused` | `spec.paused` is `true` and nothing else holds the configuration. Nothing is written |
| `ConfigInvalid` | `ConfigValid` is false. What runs is left as it is |
| `NameCollision` | An object of the same name that the agent does not own is in the way. Nothing is written until it is gone |

`synapse_operator_agent_ready{namespace,name}` is 1 while `Ready` is true and 0 otherwise. The series is deleted with the agent.

### Migrating from the Helm agent

The `agent.enabled` toggle exists only in the `synapse-stack` chart (an alias of the `synapse` subchart, off by default). For a standalone `synapse` release that runs as the agent, uninstall that release instead.

**Check first,** while the Helm agent still runs:

1. Create the `SynapseAgent` with `spec.paused: true`. Its name MUST differ from the Helm agent's objects in the same namespace, which the `synapse-stack` chart names `synapse-agent`. With the same name, `READY` has the reason `NameCollision` and no check runs.
2. Wait for the check to pass: `kubectl -n <ns> wait synagent/<name> --for=jsonpath='{.status.configCheck.result}'=Passed --timeout=5m`. If it times out, `kubectl -n <ns> describe synagent/<name>` says why.
3. Follow one of the paths below. Where it says to create the `SynapseAgent`, unpause it instead: `kubectl -n <ns> patch synagent <name> --type=merge -p '{"spec":{"paused":false}}'`.

Two warnings:

- The CRD and the operator MUST both be 0.4.3 or newer first. An older one drops or ignores `spec.paused`, and the pods start.
- Do not wait for `ConfigValid` instead. It is also `True` when no check ran: under `NameCollision`, and with `spec.configCheck.policy: Off`. With `Off`, the wait above never ends in a pass.

Both paths leave a window. Pick one.

**Overlap first** keeps the node protected, and costs a window of two agents. What happens depends on the Helm agent:

- Without the `/sys/fs/bpf` mount (the chart's default), the second attach is either refused, so the new agent skips the interface, or it replaces the Helm agent's program, depending on the attach mode.
- With the mount, the new agent opens the pinned link and swaps its program in. Nothing is refused, and the two agents share the pins and run two firewalls.

1. Create the `SynapseAgent` and wait for `READY` to be `True`.
2. Remove the Helm agent (`agent.enabled=false`).
3. Restart the new agent: `kubectl -n <ns> rollout restart daemonset/<name>`. The attach happens when the pod starts, so an interface it skipped stays skipped until then.
4. Read the pod's log. Look for these lines:
   - `XDP: skipped N interface(s) that already have a foreign XDP program`: an interface was skipped.
   - `Failed to attach XDP to '<iface>': ...`: the attach failed, for example when the Helm agent holds a pinned link.
   - `thalamus IDS capture auto-resolved to AF_PACKET recvfrom (XDP unavailable)`: the IDS fell back.
   - `XDP/BPF: no interface attached`: no interface got XDP.

   Synapse then falls back to AF_PACKET for the IDS and to nftables or iptables for the firewall, and `READY` is still `True`.

**Gap first** has no overlap and no skipped interface, and costs a node that is unprotected between the two steps. Remove the Helm agent, then create the `SynapseAgent`. It is the simpler path where a short gap is acceptable.

The operator's objects carry no `app.kubernetes.io/name` label, so the chart's selectors, and the config-hash controller's `--label-selector`, never match them.

A `SynapseAgent` and a `SynapseProxy` MUST NOT share a name in one namespace. They would collide on the ServiceAccount, and the operator refuses with `NameCollision`.

---

## Configuration flags

**Common**

| Flag | Default | Purpose |
|---|---|---|
| `--metrics-bind-address` | `:8080` | Metrics endpoint address |
| `--health-probe-bind-address` | `:8081` | Health probe address |
| `--leader-elect` | `false` | Leader election for the controller manager |
| `--namespace` | _(all)_ | Restrict the watch to one namespace |

Before this default, it was `app.kubernetes.io/name=synapse`. An install that does not pass `--label-selector` now also selects workloads named `synapse-proxy` and `synapse-agent`. The first reconcile after the upgrade stamps a hash on each of them, which rolls each once. When a proxy and an agent share a namespace, they also share that namespace's hash, so a change to the agent's config rolls the proxy: set `--per-workload-config-hash` to avoid it.

**Config-sync mode**

| Flag | Default | Purpose |
|---|---|---|
| `--label-selector` | `app.kubernetes.io/name in (synapse,synapse-proxy,synapse-agent)` | Selects config sources and workloads. Objects controlled by one of the operator's own resources (`synapse.gen0sec.com`) are left alone even when they match: the controller for that resource rolls them |
| `--config-hash-annotation` | `synapse.gen0sec.com/config-hash` | Annotation key for the hash |
| `--ignore-configmap-keys` | `upstreams.yaml` | Comma-separated ConfigMap keys excluded from the hash; the `ca-<hex>.pem` files beside `upstreams.yaml` are ignored with it |
| `--ignore-secret-keys` | _(none)_ | Comma-separated Secret keys excluded from the hash |

**SynapseProxy**

| Flag | Default | Purpose |
|---|---|---|
| `--proxy-controller` | `false` | Run [`SynapseProxy`](#synapseproxy) resources. Needs the CRD and the role in [`config/proxy-controller`](config/proxy-controller/). Composable with the default config-sync controller and the resolvers; refused with `--ingress-mode` and `--config-sync` |
| `--cluster-domain` | `cluster.local` | Cluster DNS domain, for a backend that has no cluster IP |

**SynapseAgent**

| Flag | Default | Purpose |
|---|---|---|
| `--agent-controller` | `false` | Run [`SynapseAgent`](#synapseagent) resources. Needs the CRD in [`config/crd`](config/crd/) and the role in [`config/agent-controller`](config/agent-controller/). Composable with the default config-sync controller, `--proxy-controller` and the resolvers; refused with `--ingress-mode` and `--config-sync` |
| `--baseline-cleanup-image` | `busybox:1.37@sha256:a7dbc319b1438115a207e11930dc4bb3e643dcb3ec0bdd694bb36cd8fad289ec` | Image of the pods that remove the baseline file of a deleted [`SynapseAgent`](#edge-baseline) with `removeOnDelete: true`. The agent's `imagePullSecrets` pull it; use a mirror when they cannot reach its registry. Only used with `--agent-controller` |

**Ingress / Gateway API mode** (`--ingress-mode`)

| Flag | Default | Purpose |
|---|---|---|
| `--render-once` | `false` | One-shot: render `upstreams.yaml` and exit (initContainer prime) |
| `--ingress-class` | `synapse` | `spec.ingressClassName` this controller serves |
| `--upstreams-out` | `/shared/upstreams.yaml` | Path of the rendered upstreams file (sidecar layout) |
| `--upstreams-out-configmap` | _(none)_ | Central layout: write the rendered `upstreams.yaml` to this ConfigMap (`namespace/name`) instead of a file. Only the `upstreams.yaml` key is updated; other keys are preserved. Synapse reloads from its ConfigMap mount. |
| `--upstreams-ca-dir` | _(the SynapseProxy mount, `/etc/synapse/upstreams`)_ | Used only with `--upstreams-out-configmap`. Absolute directory the proxies read the `ca-<hex>.pem` files from; the routes name each CA file there. Set it to the config-sync sidecar's `--out-dir` (`/shared`) when the proxies read the ConfigMap through config-sync. A relative value stops the operator at startup. |
| `--resolve-backend-cluster-ips` | `false` | Emit `<clusterIP>:port` instead of `<svc>.<ns>.svc.<cluster-domain>:port`, so Synapse skips backend DNS (falls back to the FQDN for headless / ExternalName / unallocated Services) |
| `--cluster-domain` | `cluster.local` | Cluster DNS domain for backend FQDNs |
| `--certs-out` | _(disabled)_ | Directory to project referenced TLS Secrets into |
| `--gateway-api` | `false` | Also reconcile Gateway API (requires the CRDs) |
| `--gateway-hsts-delegation` | `false` | With `--gateway-api`: an HTTPRoute may set the HSTS of a host owned by its Gateway's namespace, from any namespace whose HTTPRoute names the Gateway (`allowedRoutes` is not read on this path). See the HSTS rule for the cross-tenant risk |
| `--publish-status-address` | _(none)_ | IPs/hostnames to publish on matched Ingresses' status |
| `--reload-process-name` | `synapse` | argv0 of the co-located proxy to `SIGHUP` |
| `--status-leader-election` | `false` | Only the Lease holder writes shared status (>1 replica) |
| `--status-leader-election-id` | `synapse-ingress-status` | Lease name for the shared-status election |
| `--leader-election-namespace` | `$POD_NAMESPACE` | Namespace for the shared-status Lease |

**Config-sync mode** (`--config-sync`) — the thin reload sidecar

| Flag | Default | Purpose |
|---|---|---|
| `--watch-configmap` | _(required)_ | ConfigMap to project, as `namespace/name`. Repeatable. |
| `--out-dir` | `/shared` | Directory to project ConfigMap keys into (the volume shared with synapse) |
| `--sync-keys` | _(all)_ | Comma-separated data keys to project |
| `--sync-once` | `false` | One-shot: project once, guarantee `--ensure-files`, exit (initContainer) |
| `--ensure-files` | `upstreams.yaml` | Filenames that must exist in `--out-dir` before synapse starts. A missing one is created as an empty v2 document (Synapse 0.7.0 or newer) |
| `--reload-process-name` | `synapse` | argv0 of the co-located proxy to `SIGHUP` |
| `--reload-debounce` | `500ms` | Coalesce SIGHUP bursts |

### Why this mode exists

A ConfigMap *mount* is not a real-time delivery mechanism. kubelet re-projects a mounted ConfigMap on its own sync loop, so the delay scales with the kubelet's `syncFrequency`, which defaults to **1m**. In central mode nothing signals the proxy either: `SignalReload` is disabled whenever `--upstreams-out-configmap` is set, and `upstreams.yaml` sits in `--ignore-configmap-keys` so the config-hash controller deliberately does not roll the pods. Delivery depends entirely on kubelet propagation.

Config-sync reads the ConfigMap **through the API** instead, collapsing that to a single watch event:

```
ConfigMap write -> watch event -> write <out-dir>/<key> -> SIGHUP
```

which lands well inside a second. Synapse is untouched — it still just reads a file and reloads.

Measured on a single-node k3s cluster: Ingress created → proxy actually serving the route, at both the default `syncFrequency` and a tuned-down one.

**`syncFrequency: 1m` (kubelet default), n=5**

| | min | median | max |
|---|---|---|---|
| ConfigMap mount | 55.151s | **69.600s** | 75.497s |
| config-sync sidecar | 0.159s | **0.190s** | 0.254s |

**`syncFrequency: 10s` (tuned), n=10**

| | min | median | max |
|---|---|---|---|
| ConfigMap mount | 2.555s | **6.572s** | 8.573s |
| config-sync sidecar | 0.157s | **0.189s** | 0.270s |

The mounted path tracks `syncFrequency` — a 6x shorter sync loop bought a 10.6x lower median — while the sidecar is **flat at ~0.19s** across both. That is the point: the sidecar does not shorten the kubelet leg, it removes it. It reads the ConfigMap through the API and writes to an `emptyDir`, which kubelet never re-projects.

The median worst case exceeds `syncFrequency` itself (75.5s against a 60s loop) because the total is the remaining sync interval plus jitter, the remount, and synapse's own 500ms settle debounce.

Isolating the kubelet leg alone — ConfigMap write until the file changes inside the pod — the sidecar lands in **7–9ms**.

### Deployment requirements

- **`shareProcessNamespace: true`** on the pod, so the sidecar can see the synapse PID.
- **`runAsUser: 0`** on the sidecar container. The operator image is distroless nonroot (`USER 65532`) while synapse runs as root, so `syscall.Kill` returns `EPERM` without it.
- **`appArmorProfile: {type: Unconfined}`** on the sidecar, on any AppArmor-enforcing host (most Ubuntu/Debian installs). uid parity is *not* sufficient: the sidecar runs under containerd's default AppArmor profile, which only permits signalling peers in the same profile, while a privileged synapse is unconfined. The kernel then denies the signal regardless of uid or `CAP_KILL`:
  ```
  apparmor="DENIED" operation="signal" profile="cri-containerd.apparmor.d" signal=hup peer="unconfined"
  ```
  Failure here is degraded rather than fatal — synapse still picks the file up via its own inotify watch, just after the 500ms settle debounce instead of immediately.
- **A `--sync-once` initContainer.** Not optional: synapse-proxy does a blocking initial read of its upstreams file and, if that read fails, aborts its whole background service *without ever establishing a file watch* — so a pod that starts before the file exists stays deaf to every later update rather than recovering.
- **Metrics/health binds disabled** (the mode forces `0` unless overridden). synapse binds `:8080` for health in the same pod netns, which collides with the operator's metrics default.
- **RBAC**: `configmaps: get,list,watch` in the namespace. It cannot be narrowed to a single ConfigMap — `resourceNames` is ignored for `list`/`watch`, which a watch-based informer requires.

A missing source ConfigMap is **not** an error and never prunes files: leaving the last-good `upstreams.yaml` in place degrades to stale routing, whereas truncating it takes every route down at once.

### Migrating an existing deployment

Nothing changes on the operator side unless a route names a CA. Central mode
keeps rendering into the same ConfigMap, so the sidecar is purely additive on
the proxy pod — you can migrate one workload at a time, and the old mounted
path stays valid throughout, which is what makes rollback trivial.

A route with `upstream-tls-ca` breaks that. `--upstreams-ca-dir` applies to the
whole operator and to every proxy that reads its ConfigMap: once it is
`/shared`, a proxy still on the mounted path finds no CA file and refuses the
routes file. With such routes, move every proxy that reads the ConfigMap to
config-sync before you set the flag, and unset it before you roll one back. Or
run a second operator and ConfigMap for the proxies on config-sync.

The two capabilities are independent switches. `--config-sync` changes how
config is *delivered*; `--resolve-backend-endpoints` changes how backends are
*addressed*. Adopt either alone.

**Phase 0 — upgrade synapse first.** Take a build with the atomic reload
publication fix before anything else. It is a no-op at today's reload rate
and needs no config change, but the later phases raise the reload rate, and
the older clear-then-repopulate applier has a window where a concurrent
lookup misses and the request 502s. Order matters here.

**Phase 1 — delivery (`--config-sync`).** A pod-spec change, so it takes a
rollout. Start from `examples/config-sync-values.yaml` in the synapse-stack
chart; the moving parts are:

| | |
|---|---|
| `proxy.shareProcessNamespace` | `true`, so the sidecar can see the synapse PID |
| `proxy.volumes` / `volumeMounts` | a `shared` `emptyDir` mounted at `/shared` in both containers |
| `proxy.initContainers` | operator with `--config-sync --sync-once --ensure-files=upstreams.yaml` |
| `proxy.extraContainers` | the long-running sidecar, `runAsUser: 0` **and** `appArmorProfile: Unconfined` |
| `proxy.configSync.rbac.create` | `true` — `configmaps: get,list,watch` in the namespace |
| `proxy.synapse.config` | point `proxy.upstream.conf` at `/shared/upstreams.yaml` |
| the central operator's arguments | `--upstreams-ca-dir=/shared`, the sidecar's `--out-dir`, when an Ingress or HTTPRoute names a CA (`upstream-tls-ca`). A `SynapseProxy` is not affected: its routes always name its own mount |

The routes file names each CA file by path. Without `--upstreams-ca-dir`, the
path is under `/etc/synapse/upstreams`, the kubelet mount, which is
re-projected about a minute after the sidecar has written the file. Synapse
then refuses the routes file and keeps its old routes. With the flag, the
routes name `/shared/ca-<hex>.pem`, which the sidecar writes before
`upstreams.yaml`. `--sync-keys` MUST include the `ca-<hex>.pem` files, or stay
empty (all keys); a list that leaves them out never delivers the CA files.

Leave the ConfigMap projection in place. Once `conf` points at `/shared` the
mounted `upstreams.yaml` is inert, but keeping it means reverting is a values
change rather than a re-plumb.

Verify: the sidecar logs `SIGHUP → reload` (not a permission error), synapse
logs `Loading upstreams configuration from: /shared/upstreams.yaml`, and an
Ingress edit is served in well under a second.

**Phase 2 — addressing (`--resolve-backend-endpoints`).** Operator-side flag
plus the `endpointslices` RBAC rule. Verify the rendered `upstreams.yaml`
flips from one `<svc>.<ns>.svc.<domain>:<servicePort>` entry to a sorted list
of `<podIP>:<targetPort>`. **Check the port**: pods listen on `targetPort`,
so a Service of `80 → targetPort 8080` must render `:8080`. If it renders
`:80`, the mapping is wrong and every request fails.

Roll back either phase independently by reverting the values; the ConfigMap
is maintained the whole time.

**Things that bite:**

- The `--sync-once` initContainer is **not optional**. synapse does a
  blocking initial read of its upstreams file and, if that read fails, aborts
  its background service without ever establishing a file watch — a pod that
  starts before the file exists stays deaf to every later update rather than
  recovering.
- `appArmorProfile: Unconfined` is required on any AppArmor-enforcing host.
  uid parity alone is not enough; see **Deployment requirements** above. The
  `appArmorProfile` field needs Kubernetes 1.30+, otherwise use the
  `container.apparmor.security.beta.kubernetes.io/<container>: unconfined`
  annotation.
- RBAC cannot be narrowed to a single ConfigMap — `resourceNames` is ignored
  for `list`/`watch`, which a watch-based informer requires. If read on every
  ConfigMap in the namespace is unacceptable, put the rendered ConfigMap in a
  namespace of its own.
- Don't let the sidecar bind a port synapse already uses; it defaults its
  metrics and health binds to off for this reason.
- `config.yaml` still arrives via the ConfigMap mount. That is deliberate —
  most of it is restart-only and a change there rolls the pod anyway, and a
  fresh pod is populated at mount time rather than on the sync loop. Add it to
  `--sync-keys` if you want it delivered the same way.

### Endpoint-backed upstreams

`--resolve-backend-endpoints` (ingress-mode) renders the **ready pod IPs** from EndpointSlices as the server list, instead of a single Service address.

Without it the renderer emits a Service FQDN and synapse resolves it through its in-process DNS cache, which pins the **first A record only**, is configured once at startup, and does not evict on a failed re-resolve — so a replaced pod can keep receiving traffic long after it is gone. Pod IPs are literals, so synapse never resolves them at all, and a pod change re-renders immediately.

Details that matter:

- The port comes from the **EndpointSlice**, not the Service. Pods listen on `targetPort`; pairing a pod IP with the Service port fails on every request.
- All slices for a Service are unioned (by the `kubernetes.io/service-name` label) and the result is **sorted** — API ordering is unstable, and an unsorted list would make every reconcile look like a change.
- `Ready == nil` counts as ready (the API contract for unknown readiness); only an explicit `false` excludes, as does `Terminating`.
- Dual-stack renders IPv4 when any IPv4 endpoint exists, otherwise IPv6. Unioning both would enter each pod twice.
- An empty result **falls back** to ClusterIP/FQDN rather than rendering an empty server list, which would be a 502 for every request to that host.
- Requires `discovery.k8s.io/endpointslices: get,list,watch`. The watch is only registered when the flag is set.

---

## Documentation

| | |
|---|---|
| [Gen0Sec Docs](https://docs.gen0sec.com/) | Product documentation and guides |
| [Synapse](https://github.com/gen0sec/synapse) | The NDR/proxy this operator manages |
| [`config/`](config/) | Kustomize deployment: namespace, ServiceAccount, RBAC, manager |
| [`config/proxy-controller/`](config/proxy-controller/) | What `--proxy-controller` needs on top: the `SynapseProxy` CRD and its role |
| [`test/e2e/`](test/e2e/) | End-to-end test of a `SynapseProxy` on k3s |
| [`SECURITY.md`](SECURITY.md) | Security policy and disclosure |

---

## Thank you!

- [Kubernetes SIGs](https://github.com/kubernetes-sigs/controller-runtime) for controller-runtime
- [Kubernetes Gateway API](https://github.com/kubernetes-sigs/gateway-api) for the Gateway API
