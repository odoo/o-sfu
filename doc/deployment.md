# o-sfu deployment

This document is the operator contract for running `o-sfu` as the Odoo Discuss SFU.

(for Odoo development, refer to [Odoo SFU Dev Deployment Guide](odoo_setup.md))

## typical traffic model

```text
HTTPS and WSS -> public reverse proxy -> o-sfu HTTP listener
WebRTC UDP    -> public VM IP       -> o-sfu RTC UDP range
```

the reverse proxy handles only HTTP and WebSocket traffic

media UDP must reach the VM public address directly because `o-sfu` advertises `ANNOUNCED_IP` in ICE-lite SDP

## Odoo binding

A single `o-sfu` deployment can serve many independent tenants, such as
different Odoo databases. Configure each database with the same public SFU URL
and shared server key shown below. Calls use separate, independently
authenticated rooms. The shared server key belongs only to trusted Odoo
backends. See [Multi-Tenant Segregation](../SECURITY.md#multi-tenant-segregation)
for the security model.

> [!WARNING]
> If tenants can see the o-sfu key, you should configure your SFU to be behind a reverse-proxy
> that whitelists the tenant server IP addresses for the control routes (`v1/channel` and `v1/disconnect`).
> Without doing that, a tenant may leak the key and be able to use the service outside of their Odoo instance.

on `o-sfu`:

```env
AUTH_KEY=<base64-auth-key>
ANNOUNCED_IP=<vm-public-ip>
```

or use the file option for the `AUTH_KEY` (recommended for extra security).
The file must be readable by the `o-sfu` process and contain only the base64 key (e.g. Docker secrets):

```env
AUTH_KEY_FILE=/run/secrets/o_sfu_auth_key
ANNOUNCED_IP=<vm-public-ip>
```

on Odoo Discuss settings:

```text
RTC Server URL = https://<sfu-domain>
RTC server KEY = <same value as AUTH_KEY>
```

## basic production environment

```env
PROXY=true
TRUSTED_PROXIES=127.0.0.1/32,::1/128
ANNOUNCED_IP=<vm-public-ip>
AUTH_KEY=<base64-auth-key>
DIAGNOSTICS_AUTH_TOKEN=<diagnostics-token>
RTC_MIN_PORT=40000
RTC_MAX_PORT=40099
TELEMETRY_LOG_FORMAT=json
TELEMETRY_DEPLOYMENT_ENVIRONMENT=production
```

`RTC_MIN_PORT` and `RTC_MAX_PORT` must match the cloud firewall, host firewall and container or service binding

`TELEMETRY_DEPLOYMENT_ENVIRONMENT=production` setting it to `production` makes the tracing switch to ratio-based sampling so only a subset of traces is captured to reduce load on the tracing system

`ROOM_MAX_LOCAL_ROUTERS` must be less than or equal to `RTC_MEDIA_WORKER_COUNT`

## security

see [SECURITY.md](../SECURITY.md) for privacy and vulnerability reporting

### credentials

`AUTH_KEY` must match Odoo and be valid base64 that decodes to at least 32
cryptographically random bytes. Generate it and `DIAGNOSTICS_AUTH_TOKEN`
independently by running this command for each:

```bash
openssl rand -base64 32
```

### network and proxy trust

keep port `8070` unreachable from untrusted networks. Bind it to loopback for a
host proxy or expose it only on an isolated same-host container network

set `PROXY=true` with `TRUSTED_PROXIES` listing the proxy TCP peers as
comma-separated IP CIDRs. The list must be nonempty. The trusted public proxy
must strip or overwrite client-supplied forwarded headers. Use
`$proxy_add_x_forwarded_for` only when a trusted upstream has already stripped
client input

`/v1/stats`, `/metrics` and `/internal/diagnostics/...` require
the configured diagnostics token on every request. Without one, the
actual listener must use loopback. A same-host reverse proxy can reach that
fallback, so configure the token and block these routes at every public edge

port `8070` serves plaintext HTTP. Keep bearer traffic on loopback or an
isolated same-host network limited to trusted services. Otherwise use a
TLS-terminating proxy or authenticated encrypted overlay. A firewall alone
does not protect plaintext credentials

### UDP batching

`RTC_UDP_IO_BACKEND=tokio_batch` opts Linux RTC workers into `sendmmsg`
batches of up to 32 outgoing datagrams. It uses the existing Tokio runtime
and receive task. The default remains `tokio`, which sends each datagram
individually.

The host or container policy must permit `sendmmsg`. `ENOSYS` switches the
affected worker socket to individual sends for its lifetime and emits one
warning with the backend and socket address. `EPERM` and `EACCES` remain
per-datagram send failures. A policy that rejects every `sendmmsg` call with
either error drops every outgoing datagram, incrementing failure metrics
with sampled warnings.

### io_uring

Docker's [default seccomp profile](https://docs.docker.com/engine/security/seccomp/)
blocks the `io_uring` system calls. Keep the default `tokio` backend unless the
container has a reviewed seccomp policy. `seccomp=unconfined` permits those
calls by removing the default syscall filter:

```yaml
security_opt:
  - seccomp=unconfined
```

### release integrity

promote only non-prerelease release-tag images and assets after completing the
verification steps under [image](#image) and [release assets](#release-assets)

## image

pull a CI-built image on the VM:

```text
ghcr.io/<owner>/o-sfu:<tag> // pattern
ghcr.io/odoo/o-sfu:v0.11.4 // a specific version
ghcr.io/odoo/o-sfu:latest // the latest release
ghcr.io/odoo/o-sfu:master // the last commit on master
ghcr.io/odoo/o-sfu:sha-dcd449bd27e15ddae3e786250c717a498c02a54e // a specifc commit
```

prefer release tags such as `v0.3.1` for production

do not promote suffixed tags such as `v0.3.1-rc.1` or
`v0.3.1-test.20260605` to production because they are published as prereleases
and are not marked as the latest GitHub release

use `sha-<commit>` tags for staging and test infrastructure that must track a
specific commit

use `master` only for staging flows that explicitly track GitHub Actions status

for a fixed production version:

```yaml
services:
  o-sfu:
    image: ghcr.io/<owner>/o-sfu:v0.3.1
```

or keep the version in the compose `.env` file:

```env
OSFU_VERSION=v0.3.1
```

```yaml
services:
  o-sfu:
    image: ghcr.io/<owner>/o-sfu:${OSFU_VERSION}
```

after changing the version, pull the configured image and recreate the service:

```bash
docker compose pull o-sfu
docker compose up -d o-sfu
```

`docker compose pull o-sfu` pulls the image tag configured for the `o-sfu`
service. the tag is selected by the `image` value in the compose file after
environment interpolation, not by the service name.

only release-tag image builds carry Docker provenance, SBOM and GitHub image
attestations. `master` and commit-addressable `sha-<commit>` images are
intentionally not attested.

you can verify a release image before updating production:

```bash
docker login ghcr.io
gh attestation verify oci://ghcr.io/<owner>/o-sfu:v0.3.1 -R <owner>/o-sfu
```

## release assets

tag pushes matching `v*` create a GitHub release with:

- `o-sfu-server-<tag>-linux-amd64.tar.gz`
- `o-sfu-client-<tag>.js`
- `o-sfu-client-<tag>.d.ts`
- `o-sfu-image-<tag>.sbom.json`
- `SHA256SUMS`

suffixed tags are generated validation builds with the same assets,
attestations and version-tag image, while the GitHub release is marked as a
prerelease and is not marked latest

the server asset contains the release Linux `o-sfu` binary

the client JavaScript asset is the Odoo-compatible `odoo_sfu.js` bundle with
embedded WASM. the same-basename declaration asset carries its public types and
API documentation for TypeScript and editor tooling. see the
[client API reference](../crates/client/API.md)

the SBOM asset is extracted from the version-tag container image SBOM

release artifacts are covered by GitHub artifact attestations. after
downloading an asset:

```bash
gh attestation verify <asset> -R <owner>/o-sfu
sha256sum -c SHA256SUMS
```

prefer release assets for production rollout

keep `ghcr.io/<owner>/o-sfu:sha-<commit>` images for staging and test
infrastructure that tracks commit-level container packages

## runtime binding

for Docker Compose, publish the same UDP range as the RTC env range:

```yaml
x-logging: &bounded-logs
  driver: json-file
  options:
    max-size: "20m"
    max-file: "5"
    labels: "com.odoo.sfu.component"

services:
  o-sfu:
    image: ghcr.io/<owner>/o-sfu:<tag>
    restart: unless-stopped
    labels:
      com.odoo.sfu.component: server
    logging: *bounded-logs
    env_file: /etc/o-sfu/o-sfu.env
    expose:
      - "8070"
    ports:
      - "40000-40099:40000-40099/udp"
```

the service litsens on `8070` inside the compose network

expose that port to other containers, but only publish it to the host when the
reverse proxy also runs on the host

### host NGINX

if NGINX runs on the host, publish the HTTP listener on loopback with a local
compose overlay:

```yaml
services:
  o-sfu:
    ports:
      - "127.0.0.1:8070:8070/tcp"
```

this keeps the SFU HTTP listener off the public interface while still letting
host NGINX proxy to `http://127.0.0.1:8070`

### containerized NGINX

containerized NGINX should instead join the compose network and proxy to
`http://o-sfu:8070`

do not publish `8070/tcp` on the host for this layout

only the reverse proxy should expose public HTTP andTLS

### Docker log ingestion

the `logging` block bounds the container stdout and stderr log store at the
source with the Docker `json-file` driver

the `com.odoo.sfu.component=server` label is copied into Docker log records
because the logging options include `labels: "com.odoo.sfu.component"`

the reference `o-sfu-telemetry` VPS profile uses that label to ingest only SFU
container logs from Docker's rotated `json-file` log store

use `TELEMETRY_LOG_FORMAT=json` for structured `o-sfu` log bodies

with that setting, `o-sfu` writes one JSON object per stdout or stderr line

the Docker `json-file` driver wraps each line in its own record

Collectors parse the outer Docker record first, then parse its `log` string
as the `o-sfu` JSON payload:

```json
{
  "log": "{\"timestamp\":\"2026-07-09T10:12:34.567890123Z\",\"level\":\"INFO\",\"target\":\"o_sfu::runtime::http_server::server\",\"service.name\":\"o-sfu\",\"service.version\":\"0.7.0\",\"service.instance.id\":\"pid-1\",\"deployment.environment\":\"production\",\"fields\":{\"event\":\"http.listener.ready\",\"message\":\"booted HTTP and WebSocket listener\",\"bind_address\":\"0.0.0.0:8070\",\"local_address\":\"0.0.0.0:8070\",\"trust_proxy_headers\":true},\"spans\":[]}\n",
  "stream": "stdout",
  "time": "2026-07-09T10:12:34.568000000Z"
}
```

The decoded payload separates event fields from span context:

```json
{
  "timestamp": "2026-07-09T10:12:34.567890123Z",
  "level": "INFO",
  "target": "o_sfu::runtime::http_server::server",
  "service.name": "o-sfu",
  "service.version": "0.7.0",
  "service.instance.id": "pid-1",
  "deployment.environment": "production",
  "fields": {
    "event": "http.listener.ready",
    "message": "booted HTTP and WebSocket listener",
    "bind_address": "0.0.0.0:8070",
    "local_address": "0.0.0.0:8070",
    "trust_proxy_headers": true
  },
  "spans": []
}
```

| field | type | value |
| --- | --- | --- |
| `timestamp` | string | RFC 3339 UTC timestamp generated when the event is formatted |
| `level` | string | tracing level such as `INFO`, `WARN` or `ERROR` |
| `target` | string | Rust tracing target that emitted the event |
| `service.name` | string | `TELEMETRY_SERVICE_NAME` defaulting to `o-sfu` |
| `service.version` | string | compiled `o-sfu` crate version |
| `service.instance.id` | string | `TELEMETRY_SERVICE_INSTANCE_ID` defaulting to `pid-<pid>` |
| `deployment.environment` | string | `TELEMETRY_DEPLOYMENT_ENVIRONMENT` defaulting to `local` |
| `trace_id` | string | optional derived trace ID from the event's tracing context |
| `fields` | object | values recorded on the event, including `event` and `message` when supplied |
| `spans` | array | event parent scope from root to leaf, or an empty array outside a span |

Each span is `{ "name": "<span name>", "fields": {} }`. Its fields retain all
recorded values and later `Span::record` updates. Numbers recorded as numbers
remain JSON numbers. Event and span fields remain separate.

Consumers that need flattened correlation IDs first read the event's `fields`,
then search span `fields` from the nearest parent toward the root. This applies
to IDs such as `room_id`, `user_id` and `connection_id`. Treat `fields.event` as
an optional discriminator. For the first `transport.health.changed` transition,
`fields.from` is absent because no previous state exists.

The event and field catalog is in
`crates/telemetry/src/schema.rs` and the formatter is in
`crates/telemetry/src/logging/json.rs`.

`source_policy.route_changed` reports a receiver video route transition only
after the media transport and current room topology accept it. `outcome` is
`degraded`, `paused` or `resumed`. A pause reports the applied policy `reason`.
A resume reports the policy `reason` that was cleared. Route identity, receiver
bandwidth, selected budget and selected encoding fields provide the route-level
context. `planned_active_video_route_count` and
`planned_selected_video_bitrate_bps` report the final post-dwell solver
snapshot. They can include a sibling route displaced while transport work was
in flight.

`osfu_budget_solver_outcomes_total` counts the same committed transitions.
Pending dwell, pause reason replacements, budget-only updates, initial
selector resolution and rejected stale work do not increment it.

## NGINX public edge

The example limits each client IP to 64 connections and 10 requests per second.
Tune both for shared NATs. Apply these limits at the public edge before proxying.
NGINX counts connections only after complete headers, so set its header timeout too.

```nginx
limit_conn_zone $binary_remote_addr zone=sfu_connections:10m;
limit_req_zone $binary_remote_addr zone=sfu_requests:10m rate=10r/s;

map $http_upgrade $connection_upgrade {
    default upgrade;
    "" close;
}

server {
    listen 443 ssl http2;
    server_name <sfu-domain>;
    client_header_timeout 10s;

    ssl_certificate <certificate-path>;
    ssl_certificate_key <certificate-key-path>;

    location = /metrics {
        return 404;
    }

    location = /v1/stats {
        return 404;
    }

    location ^~ /internal/diagnostics/ {
        return 404;
    }

    location / {
        limit_conn sfu_connections 64;
        limit_req zone=sfu_requests burst=20 nodelay;
        proxy_pass http://127.0.0.1:8070;
        proxy_http_version 1.1;
        proxy_read_timeout 75s;

        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $remote_addr;
        proxy_set_header X-Forwarded-Host $host;
        proxy_set_header X-Forwarded-Proto $scheme;

        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection $connection_upgrade;
    }
}
```

### Networks that block UDP

Browsers try every route that is enabled and normally prefer the first one that works:

| route | public port | reaches |
| --- | --- | --- |
| UDP | RTC UDP range | most networks |
| RTC over TCP | a TCP port of its own | networks that block UDP only |
| TURN over TLS | `443`, shared with HTTPS | networks that only let TLS out |

UDP is always enabled. Add TURN over TLS to reach restricted networks. WebRTC encrypts
and authenticates media itself on every route: NGINX never sees it in clear.

### TURN over TLS

The SFU acts as its own TURN server. It is not a general relay: it only accepts packets
for itself.

HTTPS and TURN share `443`. NGINX reads the server name of each TLS connection, without
decrypting it, to tell them apart:

```text
                      turn.<sfu-domain>     NGINX 127.0.0.1:5349     SFU TURN
                    +--------------------> (terminates TLS) ------> 127.0.0.1:3478
client --> NGINX ---|
           :443     | any other name        NGINX 127.0.0.1:8443     SFU HTTP
                    +--------------------> (terminates TLS) ------> 127.0.0.1:8070
```

Only `443` is public. Keep the TURN port on loopback: it speaks plain TCP and relies on
NGINX for TLS.

NGINX needs the `stream`, `stream_ssl_preread`, `stream_ssl` and `http_realip` modules. The
addresses below assume it runs on the host, not in a container.

1. Create a DNS record for `turn.<sfu-domain>` pointing to the same server, and a
   certificate for it.

2. Add this next to the `http` block, not inside it. The first `server` picks the
   destination, the second removes the TLS of TURN connections:

   ```nginx
   stream {
       map $ssl_preread_server_name $tls_upstream {
           turn.<sfu-domain> 127.0.0.1:5349;
           default           127.0.0.1:8443;
       }

       server {
           listen 443;
           ssl_preread on;
           preread_timeout 10s;
           proxy_pass $tls_upstream;
           proxy_protocol on;
       }

       server {
           listen 127.0.0.1:5349 ssl proxy_protocol;
           ssl_certificate <turn-certificate-path>;
           ssl_certificate_key <turn-certificate-key-path>;
           proxy_pass 127.0.0.1:3478;
       }
   }
   ```

3. Move the HTTPS server behind it, since `443` is now taken. Replace its
   `listen 443 ssl http2` with:

   ```nginx
       listen 127.0.0.1:8443 ssl http2 proxy_protocol;
       set_real_ip_from 127.0.0.1;
       real_ip_header proxy_protocol;
   ```

   Connections now come from the first `server`, which passes the client address in a
   PROXY header. Without these lines all clients would share the same rate limits.
   Do not add `proxy_protocol on` to the TURN `server`: the SFU does not accept that
   header.

4. Enable the TURN listener:

   ```bash
   TURN_BIND_ADDRESS=127.0.0.1:3478
   TURN_USERNAME=<username>
   TURN_PASSWORD_FILE=/run/secrets/o_sfu_turn_password
   ```

5. Pass its URL and credential to `connect()` on the client. The SFU does not announce
   them:

   ```js
   iceServers: [
       {
           urls: "turns:turn.<sfu-domain>:443?transport=tcp",
           username: "<username>",
           credential: "<password>",
       },
   ]
   ```

Every client gets this credential, so treat it as public. It gives no access to rooms,
which still require a token, but lets its holder occupy TURN connections, limited by
`TCP_MAX_CONNECTIONS`.

### RTC over TCP

A simpler fallback that needs no certificate, credential or client change. It does not
reach networks that only let TLS out.

Set `TCP_BIND_ADDRESS` to a public port and allow it in the firewall, like the RTC UDP
range. It does not go through NGINX. The SFU has no limit per client IP on this port, so
consider one in the firewall.

## private observability

use the telemetry reference for exact queries and response shapes:

- [Prometheus metrics](https://odoo.github.io/o-sfu/o_sfu/http/telemetry/metrics/index.html)
- [HTTP diagnostics](https://odoo.github.io/o-sfu/o_sfu/http/telemetry/diagnostics/index.html)

remote Prometheus scrape through a private TLS endpoint when
a diagnostics token is configured:

```yaml
scrape_configs:
  - job_name: o-sfu
    scheme: https
    metrics_path: /metrics
    authorization:
      type: Bearer
      credentials_file: /run/secrets/o_sfu_diagnostics_token
    tls_config:
      ca_file: /run/secrets/o_sfu_observability_ca
      server_name: o-sfu-observability.internal
    static_configs:
      - targets: ["o-sfu-observability.internal:443"]
```

the private endpoint proxies operator routes to `http://127.0.0.1:8070`

private stats and diagnostics access:

```bash
curl -H 'Authorization: Bearer <diagnostics-token>' \
  https://o-sfu-observability.internal/v1/stats
curl -H 'Authorization: Bearer <diagnostics-token>' \
  https://o-sfu-observability.internal/internal/diagnostics/summary
```

## rollout validation

```bash
curl -i https://<sfu-domain>/v1/noop
curl -i https://<sfu-domain>/v1/stats
curl -i https://<sfu-domain>/metrics
curl -i https://<sfu-domain>/internal/diagnostics/summary
```

expected:

```text
/v1/noop -> 200 with {"result":"ok"}
/v1/stats -> 404
/metrics -> 404
/internal/diagnostics/summary -> 404
```

confirm direct port `8070` is unreachable from untrusted networks and authorized
private operator requests return `200`. Then validate a real browser join
from Odoo because HTTP health does not validate the UDP media path

## deployment checklist

network:

- cloud firewall allows `443/tcp`
- cloud firewall allows the configured RTC UDP range
- Google Cloud firewall rule targets match the VM network tags when tags are used
- the VM has the `sfu-server` network tag when the SFU firewall rule targets it
- host firewall such as UFW allows the configured RTC UDP range
- both firewalls allow the `TCP_BIND_ADDRESS` port when RTC over TCP is enabled
- Docker or systemd exposes the same UDP range as `RTC_MIN_PORT` and `RTC_MAX_PORT`
- host NGINX deployments publish `o-sfu` HTTP only on `127.0.0.1:8070`

proxy:

- NGINX terminates TLS for `<sfu-domain>`
- NGINX proxies to the actual `HTTP_INTERFACE`
- with TURN, NGINX terminates TLS for `turn.<sfu-domain>` and only NGINX can reach `TURN_BIND_ADDRESS`
- NGINX uses HTTP/1.1 upstream for WebSocket upgrade support
- NGINX forwards `Upgrade` and `Connection`
- NGINX overwrites `X-Forwarded-For`, `X-Forwarded-Host`, `X-Forwarded-Proto`, `X-Real-IP` and `Host`
- `/v1/stats`, `/metrics` and `/internal/diagnostics/...` are not public

runtime:

- `ANNOUNCED_IP` is the VM public IP
- `ANNOUNCED_IP` is not the NGINX domain
- `ANNOUNCED_IP` is not `0.0.0.0`
- Docker Compose logging uses explicit `max-size` and `max-file` limits
- Docker Compose logging uses `json-file` when `o-sfu-telemetry` ingests Docker logs
- `o-sfu` has the `com.odoo.sfu.component=server` Docker label
- `PROXY=true` requires `TRUSTED_PROXIES` matching the NGINX peer address
- `AUTH_KEY` matches the Odoo caller configuration
- `AUTH_KEY` decodes to at least 32 bytes generated with cryptographically safe randomness
- `DIAGNOSTICS_AUTH_TOKEN` is generated independently from at least 32 random bytes
- `RTC_MEDIA_WORKER_COUNT` and `RUNTIME_THREAD_COUNT` fit the VM capacity together
- `ROOM_MAX_LOCAL_ROUTERS` does not exceed `RTC_MEDIA_WORKER_COUNT`

validation:

- `GET /v1/noop` succeeds through HTTPS
- public `/v1/stats`, `/metrics` and `/internal/diagnostics/summary` return `404`
- private operator requests send `DIAGNOSTICS_AUTH_TOKEN` over a confidential transport
- browser join through Odoo succeeds
- with TURN, a browser join succeeds from a network that only allows `443/tcp` out
- if HTTP succeeds but media fails, check UDP firewalls and the `sfu-server` tag first

## environment variables

required:

| variable | default | description |
| --- | --- | --- |
| `ANNOUNCED_IP` | required | concrete advertised IP address used in ICE-lite SDP |
| `AUTH_KEY` | required | base64 key with at least 32 decoded bytes used to sign and verify SFU JWTs |

runtime, HTTP and operator access:

| variable | default | description |
| --- | --- | --- |
| `RUNTIME_THREAD_COUNT` | available parallelism capped at `4` | number of main runtime worker threads for HTTP, WebSocket and room policy work. Must be positive. Falls back to `1` when the host cannot report available parallelism. Replaces `TOKIO_WORKER_THREADS`, which no longer configures this pool |
| `HTTP_INTERFACE` | `0.0.0.0:8070` | HTTP and WebSocket listening address |
| `MAX_HTTP_CONNECTIONS` | `4096` | concurrent accepted sockets per process, including authenticated WebSockets until they close |
| `HEADER_READ_TIMEOUT` | `10` | seconds from acceptance to first headers and for subsequent HTTP/1 headers, including keep-alive idle time, from `1` to `86400` |
| `PROXY` | `false` | when `true`, requires nonempty `TRUSTED_PROXIES` IP CIDRs and trusts forwarded metadata only from matching TCP peers |
| `DIAGNOSTICS_AUTH_TOKEN` | unset | bearer token of at least 32 bytes after trimming whitespace for `/v1/stats`, `/metrics` and `/internal/diagnostics/...`. Tokenless access requires the actual listener to use loopback |
| `SHUTDOWN_TIMEOUT_MS` | `10000` | total deadline in milliseconds for listener, WebSocket session, background task and RTC worker drainage, from `1` to `86400000` |

Set `RLIMIT_NOFILE` above `MAX_HTTP_CONNECTIONS`, or above the sum of
`MAX_HTTP_CONNECTIONS` and `TCP_MAX_CONNECTIONS` for each of RTC over TCP and TURN
that is enabled, with headroom for UDP sockets, logs and other process descriptors. The
HTTP cap also limits concurrent WebSocket users.

authentication and websocket admission:

| variable | default | description |
| --- | --- | --- |
| `AUTHENTICATION_TIMEOUT_MS` | `10000` | first authenticated WebSocket frame timeout in milliseconds, from `1` to `86400000` |
| `MAX_PRE_AUTH_WEBSOCKET_SESSIONS` | `512` | process-wide cap for upgraded WebSockets waiting for authentication |
| `MAX_PRE_AUTH_WEBSOCKET_SESSIONS_PER_ORIGIN` | `16` | per IPv4 address or IPv6 /64 cap for upgraded WebSockets waiting for authentication |

room and user limits:

| variable | default | description |
| --- | --- | --- |
| `ROOM_SIZE` | `100` | maximum concurrent users per room |
| `USER_TIMEOUT_MS` | `10000` | idle user timeout in milliseconds, from `1` to `86400000` |
| `PING_INTERVAL_MS` | `60000` | signaling ping interval in milliseconds, from `1` to `86400000` |
| `USER_OUTBOUND_QUEUE_CAPACITY` | `128` | per-user WebSocket room-event queue depth |
| `USER_OUTBOUND_QUEUE_BYTE_CAPACITY` | `2097152` | per-user WebSocket queued-byte budget |
| `ROOM_RESERVATION_TTL` | `60` | time-to-live for unjoined rooms in seconds |
| `ROOM_DEPARTURE_GRACE` | `60` | empty room grace period before removal (seconds) |

RTC transport:

| variable | default | description |
| --- | --- | --- |
| `RTC_MIN_PORT` | `40000` | lower bound for the RTC UDP port range, must be greater than zero |
| `RTC_MAX_PORT` | `49999` | upper bound for the RTC UDP port range |
| `RTC_UDP_IO_BACKEND` | `tokio` | RTC worker UDP backend, either `tokio`, Linux-only `tokio_batch` for `sendmmsg` egress or Linux-only `io_uring` |
| `TCP_BIND_ADDRESS` | unset | `ip:port` the RTC TCP listener binds to. Setting it enables TCP and adds one passive TCP host candidate to every offer. Unset binds no listener and offers carry no TCP candidate. Not supported with `RTC_UDP_IO_BACKEND=io_uring` |
| `TCP_ANNOUNCED_ADDRESS` | `ANNOUNCED_IP` with the `TCP_BIND_ADDRESS` port | concrete `ip:port` advertised as the TCP candidate, for deployments where the public TCP port differs from the bound one. Requires `TCP_BIND_ADDRESS` |
| `TCP_MAX_CONNECTIONS` | `1024` | concurrent connections of the RTC TCP listener, and separately of the TURN listener. Connections over the limit are closed on accept. Requires `TCP_BIND_ADDRESS` or `TURN_BIND_ADDRESS` |
| `TURN_BIND_ADDRESS` | unset | `ip:port` the TURN listener binds to, in plain TCP. Setting it enables TURN and requires `TURN_USERNAME` and a password. Not supported with `RTC_UDP_IO_BACKEND=io_uring` |
| `TURN_USERNAME` | unset | username clients must use. Requires `TURN_BIND_ADDRESS` |
| `TURN_PASSWORD` | unset | password clients must use. Requires `TURN_BIND_ADDRESS` |
| `TURN_PASSWORD_FILE` | unset | file holding the password, instead of `TURN_PASSWORD`. Surrounding whitespace is trimmed |
| `RTC_MEDIA_WORKER_COUNT` | available parallelism | number of RTC media workers, falling back to `1` when the host cannot report available parallelism |
| `MAX_BITRATE_IN` | `8000000` | maximum incoming bitrate in bps per user |
| `MAX_BITRATE_OUT` | `10000000` | receiver-side BWE ceiling in bps per user |
| `MAX_VIDEO_BITRATE` | `4000000` | maximum bitrate in bps for the highest default simulcast video layer metadata |

room worker placement:

| variable | default | description |
| --- | --- | --- |
| `ROOM_MAX_LOCAL_ROUTERS` | `1` | maximum workers a room may use, with `1` disabling spillover |
| `ROOM_SPILLOVER_PACKET_LOOP_DELAY_MS` | `20` | packet-loop service delay that marks an assigned worker unhealthy after two consecutive observations |

Rooms remain on an assigned healthy worker. A join attaches an unused healthy
worker only when every assigned worker is unhealthy and the router cap permits
it. A missed heartbeat is unhealthy after one full interval. The `300 ms`
grace applies only before the first heartbeat.

media policy and codecs:

| variable | default | description |
| --- | --- | --- |
| `ROOM_MAX_ACTIVE_AUDIO_SPEAKERS` | `4` | maximum active audio speakers forwarded by room media policy |
| `ROOM_MAX_VIDEO_DOWNLOADS_PER_RECEIVER` | `10` | maximum active video source downloads per receiver |
| `CODEC_OPUS` | `true` | enables Opus audio |
| `CODEC_PCMU` | `false` | enables G.711 mu-law audio |
| `CODEC_PCMA` | `false` | enables G.711 a-law audio |
| `CODEC_VP8` | `true` | enables VP8 video |
| `CODEC_H264` | `false` | enables H.264 video |
| `CODEC_H265` | `false` | enables H.265 video |
| `CODEC_VP9` | `false` | enables VP9 video |
| `CODEC_AV1` | `false` | enables AV1 video |
| `CODEC_AUDIO_PREFERENCE` | `opus,PCMU,PCMA` | optional comma-separated audio codec preference order |
| `CODEC_VIDEO_PREFERENCE` | `VP8,H264,H265,VP9,AV1` | optional comma-separated video codec preference order. The first enabled entry selects layered upload eligibility |

receiver video adaptation tuning:

| variable | default | description |
| --- | --- | --- |
| `ROOM_MULTIPARTY_SCALABLE_VIDEO_THRESHOLD` | `3` | receiver count at or above which scalable video is layer-selected per receiver instead of forwarded at full quality |
| `ROOM_THUMBNAIL_BUDGET_DIVISOR` | `2` | divisor applied to the per-source budget when a source is shown as a thumbnail |
| `ROOM_SOFT_PAUSE_DWELL_MS` | `750` | positive duration of continuous receiver pressure before soft policy pauses |
| `ROOM_UPGRADE_DWELL_MS` | `750` | positive duration of continuous eligibility for the exact post-fit upgrade or soft-resume target |
| `ROOM_UPLOAD_STOP_DWELL_MS` | `5000` | positive duration a published audio or video source must go unneeded before its publisher stops sending it. Clients released before `uploadDemand` keep sending |
| `ROOM_RECEIVER_BUDGET_HEADROOM_PERCENT` | `0` | percent of the receiver bandwidth estimate held back from the video budget for RTP, RTX and FEC overhead, from `0` to `100` |
| `ROOM_AUDIO_RESERVE_PER_SPEAKER_BPS` | `0` | fixed bitrate in bps held back from each receiver's video budget for every admitted audio speaker that receiver consumes; a receiver with audio disabled reserves nothing; `0` disables audio reservation |

Eligible layer downsteps are immediate. Soft pauses may keep the selected video
bitrate above the receiver budget until `ROOM_SOFT_PAUSE_DWELL_MS` expires.
Hard media limits remain immediate. A stopped upload resumes as soon as a
consumer needs it. The three dwells are bounded to `3153600000000` ms to keep
deadline addition within the portable `Instant` range.

telemetry:

| variable | default | description |
| --- | --- | --- |
| `RUST_LOG` | `info` | `tracing-subscriber` env filter |
| `TELEMETRY_LOG_FORMAT` | `compact` | log output format, either `compact` or `json` |
| `TELEMETRY_SERVICE_NAME` | `o-sfu` | service name in telemetry resource metadata |
| `TELEMETRY_DEPLOYMENT_ENVIRONMENT` | `local` | deployment environment in telemetry resource metadata |
| `TELEMETRY_SERVICE_INSTANCE_ID` | `pid-<pid>` | stable service instance id override |
| `TELEMETRY_MEDIA_QUALITY_INTERVAL_MS` | `5000` | sampled media-quality telemetry interval in milliseconds, from `0` to `86400000`, with `0` disabling sampling |
| `TELEMETRY_OTLP_ENDPOINT` | disabled | optional OTLP HTTP traces endpoint, normalized to `/v1/traces` |

feature flags:

| variable | default | description |
| --- | --- | --- |
| `FEATURE_TRANSCRIPTION` | `false` | enables transcription intent flags, currently WIP |
| `FEATURE_AUDIO_RECORDING` | `false` | enables audio recording intent flags, currently WIP |
| `FEATURE_VIDEO_RECORDING` | `false` | enables video recording intent flags, currently WIP |
