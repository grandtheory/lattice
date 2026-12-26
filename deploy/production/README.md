# Lattice production deployment

Production serves `https://lattice.skillmasterai.com` (WebSocket:
`wss://lattice.skillmasterai.com/ws/agent-gateway`) on `grandtheory-prod`
(`101.133.108.29`). It uses the existing production database
`moss_agent_network`, schema `agent_network`; the Lattice Flyway V1/V2
migrations are byte-for-byte identical to the legacy Agent Network migrations.

## Service binding

The existing online Agent Network service is now owned and deployed by this
repository:

- systemd unit: `lattice.service` (the legacy `moss-agent-network.service` is
  kept stopped/disabled on the host for rollback only)
- release layout: `/opt/lattice/releases/<sha>/lattice-server.jar`,
  `/opt/lattice/current` symlink
- runtime config: `/etc/lattice/service.env` (mode `600`, root) and
  `/etc/lattice/application.properties` (mode `640`, `root:lattice`, caller tokens)
- deploy script: `/usr/local/sbin/lattice-deploy.sh`
- nginx: `/etc/nginx/conf.d/lattice.conf`
- TLS: `/etc/lattice/tls/{fullchain.pem,privkey.pem}` via acme.sh `dns_ali`
- old domain `agent-network.skillmasterai.com` redirects to the new domain
- health: `http://127.0.0.1:18090/actuator/health/readiness`
  (public `/actuator*` stays blocked by nginx)

Secrets stay on the host and in the GitHub `production` environment; nothing
secret belongs in this repository.

## GitHub environment

Configure `production` with:

| Name | Kind | Value |
| --- | --- | --- |
| `PROD_DEPLOY_HOST` | variable | `101.133.108.29` |
| `PROD_DEPLOY_USER` | variable | `root` |
| `PROD_DEPLOY_KEY` | secret | SSH private key for the production host |
| `PROD_KNOWN_HOSTS` | secret | pinned host key line(s) for the production host |

## Pipelines

- `ci.yml`: runs `mvn verify` for the Java SDK and the server on pushes and PRs.
- `online-build.yml`: on a push to `main`, waits for green CI, packages the
  server jar and Java SDK jar, and uploads them as artifacts.
- `online-deploy.yml`: manual dispatch from `main`; requires successful Online
  Build + green CI + SHA on `main`, uploads the server jar, verifies the host
  deploy script checksum, and runs `lattice-deploy.sh`. The script switches the
  `current` symlink, restarts `lattice.service`, waits for readiness, and rolls
  back to the previous release if the new release does not become healthy.

Rollback is another `online-deploy.yml` dispatch with an older `main` SHA that
still has an Online Build artifact.

## One-time host bootstrap

The host bootstrap translated the legacy `/etc/moss-agent-network/agent-network.env`
and its `SPRING_APPLICATION_JSON` caller-token map into `/etc/lattice/` without
changing token values, created the `lattice` system user, installed
`lattice.service`, `/usr/local/sbin/lattice-deploy.sh`, the nginx config and
the new TLS certificate, stopped/disabled `moss-agent-network.service`, and
let Online Deploy start `lattice.service` on port `18090`.
