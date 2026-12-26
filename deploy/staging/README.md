# Lattice staging deployment

Minimal staging deployment for the Lattice server and Java SDK. Staging runs on the
shared staging host behind nginx at `https://lattice.staging.skillmasterai.com`
(WebSocket: `wss://lattice.staging.skillmasterai.com/ws/agent-gateway`).

## Host layout

| Path | Purpose |
| --- | --- |
| `/srv/lattice/staging/app.jar` | Server jar (root-owned) |
| `/etc/lattice/staging/service.env` | Runtime environment, mode `640` `root:lattice` |
| `/etc/lattice/staging/application.properties` | Caller token map, mode `640` `root:lattice` |
| `/etc/systemd/system/lattice-staging.service` | systemd unit |
| `/etc/nginx/conf.d/lattice/lattice.conf` | nginx reverse proxy |

The service runs as the dedicated system user `lattice` and listens on
`127.0.0.1:18610`.

## Database

Staging uses the existing staging RDS instance and database with an isolated schema
`lattice_staging` (Flyway migrations live in `db/lattice/migration`; the schema is
created by Flyway on first start). Configure with:

```dotenv
LATTICE_DB_URL=jdbc:postgresql://<host>:5432/<staging-database>
LATTICE_DB_USER=<staging-lattice-role>
LATTICE_DB_PASSWORD=<secret>
LATTICE_DB_SCHEMA=lattice_staging
```

Secrets and production/staging configuration never belong in this repository.

## Required configuration

```dotenv
SERVER_ADDRESS=127.0.0.1
LATTICE_PORT=18610
LATTICE_GATEWAY_ID=gateway-staging
LATTICE_GATEWAY_ENDPOINT=https://lattice.staging.skillmasterai.com
LATTICE_ADMIN_TOKEN=<random-token>
LATTICE_ALLOW_ANONYMOUS_CALLERS=false
```

Caller tokens are configured as `lattice.caller-tokens.<token>=<sourceRef>` in
`/etc/lattice/staging/application.properties`. Use random tokens; rotate them by
updating the protected files and restarting the unit.

## Deploy

```bash
mvn -B -ntp -f server/pom.xml package
mvn -B -ntp -f sdk/java/pom.xml package

install -d -o root -g root -m 755 /srv/lattice/staging
install -d -o root -g lattice -m 750 /etc/lattice/staging
install -o root -g root -m 644 server/target/lattice-server-0.1.0-SNAPSHOT.jar \
  /srv/lattice/staging/app.jar

install -o root -g root -m 644 deploy/staging/lattice-staging.service \
  /etc/systemd/system/lattice-staging.service
install -d -o root -g root -m 755 /etc/nginx/conf.d/lattice
install -o root -g root -m 644 deploy/staging/lattice-staging.nginx.conf \
  /etc/nginx/conf.d/lattice/lattice.conf

systemctl daemon-reload
systemctl enable --now lattice-staging
nginx -t && systemctl reload nginx
```

Prepare `/etc/lattice/staging/service.env` and
`/etc/lattice/staging/application.properties` with mode `640` before first start.

## Verify

```bash
curl -fsS https://lattice.staging.skillmasterai.com/actuator/health/readiness
```

Run the real caller/node end-to-end smoke against the staging URL with the staging
admin/caller tokens (kept outside the repository).
