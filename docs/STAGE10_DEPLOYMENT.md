# Stage 10 deployment preparation

## Local container profile

Copy `.env.example` to `.env` and set a protected `API_KEY_PEPPER` of at least 32 bytes. Add provider keys, model IDs, and complete capability declarations only for models you have verified. The release Compose profile forces `ENABLE_EVAL_HOOKS=false`, because enabling it exposes unauthenticated provisioning and requires restricted ingress. If using a trusted routing file outside evaluation, mount it read-only at a container path and set `ROUTING_CONFIG_FILE` to that path.

Run `docker compose -f compose.release.yml up --build -d`. Verify `curl http://127.0.0.1:8000/health/live`, `curl http://127.0.0.1:8000/health/ready`, and open `http://127.0.0.1:8000/dashboard/`. The readiness response covers bootstrap only. A real chat request needs a trusted provisioned team key, registered provider, and a live provider check. `docker compose -f compose.release.yml down` stops the stack and keeps the Redis volume. The container runs one Uvicorn worker under a non-root user, with a 30-second graceful shutdown allowance.

Compose binds HTTP to localhost. For a remote demo, use a TLS reverse proxy with explicit access control and request limits. Do not publish Redis. The browser dashboard shares the gateway origin; no broad CORS policy is needed. HTTPS is necessary before entering a team key into a remote browser.

## Restricted organizer evaluation profile

The default release profile does **not** support the organizer's evaluation-team provisioning flow. For a local-only evaluation or a host with approved restricted ingress:

1. Copy `docs/routing-config.example.json` to the ignored `routing-config.local.json`. Replace synthetic model IDs and ranking metadata with verified operator values; the file must contain a valid evaluation routing policy and registered targets.
2. In private `.env`, configure `API_KEY_PEPPER`, `GEMINI_*` and/or `GROQ_*` credentials, model IDs and all eight capability booleans, plus `EVAL_DEFAULT_PROVIDER` and `EVAL_DEFAULT_MODEL` matching a registered target. The base Compose file already sets `ENABLE_REDIS_FOUNDATION=true` and the Redis URL.
3. Run `docker compose -f compose.release.yml -f compose.evaluation.yml up --build -d`. The overlay mounts the routing file read-only and enables both evaluation routes. Compose still binds the gateway to `127.0.0.1:8000`.
4. Permit `POST /api/eval/team` only through trusted organizer ingress, such as a VPN or a TLS reverse proxy restricted to approved organizer IPs. Route all other public traffic separately. The gateway itself does not authenticate this provisioner; an unrestricted public proxy to this path permits arbitrary evaluation-key creation. Keep Redis private. Disable the overlay outside the evaluation window.

Confirm the organizer's actual access method before remote submission. A public URL by itself is not a secure evaluation configuration. The enabled route creates process-local team and key records, which disappear on gateway restart; a provisioned key must be used on the same running instance. The ordinary module-level gateway does not activate opt-in public chat RPM/INR enforcement merely by enabling Redis and evaluation hooks.

## Data and runtime boundaries

The Redis volume holds AOF data with `everysec` fsync and `noeviction`, within a 128 MiB Redis memory cap and 256 MiB container cap. AOF is not a guarantee against lost financial writes. Back up and reconcile before relying on it. The gateway's team/key repository and policy state are process-local in this bootstrap and disappear on restart. It is not a durable production tenant service. Do not run multiple gateway workers against that in-memory state. Trace SQLite persistence is opt-in through `create_app` injection, not configured by the ordinary Docker entry point; if later enabled, its database needs a persistent volume, access controls, retention and backup. The Docker healthcheck calls the bootstrap readiness endpoint and does not certify provider, authentication, or accounting availability.

For a small demonstration, budget one CPU and approximately 1 GiB RAM for the gateway in addition to Redis's 256 MiB container limit, plus operating-system overhead and disk space for the Redis AOF. This is a planning allowance, not a measured minimum. Monitor memory, disk and provider request rates before increasing traffic. Trace storage requires separate capacity planning if enabled.

## Zero-cost hosting assessment

Oracle Cloud Infrastructure Always Free Ampere A1 VM is a possible single-host demonstration target: the published allowance is 2 OCPUs, 12 GB RAM and 200 GB combined boot/block storage in the home region, with a monthly outbound transfer allowance. Docker and a local Redis volume can run on an eligible Arm VM, subject to actual capacity and image compatibility checks. Oracle warns that free shapes may be unavailable and idle instances may be reclaimed. Account signup usually requires phone and credit-card verification; a temporary card hold can occur. Choose only Always Free-labeled resources and set quotas/alerts because paid shapes, extra resources or usage beyond allowances can be billed on a paid account. Verify TLS, firewall rules, volume backup and provider network access before treating it as deployable. No cloud resource has been created and no deployment has been verified. See [Oracle Always Free resources](https://docs.oracle.com/en-us/iaas/Content/FreeTier/freetier_topic-Always_Free_Resources.htm) and [Free Tier registration](https://docs.oracle.com/en-us/iaas/Content/FreeTier/freetier.htm).

Render free web services are unsuitable for the persistent local Redis/SQLite profile: their filesystem is ephemeral and free web services cannot attach persistent disks. [Render free-service limits](https://render.com/docs/free). Cloud Run has a free usage allowance but its instances are ephemeral and extra persistent services or billing configuration require separate assessment. [Cloud Run pricing](https://cloud.google.com/run/pricing).

## Integration before release

1. Complete Stage 8 evaluation results API and decide its authenticated, tenant-scoped contract before adding result cards.
2. Complete Stage 9 refund gateway/API integration before enabling a live demonstration.
3. Provide a durable team/key repository and operational key provisioning, plus approved ingress for any enabled evaluation provisioning route.
4. Verify provider models and capability declarations with live authorized requests; record actual provider readiness separately from bootstrap health.
5. Decide trace persistence, retention, backups, and tenant access, then configure the opt-in worker and reader.
   The current chat HTTP response does not expose its internal trace ID, so the console needs an authorized trace-ID discovery path or an approved response contract before trace lookup can follow a playground request automatically.
6. Test the full integrated system and deployment after those stages land.
