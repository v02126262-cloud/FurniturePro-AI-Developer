# Yandex Cloud deployment target

**Status:** architecture plan only; no Yandex Cloud resources have been created.
**Reviewed:** 2026-12-24.
**Target repository:** FurniturePro-AI-Developer.
**Initial target:** Linux Compute Cloud VM + Managed Service for PostgreSQL.

This document records a conservative hosting target for the existing worker architecture. It is not a deployment script, cost estimate, or production-readiness approval. All cloud provisioning, billing changes, secret creation, database provisioning, and production activation remain explicit operator actions.

## 1. Why this target

The trusted child runtime is currently a POSIX/Linux process path. A parent supervisor launches a bounded child, exchanges one framed IPC request/response, enforces a deadline, and performs process cleanup. PostgreSQL state is shared through a private connection factory. The Windows Job Object backend is not yet wired into the trusted child convenience path.

A Linux VM is the simplest initial host for the existing supervisor/child topology. It supports a normal service manager, process groups, and an OS-managed service cgroup without requiring the application to be redesigned around an HTTP invocation model.

Yandex Serverless Containers is useful for future stateless HTTP endpoints or short bounded jobs, but it is not the preferred first host for the current polling worker. The service has a maximum request-processing time of one hour; timeouts above ten minutes are available only for long-lived containers. In Commands mode, a single container instance has a maximum concurrency of one. Repeatedly invoking a long-running queue poller through that model would add lifecycle and retry complexity. See [Serverless Containers limits](https://yandex.cloud/ru/docs/serverless-containers/concepts/limits) and [container modes](https://yandex.cloud/ru/docs/serverless-containers/concepts/container).

## 2. Proposed logical topology

The first target is a private, single-worker development/staging deployment. It is not a recommendation to expose an unfinished worker to the public internet.

\`\`\`text
GitHub Issue Form / explicit operator intake
                   |
                   v
        controlled intake / operator action
                   |
                   v
+------------------------------------------------+
| Yandex Cloud VPC                                |
|                                                |
|  Linux Compute Cloud VM                        |
|  - unprivileged runtime account                |
|  - systemd-managed parent supervisor           |
|  - bounded POSIX worker child                  |
|  - Lockbox retrieval via VM service account    |
|            |                    |              |
|            | private TLS        | outbound HTTPS|
|            v                    v              |
|  Managed Service for PostgreSQL   model provider|
|  - queue / leases / run artifacts               |
|  - approvals / quotas / provider journal        |
|  - handoff journal                             |
+------------------------------------------------+
           |
           +--> Monium metrics, logs, alerts
           +--> Audit Trails -> Object Storage
\`\`\`

The VM should have no public IP by default. Use a VPC subnet and a NAT gateway for controlled outbound access where necessary; Yandex documents that a NAT gateway can provide internet access without assigning public IP addresses to VMs. Its public egress addresses are dynamic, so do not depend on them for allowlists requiring a fixed source IP. See [VPC gateways](https://yandex.cloud/ru/docs/vpc/concepts/gateways).

The PostgreSQL cluster should have no public endpoint for this topology. Permit database traffic only from the worker subnet/security group and administrative paths explicitly approved by the operator. Keep provider egress limited to HTTPS destinations actually needed by the selected provider and cloud APIs.

No public application API or end-user website is assumed: the repository currently has bounded issue intake and worker APIs, not a production-facing authenticated web control plane. Add API Gateway or an Application Load Balancer only after such an API is implemented, authenticated, rate-limited, and reviewed.

## 3. Yandex service mapping

| Need | Proposed service | Usage boundary |
|---|---|---|
| Worker host | Compute Cloud, Linux VM | Parent supervisor and bounded child processes. |
| Durable shared state | Managed Service for PostgreSQL | Queues, leases, approvals, quotas, journals, workflow state and artifacts. |
| Network isolation | VPC, subnet, security groups, NAT gateway | Private database connectivity and controlled outbound traffic. |
| Secrets | Lockbox | Provider API key and database credentials; runtime identity gets read access only to the exact secret it needs. |
| Runtime identity | IAM service account attached to VM | Short-lived cloud access; no static service-account key on disk. |
| Metrics and operational logs | Monium | VM, DB and application metrics, logs, dashboards and alerts. |
| Cloud control-plane audit | Audit Trails | Management events and explicitly enabled data events, exported to a protected Object Storage bucket or another approved destination. |
| Future image storage | Container Registry | Defer until a reproducible application image and pinned dependency manifest exist. |

A VM can use its attached service account and short-lived IAM tokens, avoiding a long-lived token stored on the VM. The VM supports one attached service account, so its permissions must be designed as the runtime identity—not as a general deployment administrator. **Important host boundary:** Yandex documents that every authenticated user/process inside a VM can access the metadata service and that access cannot be restricted per OS user. Therefore this must be a dedicated VM for trusted worker code only: no untrusted shell users, no generated-code execution, no shared multi-tenant workloads, no deployment-admin identity attached to the VM. Keep the attached service account limited to reading the exact Lockbox secret (and its KMS key only when needed); a process compromise on this VM can obtain the same identity. See [VM service accounts](https://yandex.cloud/ru/docs/compute/operations/vm-control/vm-connect-sa) and [VM metadata access](https://yandex.cloud/ru/docs/compute/concepts/metadata/accessing-metadata).

For Lockbox, the runtime service account should receive \`lockbox.payloadViewer\` on the specific secret only. If the secret uses a customer-managed KMS key, grant the documented encryption/decryption permission on that key as well. Do not grant the worker \`lockbox.admin\`, folder-wide editor, cloud-wide editor, or resource-creation permissions. Do not put secret values in Git, VM user-data, command-line arguments, logs, issue bodies, or CI artifacts. Pass only a secret ID/reference as non-secret bootstrap configuration, fetch the payload using the VM identity, and pass the two application values to the trusted process through a narrowly scoped in-memory bootstrap. The current child entry point expects \`OPENROUTER_API_KEY\` and \`WORKER_DATABASE_URL\`; the fixed child entry point now supports opt-in Lockbox mode. Set `FURNITUREPRO_YANDEX_LOCKBOX_SECRET_ID` and optionally `FURNITUREPRO_YANDEX_LOCKBOX_VERSION_ID`; it obtains the VM service-account token from the fixed metadata endpoint, then reads the fixed Lockbox payload endpoint over HTTPS. Only `OPENROUTER_API_KEY` and `WORKER_DATABASE_URL` text entries are accepted. Values remain in memory and are passed to the existing allowlisted child bootstrap; no environment file is written. When Lockbox mode is selected, direct secret environment variables are rejected and there is no fallback. Without a secret ID, the existing explicit local environment mode remains unchanged. This code has fake-transport unit tests only; validate it against a real non-production VM service account and Lockbox secret before relying on it. In staging and production, set `FURNITUREPRO_YANDEX_LOCKBOX_VERSION_ID` to the reviewed secret version and roll version changes through an explicit operator update. Omitting the version ID intentionally selects the current payload and should be reserved for development experiments where automatic version movement is acceptable.

Official references: [Lockbox access roles](https://yandex.cloud/ru/docs/lockbox/security/index), [getting a secret payload](https://yandex.cloud/ru/docs/lockbox/quickstart), [Compute Cloud VM and Lockbox](https://yandex.cloud/ru/docs/compute/operations/vm-create/create-with-lockbox-secret).

## 4. PostgreSQL and TLS requirements

The application already rejects PostgreSQL worker DSNs unless exactly one \`sslmode=verify-full\` parameter is present. Preserve this requirement in Yandex Cloud, including for traffic that stays inside a private VPC. Do not lower it to \`require\`, \`verify-ca\`, or plaintext.

Yandex Managed PostgreSQL publishes a Root CA certificate for clients. Install that CA in the libpq location used by the unprivileged worker account (or configure an explicit \`sslrootcert\` path) and verify that the actual cluster FQDN matches the server certificate. Use the cluster's documented read/write endpoint and connection parameters. See [Yandex PostgreSQL connection preparation](https://yandex.cloud/ru/docs/managed-postgresql/operations/connect/) and [client connection examples](https://yandex.cloud/ru/docs/managed-postgresql/operations/connect/clients).

Important distinction: a URL parser accepting \`sslmode=verify-full\` is not proof that a live TLS handshake succeeds. Before any worker is enabled, run an integration check against a real Yandex Managed PostgreSQL test cluster that proves: trusted CA, hostname verification, rejection of a wrong hostname/untrusted CA, successful connection to the write endpoint, and safe credential redaction. The current GitHub PostgreSQL matrix is not a substitute for this provider-specific check.

The repository uses one connection-factory identity across PostgreSQL worker adapters. A reviewed least-privilege database role/privilege matrix has not yet been implemented or verified. Do not use a PostgreSQL superuser or broad owner role for the worker. Complete the SQL inventory, define separate migration/operator/runtime identities, and add positive and negative privilege tests before staging or production use. Keep schema migrations an explicit operator step; worker startup must never auto-migrate the database.

Managed PostgreSQL supports automatic and manual backups and point-in-time recovery. Configure retention to match the project's agreed recovery objectives, and rehearse a restore into a separate cluster before storing important production state. A backup being enabled is not the same as a tested recovery process. See [Managed PostgreSQL backups and PITR](https://yandex.cloud/ru/docs/managed-postgresql/concepts/backup).

## 5. Supervised Lockbox launch path

The application-level integration is now available through
`orchestrator.worker_process_client.run_trusted_yandex_lockbox_postgresql_openrouter_child`.
The parent creates the normal immutable PostgreSQL `WorkerProcessSpec` with
the fixed references `OPENROUTER_API_KEY` and `WORKER_DATABASE_URL`, then
passes only the Lockbox resource IDs to the launcher:

```python
import os
from pathlib import Path

from orchestrator.worker_process_client import (
    run_trusted_yandex_lockbox_postgresql_openrouter_child,
)

result = run_trusted_yandex_lockbox_postgresql_openrouter_child(
    spec,
    os.environ["FURNITUREPRO_YANDEX_LOCKBOX_SECRET_ID"],
    lockbox_version_id=os.environ["FURNITUREPRO_YANDEX_LOCKBOX_VERSION_ID"],
    cwd=str(Path(__file__).resolve().parents[1]),
)
```

The example intentionally reads only resource references from the parent
environment. The launcher rejects any secret ID/version ID outside the
bounded resource-ID format and constructs a minimal environment containing
only those references plus Linux parent-lifecycle metadata. The parent does
not accept, log, serialize, or pass the provider key or PostgreSQL DSN. The
child fetches them after startup and validates the exact pinned `versionId`
before entering the existing trusted runtime. Do not set direct
`OPENROUTER_API_KEY` or `WORKER_DATABASE_URL` environment values in
Lockbox mode.

The helper is a code path, not proof of a cloud deployment. Its CI tests use
a fake launcher and fake HTTP transport. The first Yandex staging test must
run on a dedicated VM with no untrusted shell users or generated-code
execution, verify the attached service account's exact-secret permission,
fetch the pinned Lockbox version, connect to a test Managed PostgreSQL
cluster with `sslmode=verify-full`, and prove denied access fails closed.
Keep the worker disabled until those checks and the OS-level cgroup
containment test pass.

## 6. VM lifecycle and operating-system boundary

The proposed first VM is Linux, with a dedicated unprivileged OS user and a systemd unit controlling the parent supervisor. The service manager should own the complete process cgroup so that stopping or restarting the service terminates its worker descendants, including descendants that leave the original POSIX process group. The worker must not be able to write to cgroup control files, delegate a subtree, gain privileged capabilities, or create a separate service scope.

This is an infrastructure containment requirement, not a property already delivered by the application's POSIX process-group launcher. The repository explicitly documents that process groups do not contain arbitrary descendants after a supervisor crash. Validate the systemd/cgroup policy on the selected VM image with adversarial fork/setsid tests before enabling the service. Until that is done, keep the worker disabled.

The service should start only after all of the following are true:
- PostgreSQL connectivity and TLS verification succeed.
- All required migrations were applied by an operator and the migration ledger is verified.
- Database roles and grants pass the dedicated privilege tests.
- Lockbox access succeeds without writing secret material to persistent user-data or logs.
- The worker stop/restart procedure kills the complete service cgroup.
- Recovery tests prove leases are reclaimed safely and ambiguous provider calls are never automatically reissued.
- The operator can disable the unit and revoke the runtime service-account access quickly.

## 7. Observability and audit

Use Monium for resource/application metrics, structured logs, dashboards and alerting. Candidate alerts include worker process restarts, repeated child exits, oldest pending task age, repeated lease reclamation, blocked-task growth, unresolved provider attempts, database connection failures, database storage pressure, and backup/restore failures. Never log DSNs, passwords, API keys, raw Lockbox payloads, or full provider prompts/responses.

Use Audit Trails for cloud control-plane activity, including IAM/service-account and secret-access administration. Management events and data events are distinct; data-event collection is not enabled by default for every supported service and must be selected deliberately. Export audit records to a protected destination and restrict who can read or delete them.

Use [Monium](https://yandex.cloud/ru/docs/monium/) for new observability work. Yandex announced that new Cloud Logging connections stopped being available to new customers from October 22, 2026; its current documentation directs new users to Monium. See [migration from Cloud Logging to Monium](https://yandex.cloud/ru/docs/logging/migration-to-monium), [Monium alerting](https://yandex.cloud/ru/docs/monium/concepts/alerting), and [Audit Trails](https://yandex.cloud/ru/docs/audit-trails/concepts/).

## 8. Deployment phases and go/no-go gates

### Phase A — repository readiness (no cloud resources)
1. Finish current Worker child and PostgreSQL CI checks.
2. Complete the PostgreSQL runtime/operator/database-role privilege matrix.
3. Validate the implemented Lockbox bootstrap bridge against a non-production VM service account and secret; verify the exact-secret IAM grant, version pin/rotation procedure, denied-access behavior, and absence of secret material from logs and persistent storage.
4. Complete a project-wide Python dependency manifest and build packaging. The new PostgreSQL driver lock is intentionally limited to CPython 3.12 on Linux x86_64; it is not a full application lock or a multi-platform release manifest.
5. Add a deployment health/preflight command that checks configuration only and never starts a worker.
6. Add real PostgreSQL TLS/hostname tests and an OS-level service-cgroup containment test.


The PostgreSQL CI and a matching Linux x86_64 Python 3.12 staging VM can install the pinned driver set with:

```bash
python -m pip install --require-hashes --only-binary=:all: -r requirements-postgresql-py312-linux-x86_64.lock
```

This lock deliberately rejects source builds and verifies the SHA-256 of the supported wheels. It must not be used unchanged on another Python version, operating system, architecture, or libc target. The pinned `psycopg` and `psycopg-binary` artifacts currently have no PyPI provenance attestations; the pinned `typing-extensions` wheel does. An approved build/provenance process is still a supply-chain gate.

### Phase B — isolated Yandex Cloud development environment
1. The operator creates a separate non-production folder and confirms region availability, quotas, budget alerts and a maximum monthly spend.
2. Create VPC/subnet/security groups and controlled egress. Do not expose PostgreSQL publicly.
3. Create a small Linux VM and a non-production Managed PostgreSQL cluster.
4. Attach a dedicated runtime service account; grant read access only to the required Lockbox secret.
5. Store test credentials in Lockbox, install the Yandex PostgreSQL CA, and verify \`sslmode=verify-full\`.
6. Apply migrations manually to the test database, then run end-to-end worker, restart, lease recovery, backup/restore and audit checks.
7. Keep worker dispatch disabled until every test has a recorded pass and a human operator approves activation.

### Phase C — production, only after separate approval
Require a production-specific capacity/cost plan, availability design, database HA and restore objectives, reviewed IAM and database grants, incident/rollback procedures, monitored maintenance windows, security sign-off, and explicit approval to enable the service. Do not promote the development folder or its secrets into production by simply changing environment variables.

## 9. Current blockers — deployment is not ready

The following are known repository-level blockers, not Yandex Cloud configuration problems:

- \`runtime_ready\` intentionally remains false for PostgreSQL worker deployments.
- The trusted child path is opt-in and POSIX/Linux-oriented; it is not the default dispatcher.
- A real provider-call end-to-end test and production service controls remain outstanding.
- The least-privilege PostgreSQL role matrix and real-server privilege tests are not complete.
- The Lockbox-to-child code path is implemented and unit-tested with a fake HTTP transport, but real Yandex VM metadata, IAM permissions, KMS access (if used), secret rotation, and denied-access behavior have not been verified.
- There is no production deployment packaging workflow or Dockerfile. The PostgreSQL driver lock covers only CPython 3.12 Linux x86_64; it is not a complete project dependency lock. Its PyPI artifacts currently have no provenance attestations, so the recorded hashes verify downloaded bytes but do not establish trusted build provenance.
- Linux process-group supervision alone is not full descendant containment after parent failure.
- No Yandex Cloud resource IDs, billing limit, region, account permissions, or owner-approved production configuration have been supplied or verified.

Therefore: **do not create a cloud VM, database, network, secrets, or public endpoint yet; do not activate autonomous workers.** The next code work should close the repository-level blockers first. Actual resource creation requires a separate explicit provisioning decision because it can incur charges and change account resources.

## 10. Official Yandex Cloud references

- [Compute Cloud VMs](https://yandex.cloud/ru/docs/compute/concepts/vm)
- [VM service accounts](https://yandex.cloud/ru/docs/compute/operations/vm-control/vm-connect-sa)
- [VPC and NAT gateways](https://yandex.cloud/ru/docs/vpc/concepts/gateways)
- [Managed PostgreSQL connection and TLS](https://yandex.cloud/ru/docs/managed-postgresql/operations/connect/)
- [Managed PostgreSQL backup and PITR](https://yandex.cloud/ru/docs/managed-postgresql/concepts/backup)
- [Lockbox access roles](https://yandex.cloud/ru/docs/lockbox/security/index)
- [Monium](https://yandex.cloud/ru/docs/monium/)
- [Audit Trails](https://yandex.cloud/ru/docs/audit-trails/concepts/)
