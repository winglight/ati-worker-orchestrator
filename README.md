# ATI Worker Orchestrator

Generic, business-agnostic execution plane for ATI services. It owns Task,
Queue, Placement, Worker, Lease, ImageTemplate, ProviderContainer and an ordered
event stream. It does not know ML, Audit, Backtest, Simulation, Strategy, user,
tenant, credit or broker semantics.

The container must only be attached to an isolated internal network. It exposes
no host port and intentionally has no Cloud user authentication; callers are
trusted backend facades identified by `upstreamService`.

Vast.ai support uses its REST API and reads `VAST_API_KEY` only inside this
container. Provider credentials are never accepted in TaskSpec or returned by
the API.

Workload commands are supplied by separate verified images. The orchestrator
image does not contain `ati_ml_runner`, backtest engines, simulation engines, or
other business executors. The generic worker agent only injects the immutable
TaskSpec through `ATI_TASK_SPEC_JSON`, `ATI_INPUT_ARTIFACTS_JSON`, and
`ATI_OUTPUT_CONTRACT_JSON`, runs the verified image entrypoint, and validates
the returned artifact envelope.

Task, placement, worker, idempotency and ordered event state is durable in
SQLite/WAL. Task creation binds its idempotency key and appends its event in one
transaction; assignment/start/completion/cancellation persist their state and
ordered event atomically. Every assignment receives a persisted `leaseId` and
`leaseExpiresAt`. A container agent renews only the task IDs it is actually
running through the bidirectional `/v1/workers/{workerId}/stream` WebSocket;
registration, lease heartbeats, assignments, and cancellations share that one
long-lived connection. The agent never polls task lists or task detail. Expired
leases are requeued (within `maxAttempts`) or failed, their old completion
callback is rejected, and the stale worker is held `OFFLINE` until it connects
again. The same recovery runs once at orchestrator startup, so an
agent/container restart cannot leave a task permanently `RUNNING`.

`ORCHESTRATOR_LEASE_SECONDS` controls the lease duration (default 90 seconds,
minimum 15). It should remain comfortably above the worker heartbeat interval.

## Repository boundary

This is an independent Git repository. In the standard local workspace it is
a sibling of `cloud` and `ati-shared-sdk`:

```text
algo-trader-intelligence/
  ati-worker-orchestrator/
  ati-shared-sdk/
  cloud/
```

Cloud uses this sibling checkout directly from `../ati-worker-orchestrator`
and pins its expected commit in
`cloud/config/repositories/ati-worker-orchestrator.lock.json`. Cloud must not
contain another checkout, submodule, symlink, or source copy of this repository.
The local Compose stack builds only a dependency image from
`Dockerfile.local`, then mounts this repository read-only at runtime; current
source is neither copied into the Cloud repository nor baked into that image.
Release images remain a separate CI concern. Consumers pin a released commit
and validate the `/v1` contract before updating that pin.

## Development

```bash
python -m pip install -e '.[test]' ruff
python -m ruff check src tests
python -m pytest -q
```

No workload source directory is executed by the orchestrator process. Local
development workers are themselves containers and may mount the upstream
project read-only into their runtime container; changing mounted source does
not require rebuilding the dependency image.

Every worker must register a non-empty `imageTemplateIds` set. Placement
requires both the task's exact verified image template and its capability tags
to match, so sharing a generic tag such as `python` cannot route a task to a
different runtime container.

The orchestrator service itself follows the same local rule: its Python source
is read-only mounted into the service container. Rebuild `Dockerfile.local`
only when the Python base image or dependency set changes, never for an
ordinary source edit.

Vast container creation requires an `Idempotency-Key`. The reservation and its
stable provider ownership label are persisted before the paid provider call.
`POST /v1/providers/vast-ai/containers:reconcile` converges provider state,
records observed hourly rate/runtime and an explicitly estimated cost, recovers
an acknowledged create whose local final write failed, and surfaces owned but
untracked rentals as `ORPHANED`. It never destroys an orphan automatically.

## Installed ML workers (on-demand pairing)

`python -m worker_orchestrator.installation --source <creator-issued.json> --target <private-installation.json>` creates a new `0600` installation file. Run the verified ML container with `WORKER_RUNTIME_MODE=container`, `WORKER_CLOUD_GATEWAY_URL=https://<public-gateway>` and `WORKER_INSTALLATION_FILE=<mounted-private-file>`. On startup it makes one scoped registration request, then exposes an inbound status listener (`WORKER_LISTEN_PORT`, default 8121). Cloud management uses administrator identity for directory discovery and LAN pairing; Vast workers require their creator's explicit pairing and maintained HTTPS endpoint. No provider key is stored in this enrollment registry.

Status sockets exist only while a visible directory page subscribes. A signed short-lived status grant cannot activate execution. An explicit execution grant opens the existing outbound task control stream on demand; the idle connection is released after tasks finish. Task admission also requires the tenant/user pairing in `executionScope`. Worker liveness uses connection/deadline events; the application installs no periodic worker-state reaper. Existing task lease recovery remains separate.
