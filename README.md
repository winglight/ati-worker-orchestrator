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

## Repository boundary

This is an independent Git repository. In the standard local workspace it is
a sibling of `cloud` and `ati-shared-sdk`:

```text
algo-trader-intelligence/
  ati-worker-orchestrator/
  ati-shared-sdk/
  cloud/
    packages/ati-worker-orchestrator -> ../../ati-worker-orchestrator
```

Cloud uses the sibling repository through its tracked `packages/` symlink for
local tooling and a Docker named build context for images. Orchestrator source
must not be copied into the Cloud repository. Consumers pin a released commit
and validate the `/v1` contract before updating that pin.

## Development

```bash
python -m pip install -e '.[test]' ruff
python -m ruff check src tests
python -m pytest -q
```
