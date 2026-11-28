# ATI Trading System · Worker Orchestrator

Product names: **ATI Trading System** (English) / **ATI交易系统** (Chinese). Cloud Studio is a separate product: ATI Strategy Studio / ATI策略研究. Local Runtime and SDK identify components.

**Execution infrastructure for bounded, recoverable research tasks.**

[English](README.md) · [简体中文](README.zh-CN.md) · [ATI Product](https://ati.broyustudio.com/) · [Studio](https://ati-studio.broyustudio.com/) · [Resources](https://ati.broyustudio.com/resources)

A generic execution plane for task placement, workers, leases, ordered events and local Agent connectors. It helps run supported work reliably; strategy interpretation and research decisions belong to its consumers.

## Related projects

| Project | Responsibility |
| --- | --- |
| [algo-trader](https://github.com/winglight/algo-trader) | Local strategy execution, APIs and broker integration |
| [ati-frontend](https://github.com/winglight/ati-frontend) | Browser console |
| [ati-shared-sdk](https://github.com/winglight/ati-shared-sdk) | Shared strategy semantics, replay, risk and model contracts |
| **[ati-worker-orchestrator](https://github.com/winglight/ati-worker-orchestrator)** | Task infrastructure and connectors; this repository |
| [Installer](https://github.com/winglight/algo-trader-ib) | User-facing runtime and supported local worker installation |

## Architecture

```mermaid
flowchart LR
    Caller[Authorized application] --> Tasks[Durable tasks and placement]
    Tasks --> Worker[Worker and lease]
    Worker --> Executor[Supported workload image]
    Executor --> Results[Results and ordered events]
    Results --> Caller
    Local[User environment connector] <--> Tasks
    Agent[User-provided AI Agent] <--> Local
```

The orchestrator schedules workload contracts and tracks execution. It does not generate strategy signals, own a brokerage account or decide whether a research result is profitable. Broker credentials stay within the trading environment; provider credentials belong to their configured execution component and must not enter ordinary task payloads or results.

## Capabilities and boundaries

| Capability | Role | Boundary |
| --- | --- | --- |
| Task lifecycle | Durable state, idempotent task submission, leases, cancellation and ordered events | A recovered task still follows the caller's authorization and budget |
| Placement | Worker registration and supported execution-resource placement | Requires a compatible workload image and worker capability |
| Local connectors | Connect supported user compute and Agent execution to the application | Some current workloads still depend on private native worker components; standalone public distribution is not complete |
| ML strategies | Infrastructure for supported training / inference workloads | Model algorithms and strategy semantics are owned by the workload and Shared SDK |
| Optimization and MCP | Execute tasks requested by an authorized research application or Agent integration | Studio owns research planning and validation; this project is not the Studio research MCP server |
| Options | Generic task infrastructure can serve a compatible options consumer | **Complete options trading has not been fully tested**; no claim of end-to-end options execution support follows from scheduling a task |

The control API is for trusted applications on an isolated network and must not be exposed as a public, unauthenticated endpoint. A local Agent connection does not grant broker mutation rights.

## Getting started

End users can install the complete ATI trading system through [winglight/algo-trader-ib](https://github.com/winglight/algo-trader-ib):

```bash
bash -c "$(curl -fsSL https://raw.githubusercontent.com/winglight/algo-trader-ib/main/scripts/install.sh)"
```

Run it in a macOS or Linux terminal, or a WSL Linux terminal on Windows. Installing this repository alone does not install the trading application, Studio or its private research services. Existing release / environment authorization requirements still apply during source-publication preparation.

Python 3.11+ developer checks:

```bash
python -m pip install -e ".[test]"
python -m pytest -q
```

Deployment must supply an appropriate execution environment, workload images and narrowly scoped credentials. Never publish enrollment files, credentials or private task data.

## Research with ATI Studio

[ATI Studio](https://ati.broyustudio.com/strategy-studio) combines strategy design, Audit, experiments, optimization and evidence review. Its research MCP integration lets a user-authorized Agent coordinate supported work from an idea to historical validation. Supported self-provided Agent / local-compute paths avoid the corresponding platform AI / compute credits; hosted resources and third-party fees remain separate.

| Official tutorial | English | 简体中文 |
| --- | --- | --- |
| Studio introduction | [Watch](https://www.youtube.com/watch?v=D6GvucbvlsE) | [观看](https://www.youtube.com/watch?v=cq6NVFWaqf8) |
| MCP: ideas to evidence | [Watch](https://www.youtube.com/watch?v=BN75Ad_sccQ) | [观看](https://www.youtube.com/watch?v=Ymm1XCHkg1g) |
| ATI × Kanban research workflow | [Watch](https://www.youtube.com/watch?v=3PCpORew5H0) | [观看](https://www.youtube.com/watch?v=JAnEObCZXHE) |

The [official resource library](https://ati.broyustudio.com/resources) publishes these videos. **Installation recordings are planned and not yet available.** Refer to the written installation guide and [current Studio plans](https://ati.broyustudio.com/pricing).

## Source availability and commercial authorization

The public-source target covers reviewed generic execution components and local connector / Agent integration contracts. Studio's private research control plane, prompts, business configuration and internal deployment material are outside that scope. Component separation and publication review are still in progress.

ATI's own-code release policy permits free personal use with one's own funds / accounts, including trading profits. Institutional production use and external commercial services, OEM / white-label use, embedding and commercial redistribution require separate written authorization. ATI-owned code offered under this license is governed by the [ATI Source Available License 1.0](LICENSE), with a [Chinese explanation](LICENSE.zh-CN.md). This is **source-available** with commercial-use restrictions, not an OSI-approved open source license. The complete license controls; this README is a summary. Dependencies, separately licensed components and previously licensed versions retain their terms.

Studio subscriptions, software commercial licenses and metered resources are separate. Contact [official support](https://ati.broyustudio.com/support) for licensing and deployment services. User strategies and data remain the user's assets.

## Roadmap

- [ ] Finish public connector / private workload separation and clean-source installation validation.
- [ ] Improve capability discovery, resource reporting and compatibility diagnostics.
- [ ] Expand tested recovery paths for disconnections, cancellation, worker restarts and duplicate results.
- [ ] Simplify scoped Agent enrollment and execution controls across supported consumers.
- [ ] Extend ML / research workload compatibility without embedding strategy business logic in the scheduler.
- [ ] Publish bilingual integration examples and installation / upgrade videos.

These are planned directions, not completed features or dated commitments. Task completion and historical validation do not guarantee future trading performance.


### Local research container pool (default installer)

The installer now runs one lightweight credential-owning Connector and **N
research-executor containers**, each executing at most one task. N is the smaller
of the current membership grant and the configured total Docker CPU/memory
budget. There is one additional coordination container, so total containers are
N + 1. No executor receives the installation identity or Docker socket; its
native subprocess has a private workspace and no access to the root-only spool.
The coordinator never loads user strategy code in pool mode.

`ATI_RESEARCH_EXECUTION_MODE=pool`, `ATI_RESEARCH_POOL_SIZE=N` and
`ATI_RESEARCH_POOL_ROOT=/var/lib/ati-pool` select the protocol. The executor entry
point is `python -m worker_orchestrator.local_pool_executor --pool-root ...`.
`local_connector capacity` makes an authenticated, read-only membership query;
it does not register components or claim tasks. Install/upgrade reconciles the
physical container count. Membership reductions are enforced on every claim
immediately; rerun the installer to resize containers after a plan change.

Only live executor heartbeats contribute local capacity. Atomic claim markers
prevent duplicate execution. Each task attempt has a separate lease and receipt.
Cancellation is irreversible for that attempt, independent of concurrent lease
renewals. The executor mirrors a root-owned local lease with a two-second upper
bound, so the child watchdog also fences work when its supervisor disappears.
Completed transport scratch is removed only after Cloud acknowledges the result.
A crashed executor causes a technical task failure, not automatic duplicate
computation. Restart retains the coordinator's durable outbox.

### Legacy in-container research concurrency

Direct Connector installations without pool mode retain this compatible path;
the standard multi-container installer does not use these per-container slots.

A single RESEARCH Connector can supervise multiple independent task processes.
The server authorizes the effective concurrency from the current membership and
atomically limits all active research leases for the user across devices. The
Connector never treats its advertised capacity as an entitlement. Older servers
without the concurrency handshake retain serial execution.

`ATI_RESEARCH_MAX_PARALLEL=auto` uses CPU affinity/cgroup CPU quota and the smaller
of physical/cgroup memory, reserving 256 MiB for the Connector. Each task budgets
`ATI_RESEARCH_MEMORY_PER_TASK_MB=1536` by default; raise this for large datasets.
This budget is admission control, not a per-process memory guarantee. The Docker
memory/CPU limits remain the hard aggregate ceiling. Capacity is at least one
and at most 32; an explicit positive MAX_PARALLEL further lowers the ceiling.
The standard 2 CPU / 4 GiB container allows up to two tasks if membership allows.
Non-root execution remains serial because it cannot isolate task UIDs.

Each research slot uses a different unprivileged UID, a task/attempt directory,
independent process group and lease renewer. Cancel/lease loss stops only that
process group; daemon shutdown stops all groups before freeing slots. A component
file lock prevents duplicate claim loops for the same installation, and repeated
claim deliveries never launch an already active task ID again. Membership
reductions stop new admissions until existing work drains (or the server revokes
its lease); completed results retain independent durable outbox receipts.
