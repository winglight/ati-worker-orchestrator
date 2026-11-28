# ATI交易系统 · 任务执行与连接器

**支持有边界、可恢复的研究任务执行。**

[English](README.md) · [简体中文](README.zh-CN.md) · [ATI 产品网站](https://ati.broyustudio.com/) · [进入 Studio](https://ati-studio.broyustudio.com/) · [视频资源](https://ati.broyustudio.com/resources)

本项目提供通用任务分配、Worker、租约、有序事件和本地 Agent 连接器，帮助可靠执行已支持的工作。策略解释和研究决策由消费者负责。

## 关联项目

| 项目 | 职责 |
| --- | --- |
| [algo-trader](https://github.com/winglight/algo-trader) | 本地策略执行、API 和券商集成 |
| [ati-frontend](https://github.com/winglight/ati-frontend) | 浏览器控制台 |
| [ati-shared-sdk](https://github.com/winglight/ati-shared-sdk) | 策略语义、回放、风控和模型契约 |
| **[ati-worker-orchestrator](https://github.com/winglight/ati-worker-orchestrator)** | 任务执行基础设施与连接器，本仓库 |
| [安装器](https://github.com/winglight/algo-trader-ib) | 用户运行系统及已支持本地 Worker 的安装入口 |

## 架构

```mermaid
flowchart LR
    Caller[获授权的应用] --> Tasks[持久任务与资源分配]
    Tasks --> Worker[Worker 与租约]
    Worker --> Executor[支持的任务镜像]
    Executor --> Results[结果与有序事件]
    Results --> Caller
    Local[用户环境连接器] <--> Tasks
    Agent[用户自己的 AI Agent] <--> Local
```

Orchestrator 分配任务、跟踪执行，不生成策略信号、不持有交易账户，也不判断研究结果是否盈利。券商凭据留在交易环境；算力提供方凭据属于对应执行组件，不应放入普通任务输入和结果。

## 功能与边界

| 能力 | 本项目职责 | 边界 |
| --- | --- | --- |
| 任务生命周期 | 持久状态、幂等提交、租约、取消和有序事件 | 任务恢复后仍遵守调用方授权及预算 |
| 资源分配 | Worker 注册与支持的执行资源分配 | 必须有兼容任务镜像和 Worker 能力 |
| 本地连接器 | 将受支持的用户算力和 Agent 接入应用 | 部分任务仍依赖私有原生 Worker，独立公开发行尚未完成 |
| ML 策略 | 为已支持训练／推理任务提供执行基础设施 | 模型算法与策略语义由任务实现及 Shared SDK 负责 |
| 优化与 MCP | 执行获授权研究应用或 Agent 集成提交的任务 | Studio 负责研究规划和验证，本仓库不是 Studio 研究 MCP 服务端 |
| 期权 | 可为兼容的期权消费者提供通用任务设施 | **完整期权交易尚未全面测试**；任务可被调度不代表期权端到端执行已就绪 |

控制 API 面向隔离网络中的可信应用，不应作为无身份验证的公网入口。本地 Agent 连接本身不会授予券商写操作权限。

## 安装与开发

普通用户通过 [winglight/algo-trader-ib](https://github.com/winglight/algo-trader-ib) 一键安装完整 ATI 交易系统：

```bash
bash -c "$(curl -fsSL https://raw.githubusercontent.com/winglight/algo-trader-ib/main/scripts/install.sh)"
```

macOS、Linux 用户在系统终端执行；Windows 用户在 WSL 的 Linux 终端执行。单独安装本仓库不会安装完整交易系统、Studio 或其私有研究服务。源码公开准备期间，已有发行版和环境授权要求继续适用。

Python 3.11+ 开发检查：

```bash
python -m pip install -e ".[test]"
python -m pytest -q
```

部署方需提供合适的执行环境、任务镜像和最小范围凭据。不要公开注册文件、凭据或私有任务数据。

## 使用 ATI Studio 研究策略

[ATI Studio](https://ati.broyustudio.com/strategy-studio)将策略设计、Audit、实验、优化和证据评审组织在一起。其研究 MCP 让用户授权的 Agent 编排从想法到历史验证的受支持流程。已支持的自有 Agent／本地计算路径不消耗对应的平台 AI／计算 credits；托管资源与第三方费用分别计算。

| 官方教程 | 中文 | English |
| --- | --- | --- |
| Studio 入门 | [观看](https://www.youtube.com/watch?v=cq6NVFWaqf8) | [Watch](https://www.youtube.com/watch?v=D6GvucbvlsE) |
| MCP：从灵感到证据 | [观看](https://www.youtube.com/watch?v=Ymm1XCHkg1g) | [Watch](https://www.youtube.com/watch?v=BN75Ad_sccQ) |
| ATI × Kanban 自动化研究 | [观看](https://www.youtube.com/watch?v=JAnEObCZXHE) | [Watch](https://www.youtube.com/watch?v=3PCpORew5H0) |

上述视频来自[官网资源库](https://ati.broyustudio.com/resources)。**安装视频待录制，目前尚未发布。** 请使用文字安装说明，并查看[当前 Studio 套餐](https://ati.broyustudio.com/pricing)。

## 源码公开与商业授权

公开目标包括已审查的通用执行组件、本地连接器和 Agent 集成契约。Studio 私有研究控制面、提示词、业务配置及内部部署资料不在公开范围内。组件分离与发布审查仍在进行。

ATI 自有代码的发布政策为：个人使用本人资金和账户免费，包括交易获利；机构内部生产使用、对外商业服务、OEM／白标、嵌入和商业再分发需要单独书面授权。明确适用本许可的 ATI 自有代码遵循 [ATI Source Available License 1.0](LICENSE)，另有[中文说明](LICENSE.zh-CN.md)。这是带商用限制的**源码开放（source-available）**许可，不是 OSI 批准的开源许可证。完整许可证为正式依据，本文仅作摘要。第三方依赖、另行许可的组件和已授权历史版本继续适用各自条款。

Studio 订阅、软件商用许可和按量资源分别提供权益。商业授权和部署服务请联系[官方支持](https://ati.broyustudio.com/support)。用户策略和数据仍归用户。

## 后续开发计划

- [ ] 完成公共连接器与私有任务实现分离，以及干净源码安装验收。
- [ ] 改进能力发现、资源信息和兼容性诊断。
- [ ] 扩展断连、取消、Worker 重启和重复结果的恢复验证。
- [ ] 简化跨消费者的 Agent 注册、权限与执行控制。
- [ ] 扩展 ML／研究任务兼容范围，不将策略业务逻辑塞入调度器。
- [ ] 补充中英文集成示例和安装、升级视频。

以上为规划方向，不代表已完成或固定日期承诺。任务完成和历史验证不保证未来交易收益。


### 本地研究容器池（默认安装方案）

安装器运行一个持有云凭据的轻量协调 Connector，以及 **N 个研究执行容器**，
每个执行容器同时只运行一个任务。N 由当前会员授权和配置的 Docker 总 CPU/内存
预算共同决定；另有一个协调容器，因此总容器数为 N+1。
执行容器不挂载安装身份或 Docker socket，用户策略在私有目录降权执行，不能访问
仅 root 可读的共享任务队列。协调容器不加载用户策略代码。

`ATI_RESEARCH_EXECUTION_MODE=pool`、`ATI_RESEARCH_POOL_SIZE=N` 和
`ATI_RESEARCH_POOL_ROOT=/var/lib/ati-pool` 启用容器池。执行者入口为
`python -m worker_orchestrator.local_pool_executor --pool-root ...`。
Connector 的 `capacity` 命令只读查询会员额度，不注册组件、不领取任务。
安装/升级时调整实际执行容器数量；会员降级即时约束新任务领取，会员变更后需重跑
安装器更新物理容器数量。无须给应用容器授权管理 Docker。

只有存活的执行器计入本地容量。原子领取标记防止重复执行，每个任务 attempt 有独立
租约和结果；取消标记不会被同时到达的续期覆盖。执行器维护 root 控制、最长两秒
有效的本地租约镜像，监督进程消失时子进程 watchdog 仍会终止任务。
云端确认结果后才清理传输临时文件。执行器崩溃使任务明确失败，不自动重复计算；
协调器重启保留持久化 outbox。

### 兼容旧单容器内并发

未启用 pool 的直接 Connector 安装仍保留下列路径，默认多容器安装不使用这些槽位。

单个 RESEARCH Connector 在一个容器内管理独立任务进程，无需每个并发启动一个容器。
服务端按当前会员额度，对同一用户跨设备的有效研究租约执行原子准入；客户端上报的
容量不构成授权。旧服务端缺少并发握手时，新客户端仍按串行执行。

`ATI_RESEARCH_MAX_PARALLEL=auto` 按 CPU affinity/cgroup CPU 配额及物理/cgroup
内存较小值计算容量，保留 256 MiB；每任务预算由
`ATI_RESEARCH_MEMORY_PER_TASK_MB=1536` 控制，大数据任务应提高此值。
该预算用于准入估计，不是单进程内存保证，Docker 的 CPU/内存限制仍是整体硬上限。
容量至少为 1、最多为 32；显式设置正整数 MAX_PARALLEL 可进一步降低上限。
默认 2 CPU / 4 GiB 容器在会员允许时最多同时执行 2 个任务。
非 root 模式无法分配隔离 UID，保持串行。

各研究槽位使用不同非特权 UID，并有独立任务/attempt 目录、进程组和租约续期。
取消及租约失效只终止对应进程组；守护进程退出时清理全部任务后才释放槽位。
每组件文件锁防止同一安装重复领取，重复任务 ID 不重复启动。
会员额度降低时停止新增领取并等待已有任务结束或服务端撤销租约，完成结果分别持久化。
