# rocketmq-runtime

[![Crates.io](https://img.shields.io/crates/v/rocketmq-runtime.svg)](https://crates.io/crates/rocketmq-runtime)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](../LICENSE-APACHE)

`rocketmq-runtime` 是 [rocketmq-rust](https://github.com/mxsm/rocketmq-rust)
工作区共享的运行时基座。它基于 Tokio 提供运行时所有权、受跟踪的服务与操作任务、
周期调度、有界阻塞执行、资源预算、元数据持久化和关闭诊断。

[English](README.md)

[未发布的 API 迁移与契约修正说明](MIGRATION.md)

## 功能开关

默认启用的 `config-file` feature 提供 `common::parse_config_file`，包含文件配置解析和
安全的配置错误诊断。只需要运行时服务的消费者可以关闭默认 feature，以移除 `config`
依赖及其格式解析器。已经关闭默认 feature 且使用该模块的消费者，需要显式启用
`config-file`。

根工作区关闭 Runtime 的默认 feature。Broker、NameServer 和 Controller 显式启用
`config-file`，保留配置加载和错误诊断功能；支持的配置格式不变。

## 运行时模型

生产应用入口拥有 `RuntimeOwner`。库接收 `ChildServiceContext` 或更窄的能力对象，
例如 `TaskSpawner`，不自行查找或构建独立运行时。通过这些能力提交的任务属于
任务所有权树，并在关闭期间受到跟踪。资源预算树单独核算显式申请的资源。

![rocketmq-runtime 架构](../resources/rocketmq-runtime-architecture.svg)

动态架构图展示一个 `RuntimeOwner` 持有的各个部分，以及工作如何提交给它；
下方流程图展开任务所有权树的细节。

```mermaid
flowchart TD
    Entry["应用入口"] --> Owner["RuntimeOwner"]
    Owner --> Root["RootServiceContext<br/>根 TaskGroup"]
    Root --> A["ChildServiceContext A<br/>组件 TaskGroup A"]
    Root --> B["ChildServiceContext B<br/>兄弟组件 TaskGroup B"]
    A --> A1["ChildServiceContext A.1<br/>子组件 TaskGroup"]
    A1 --> A2["ChildServiceContext A.1.1<br/>更深一层的子组件 TaskGroup"]
    A1 --> Tasks["服务与工作任务<br/>TaskKind 为任务分类"]
    A1 --> Operations["操作任务<br/>仍属同一组件 TaskGroup"]
    A1 --> Scheduled["ScheduledTaskGroup<br/>子 TaskGroup"]
    Scheduled --> Driver["ScheduledDriver 任务"]
    Scheduled --> Runs["ScheduledRun 任务"]
    Root -.-> Blocking["共享阻塞通道<br/>独立任务注册表"]
    A1 -.->|按组件作用域准入| Blocking
    Owner -.-> Resources["RuntimeResources<br/>独立的资源预算树"]
```

实线表示上下文及任务组的所有权路径；虚线表示任务组树之外的共享能力。

每次调用 `component(...)` 都会创建子 `TaskGroup`，并返回可继续创建同类子组件的
`ChildServiceContext`；A、A.1 和 A.1.1 展示了这种递归关系。一个组既可以拥有子组，
也可以直接拥有任务。`TaskKind` 只对任务分类，不构成新的树层级。
`OperationContext` 为原组件组中的任务增加取消信号和截止时间；
`scheduled_tasks(...)` 为受跟踪的驱动任务及执行任务创建子组。阻塞通道共享进程级
容量，并有独立的任务注册表；组件作用域控制准入。关闭与诊断会统计所属子树。
`RuntimeContext` 是借用现有 Tokio 运行时的迁移与测试工具。

## 核心架构

各状态的所有者、私有实现边界和完成语义见
[架构与契约说明](ARCHITECTURE-zh_cn.md)。

| 类型 | 职责 |
| --- | --- |
| `RuntimeConfig` | 配置工作线程数、受管阻塞容量、线程名与栈大小、keep-alive、兜底关闭超时、IO/time 驱动、可选的调度器事件间隔（未设置时为 Tokio 默认值 61）和各阻塞通道的策略。 |
| `RuntimeOwner` / `RuntimeOwnerPlan` | 校验配置，构建并拥有 Tokio 多线程运行时，提供根上下文并协调关闭。 |
| `RootServiceContext` | 不可克隆且没有公开构造函数的根上下文；派生组件上下文，提供共享资源与诊断。 |
| `ChildServiceContext` / `TaskSpawner` | 组件拥有任务所需的能力。任务提交器提供任务提交和取消信号访问能力，不暴露原始运行时。 |
| `TaskGroup` / `OperationContext` | 跟踪组件任务，提供操作级取消、截止时间和有界等待；操作不会创建新的任务组。 |
| `ScheduledTaskGroup` | 按明确的重叠执行策略运行周期任务并记录调度指标；它是唯一的调度器。 |
| `ServiceManager` / `ServiceTask` | 以所属任务组的服务任务运行由唤醒驱动的服务循环，关闭受截止时间约束。 |
| `BlockingExecutor` | 通过有界通道接收短时阻塞工作，并保留其容量，直到闭包实际退出。 |
| `RuntimeResources` / `ResourceBudget` | 共享进程预算，派生组件级数量、保留字节数和可选速率限制。 |
| `ResourcePermit` / `BudgetedQueue` | 通过 RAII 在排队或执行中的工作之间携带资源配额，并应用明确的过载策略。 |
| `MetadataIoActor` | 拥有有界元数据快照，合并排队中的代次，并报告持久化完成结果。 |
| `ServiceLifecycle` / `ShutdownDeadline` | 协调就绪、存活、关闭请求和共享的绝对关闭截止时间。 |
| `ShutdownReport` | 提供任务完成、取消、中止、失败、panic、超时和剩余工作的可序列化证据。 |
| `RuntimeDiagnosticsSnapshot` / `RuntimeDiagnosticsViewV1` | 提供运行时内部详情，以及有界、脱敏的运维视图。 |

`RuntimeHandle` 是内部实现类型，不是公开接入入口。
常用所有权类型也可通过 `rocketmq_runtime::prelude` 导入。

对于自行拥有运行时的服务，推荐路径只在 `rocketmq_runtime::prelude` 上文档化一次，
并以会真实运行的测试示例给出：拥有运行时、从密封根派生唯一组件上下文、注册服务、
注册有界周期任务而不是自己驱动裸循环，最后在关闭预算内排空收尾 I/O 并读取关闭报告。
`RuntimeContext` 是迁移与测试夹具，不是生产入口。

## 运行时所有权与快速开始

默认配置使用 `RuntimeOwner::new()?`。命名或自定义配置使用
`RuntimeOwner::plan(config)?.build()?`。规划阶段仅校验配置，不探测系统资源或启动 Tokio；
构建阶段执行内存限制探测和运行时创建。

以下有限执行示例注册一个服务后，立即验证其协作式关闭流程：

```rust
use rocketmq_runtime::{RuntimeConfig, RuntimeOwner};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let owner = RuntimeOwner::plan(RuntimeConfig::broker_default())?.build()?;
    let broker = owner.root_context().component("broker");
    let cancellation = broker.task_group().cancellation_token();

    broker.spawn_service("heartbeat", async move {
        cancellation.cancelled().await;
        // Finish any ordered asynchronous cleanup here.
    })?;

    let report = owner.shutdown_runtime_blocking()?;
    assert!(report.is_healthy(), "{}", report.to_json());
    Ok(())
}
```

实际应用入口通过 `owner.block_on(...)` 执行启动和服务 Future，随后在异步上下文之外
消费 owner 并关闭运行时。与 `ServiceLifecycle` 和共享关闭截止时间的集成方式可参考
[Broker 入口](../rocketmq-broker/src/bin/broker_bootstrap_server.rs)。

错误通道进行了明确区分：

- `RuntimeContractViolation` 表示调用方配置无效或不变量被违反，包括 `plan()` 返回的错误。
- `RuntimeResult<T>` 使用 `RuntimeError` 表示运行故障，例如运行时构建、I/O、容量或超时错误。
  应按 `RuntimeError::kind()` 分支，而不是按操作标签推断：向正在关闭的所有者提交返回
  `RuntimeErrorKind::Closed`，向已毒化的任务组提交返回 `RuntimeErrorKind::Poisoned`。
- `ScheduledTaskRegistrationStatus::AlreadyPresent`、`BudgetRejection` 和元数据目标冲突
  等正常结果有各自的类型。

`RuntimeOperation` 标识失败的操作。其具名变体是本 crate 自身执行的操作；基于运行时构建的
crate 使用常量形式的 `RuntimeOperation::external("initialize-broker")` 标注自身失败，
而不是在此添加变体。`RuntimeOperation` 与 `RuntimeContractPolicy` 均为 non-exhaustive，
crate 之外的 `match` 需要通配分支。

`RuntimeContractViolation` 不会自动转换为 `RuntimeError`。
示例使用能够接收两者的应用层错误类型；应用也可以定义明确的启动错误枚举。

`RuntimeConfig::for_parallelism` 根据传入的 CPU 并行度派生工作线程数和阻塞通道限制。
默认使用 `std::thread::available_parallelism()`，探测失败时回退到四个工作线程。
`with_max_blocking_threads` 校验覆盖值，并限制各通道的并发上限。

仅在已运行于 Tokio 内的迁移或测试环境中使用 `RuntimeContext::try_from_current`。
它关闭已登记的 RocketMQ 工作，但不拥有或关闭宿主运行时。其资源预算是宽松的测试预算，
不会执行生产环境的内存探测流程。

## 任务作用域与取消

通过 `component(...)` 创建长期组件作用域。如需在关闭或中毒状态下获得创建错误，使用
`ChildServiceContext::try_component(...)`；当父级不再接收子组时，`component(...)`
返回已关闭的作用域。每个所有者首次出现这种情况时输出一次告警，每次都会计入
`TaskGroup::event_counts()`；若所有者的关闭报告尚在汇总，还会在报告中注明。
动态名称通过 `ScopeId::try_new` 校验；字符串字面量支持静态名称转换。

克隆上下文或任务组会共享同一所有者和取消令牌。创建子组则获得独立的取消范围：父级取消
向下传播，子级取消不影响父级或兄弟组件。丢弃上下文句柄不是优雅关闭协议；活动任务可能
继续持有其任务组。

| 提交 API | 取消行为 |
| --- | --- |
| `spawn` / `spawn_service` | 跟踪 Future；服务需要自行观察取消信号并按顺序完成清理。 |
| `spawn_cancellable_service` | 所有者取消时丢弃服务 Future；适用于可以安全地立即取消 Future 的场景。 |
| `spawn_operation` | 任务归属固定组件所有者，同时观察所有者取消以及操作自身的取消和截止时间。 |
| `spawn_draining_operation` | 已接收工作可在所有者取消后继续执行，但仍受操作取消、截止时间和任务组关闭约束。 |
| `spawn_with_handle` | 返回指定任务的 join handle，同时保留任务组跟踪。 |

有界请求或可重启工作使用 `OperationContext`，无需为每次操作创建组件组。
`close_admission()` 停止接收新的操作任务；`wait()` 等待直到没有活动的操作任务且所有者已结算它们；
`cancel_and_wait()` 还会请求取消。等待时必须传入操作最初绑定的组件所有者，
未完成工作会在等待截止时间到达后被中止。`wait(timeout)` 与 `cancel_and_wait(timeout)`
随后最多再用一秒确认被中止的 Future 已被丢弃，因此可能在 `timeout` 之后最多一秒才返回。
`wait_until(deadline)` 与 `cancel_and_wait_until(deadline)` 不在传入的
`ShutdownDeadline` 之后增加等待额度：它们发出中止请求后返回，仍在丢弃中的任务由所有者的关闭报告统计。
操作只统计活动任务数，任务本身在所有者的注册表中按操作打标，因此空闲操作只占几百字节。

使用 `wait_with_policy(owner, OperationWaitPolicy::new(graceful, confirmation))`
关闭准入并区分 `Completed`、`AbortConfirmed` 和 `Unconfirmed { remaining_tasks }`。
两个参数均为绝对截止时间，确认截止时间同时限制宽限阶段。需要协作取消时先调用 `cancel()`。
旧接口的布尔值 `false` 不能确认析构完成。运行时饥饿或阻塞析构会延迟定时器轮询，
这些 API 不承诺严格的墙钟返回上限。

`TaskGroup::cancel()` 只广播取消信号。
使用 `shutdown(...)` 或 `shutdown_until(...)` 关闭任务接收并等待关闭报告。

### TaskGroup 不变量

| 状态 | 含义 |
| --- | --- |
| `Open` | 可以登记新任务和子组。 |
| `Closing` | 关闭已封闭准入，取消信号尚未到达每个任务。 |
| `Closed` | 准入已封闭且取消信号已广播，所属工作正在排空。 |
| `ShutdownCompleted` | 关闭报告已缓存供重复调用使用，但报告不一定健康。 |
| `Poisoned` | 任务组开放期间发生受跟踪任务 panic，后续登记被拒绝。 |

关闭按 `Closing`、`Closed`、`ShutdownCompleted` 的顺序推进。正在关闭的任务组一旦取消令牌
被取消就报告 `Closed`，因此被关闭唤醒的任务即使运行在其他工作线程上，看到的也已经是
`Closed`。毒化保持 fail-stop：状态转换时输出一次带任务组路径的日志，
并计入 `TaskGroup::event_counts()`。

任务元数据在提交锁内登记，提交锁将登记与关闭状态转换串行化；释放提交锁之后才把任务
交给 Tokio。锁内取得的 tracker 令牌让关闭一直等到该任务结束，句柄安装之前到达的中止
请求也会被执行。任务名称是 `TaskName`：`&'static str` 不分配内存，`String` 与
`Arc<str>` 原样保存。[子组注册表](src/task_group/registry.rs) 按 `TaskGroupId`
保存弱引用；最后一个任务组引用释放后，子组会注销。任务组 id 在进程内唯一，跨 owner
也不重复。名称只是标签，多个组可以同名而不共享身份。

## 周期任务

`ScheduledTaskGroup` 是唯一的调度器。通过 `context.scheduled_tasks("maintenance")` 派生，
或用 `ScheduledTaskGroup::new(group)` 包装已有任务组，然后登记工作：

| 工作类型 | 入口 | 所有权 |
| --- | --- | --- |
| 周期维护 | `schedule(config, policy, task)` | `task` 是返回 Future 的 `FnMut`；驱动及其执行任务归属于该任务组。 |
| 属于操作的周期维护 | `schedule_operation(&operation, config, policy, task)` | 同 `schedule`，并在操作取消或到达截止时间时停止。 |
| 可自行结束的固定延迟工作 | `schedule_controlled(config, task)` | 某次执行返回 `ScheduledTaskControl::Stop` 时结束调度，并计为一次完成的执行。 |

时间模式只由配置决定，策略必须与之相符：

| 配置 | 时间语义 | 策略 |
| --- | --- | --- |
| `ScheduledTaskConfig::fixed_delay(name, period)` | 执行完成后再等待 `period`。 | `ScheduledExecutionPolicy::serial(..)` |
| `ScheduledTaskConfig::fixed_rate_no_overlap(name, period)` | 每 `period` 触发一次，执行从不重叠。 | `ScheduledExecutionPolicy::serial(..)` |
| `ScheduledTaskConfig::fixed_rate(name, period)` | 每 `period` 触发一次，最多 `n` 次执行重叠。 | `ScheduledExecutionPolicy::bounded(n, ..)` |

零周期或与配置矛盾的策略会以 unsupported 错误拒绝。
`ScheduledExecutionPolicy::default()` 同一时刻只允许一次执行，执行期间到达的触发被跳过。

固定频率调度按绝对时刻触发。触发时若所有执行槽都被占用，由漏触发策略决定：`Skip` 丢弃，
`CoalesceLatest` 保留一次待执行，`BoundedCatchUp(n)` 最多保留 `n` 次。漂移指标记录每次
触发的延迟。

- `with_initial_delay(delay)` 设置首次执行前的延迟；默认为零，允许首次立即执行。
- `max_run_time` 通过超时后丢弃 Future 限制单次执行；外部副作用仍需适当的取消协议。
- 同名登记返回 `AlreadyPresent`，不会替换已有驱动或指标。
  `clear_completed()` 仅在调度器任务组没有活动任务时清空登记。
- 驱动和执行任务归属于调度器的任务组。普通执行可在关闭期间完成；
  属于操作的登记还会观察操作自身的取消和截止时间。

快照记录活动执行数、完成次数、跳过次数、重叠次数、失败次数、漂移和耗时。
通过 `shutdown(timeout)`、`shutdown_until(deadline)` 或所属任务组关闭调度器。

## 阻塞工作

使用 `ChildServiceContext` 提供的执行器：

| 访问方法 | 通道 | 典型工作 |
| --- | --- | --- |
| `storage_io()` | `StorageIo` | 短时存储和文件系统操作。 |
| `metadata_io()` | `MetadataIo` | 元数据持久化。 |
| `cpu_crypto()` | `CpuCrypto` | 有界 CPU 或密码学计算。 |
| `consume_listener()` | `ConsumeListener` | 用户的消费监听器，可能在整个消费超时内阻塞。 |

同一运行时所有者的受管通道共享全局准入预算，上限为
`RuntimeConfig::max_blocking_threads`。每个通道还有独立的并发上限和队列限制。
空闲容量可以借用；当某通道有等待者时，其预留容量会受到保护，不再借给新的借用者。
克隆执行器或派生上下文共享已有容量，不会创建另一个线程池。

`ConsumeListener` 不在这份预算之内。它有独立的容量（`BlockingLanePolicies::consume_listener`，
默认 64，与 CPU 数无关），队列可容纳 1,024 个调用、最多等待 15 分钟；对正在运行的监听器，
调用方最多等待一天。因此慢监听器不会占用存储或元数据 I/O 所依赖的槽位，这些通道也不会挤占监听器。

监听器调用运行在根上下文持有的常驻线程上，而不是 Tokio 的阻塞线程池。一次调用只需入队一次，
有空闲线程时再唤醒一次，不登记任务表，也不分配任务名。线程按需创建，最多到该通道的容量，
空闲超过 `RuntimeConfig::thread_keep_alive` 后退出；每个线程都进入所属运行时的上下文。
线程处理完手头的调用后，先用 20 微秒查找下一个调用，再进入休眠，因为重新唤醒线程的开销比
执行一个简短的监听器还大。同一时刻最多一个线程这样做；调用不频繁时，该通道会停止查找。
诊断信息对该通道只计数排队、运行和拒绝的调用，不逐个列出。排队中被取消的调用不会运行，
但在线程取到它之前仍占一个队列位置。所有者关闭时先停止任务树，再关闭这些线程：仍在排队的调用失败，正在运行的监听器
等待到关闭截止时间，届时仍未结束的计入 `blocking_still_running`。

同一通道的等待者按到达顺序获准，新提交不会越过本通道已排队的等待者。释放的槽位直接
交给能够使用它的等待者，只唤醒这一个等待者；仍低于预留容量的通道优先。Tokio 阻塞线程池
的线程数为 `RuntimeConfig::tokio_blocking_threads()`：受管容量，再加
`max(2, 受管容量 / 8)` 的余量，使直接调用的 `spawn_blocking`、DNS 解析和 `tokio::fs`
不会占用已准入工作所依赖的线程。Tokio 按需创建这些线程。

`max_queue_depth` 在准入队列已满时拒绝提交。`queue_timeout` 限制等待执行容量的时间；
`task_timeout` 限制准入后调用方的等待时间。`spawn_until` 和 `spawn_io_until`
还通过同一个绝对截止时间约束两个阶段。这些方法需要活动的 Tokio 上下文，
应从所属运行时的任务中调用。

超时或取消不会停止已经运行的阻塞闭包。闭包保留准入配额，直到实际退出；
闭包内部的完成守卫在退出时移除任务记录，没有独立的回收任务。
取消排队中的提交会移除排队记录；放弃等待已经运行的提交后，任务以
`TimedOutStillRunning` 状态保留至完成。参见[执行器实现](src/blocking/executor.rs)。

`BlockingKind::LongRunning` 会被拒绝。长期阻塞循环需要专用操作系统线程或领域服务作为
所有者，并提供停止和等待退出协议。`BlockingExecutor::new(policy, owner_group)`
为测试和适配场景创建隔离的执行器：它拥有独立于受管根通道及其诊断的预算和任务表。
执行器会登记到该任务组所在的树，因此它仍在运行的闭包会计入该树所有者关闭报告中的
`blocking_still_running`。

优先使用明确的 `new_isolated` 构造器；`new` 作为兼容包装调用它。
通过 `stop_admission()` 和 `shutdown_until(deadline)` 关闭并等待该执行器及其克隆。
排队提交会收到关闭错误；报告区分已完成关闭与仍被持有的提交或闭包，未完成时可以再次等待。
这不会关闭传入的任务组或同组其他执行器。受管通道拒绝这两个方法，其关闭由服务上下文负责。

## 资源预算与队列

`RuntimeOwner` 拥有 `RuntimeResources`，子上下文共享其进程预算。
通过 `context.process_budget().child(...)` 派生更窄的限制。
需要共享进程上限时，不要让每个组件各自创建独立的 `ResourceBudgetTree`。

所有者从 `ROCKETMQ_PROCESS_MEMORY_LIMIT_BYTES`、进程自身的 cgroup 归属或宿主物理内存
探测内存限制。在 Linux 上会读取 `/proc/self/cgroup` 与 `/proc/self/mountinfo`，
沿归属路径取最小的有限硬上限，并忽略 cgroup v2 的 `max` 与 cgroup v1 的无限标记。
探测到的限制与可计费额度是两个不同的数字：`RuntimeOwnerPlan::with_memory_policy`
从有效限制推导托管额度，可取整个限制（默认）、显式字节数，或带预留余量的受限比例。
也可以通过 `RuntimeOwnerPlan::with_memory_limit` 提供显式 `ProcessMemoryLimit`。
这些限制只核算通过预算 API 接收的资源，不会自动限制所有进程内存分配或常驻内存使用量，
进程不可见的约束也不会被探测到。

`ResourceBudget` 沿祖先链检查数量、保留字节数和可选速率限制。数量与字节容量通过原子
操作预留；在后续层级失败的请求会回滚已预留的层级，因此任何层级都不会超过上限，只有配置了
速率限制的层级才加锁。接近容量时，与回滚竞争的请求可能被拒绝，尽管容量随即归还。
`ResourcePermit` 保留数量与字节配额，直到被丢弃。
`BudgetClass::Control` 可以使用配置的控制类预留容量，数据类工作不能占用该预留容量。
同一树中的配额重绑定在组件间转移所有权时保留公共祖先的核算。

`ResourcePermit::try_resize(bytes)` 只调整字节配额。增长时逐层预留差额，拒绝时回滚，
不额外消耗数量或速率令牌。动态预算关闭后仍可缩小配额；应先释放被移除的数据，再缩小计费。
增长检查当前预算的动态准入门，包括重绑定后的新预算。

`BudgetedQueue` 支持 `Reject`、`WaitUntilDeadline`、`CoalesceLatest`、
`DropStale` 和 `CloseSlowConsumer`。应根据工作能否等待、替换或丢弃选择策略。
`push_until` 仅在 `WaitUntilDeadline` 策略下等待容量，并在拒绝结果中保留原始条目。

出队 API 决定配额核算的生命周期：

- `try_pop()` / `recv()` 返回条目，并在出队时释放配额。
- `try_pop_budgeted()` / `recv_budgeted()` 返回 `BudgetedItem`，在处理期间保留配额。
  `into_parts()` 显式转移配额；`into_item()` 释放配额。

祖先限制、控制类预留、过载处理和配额转移示例见
[资源预算测试](tests/resource_budget_tree.rs)。

## 元数据持久化

通过 `MetadataIoConfig::default().into_plan()?.start(&context)?` 启动 actor。
它拥有受跟踪的协调任务，并使用上下文共享的 `MetadataIo` 阻塞通道。
通过 `max_pending_operations` 和 `max_pending_bytes` 配置 actor 的准入限制；
通过 `RuntimeConfig::blocking_lane_policies.metadata_io` 配置受管通道。
actor 的兼容 `blocking_*` 配置不会替换共享通道策略。

actor 默认一次只写一个资源，因此一次缓慢写入会延迟其他资源。
`MetadataIoPlan::with_max_concurrent_writes(n)` 允许在某次写入缓慢时继续写入其他独立资源，
上限不超过元数据通道的并发度；同一资源的各代次仍逐个、按顺序写入。
`effective_profile()` 报告实际生效的值。每个排队中或执行中的快照还会计入所有者的进程预算，
直到写入完成为止，观察者超时后也不例外，因此同一所有者的多个 actor 共享该预算。
进程预算无法容纳的快照与超过 `max_pending_bytes` 的快照一样被拒绝。

实际阻塞闭包同时拥有快照及其配额，取消导致 actor 或协调任务销毁后仍然有效。
actor 的局部 pending 计数随后结算，因此可能短暂落后于共享账本。
合并仅预留增长差额；增长失败保留旧请求及配额，进程额度已满时仍支持等大小替换。
缩小时先释放旧数据，再归还差额。准入前调用方分配的数据和调用方保留的快照克隆不属于此处
actor 所有权范围内的核算。

`submit` 和 `submit_next` 接收不可变快照，但不等待持久化完成。
调用方需要匹配 `MetadataWriteSubmissionStatus`：`Accepted` 提供回执；当同一资源已有
写向其他目标的待处理工作时，`TargetConflict` 返回请求。通过回执的 `wait_until`
等待持久化，或使用 `submit_durable` / `submit_next_durable`，
并匹配持久化代次或目标冲突结果。

同一逻辑资源排队中的代次可以合并，较新的持久化代次能够满足较早的等待者。
本地写入依次执行临时文件写入、文件同步、原子替换和受支持平台上的父目录同步，
随后推进持久化代次。等待超时不表示底层文件系统操作已经停止。

先调用 `stop_admission()` 拒绝新快照，再通过 `shutdown_until(MetadataDeadline)`
等待已接收工作完成。除运行时任务关闭报告外，还应检查返回的 `MetadataIoShutdownReport`
中是否存在未完成代次。参见[元数据 I/O 测试](tests/metadata_io_actor.rs)。

## 服务生命周期与关闭

`ServiceLifecycle` 提供 `Starting`、`Ready`、`Draining`、`Stopped` 和 `Failed` 状态。
在组件上下文下启动它，完成服务启动后标记就绪，并单独发布依赖就绪状态。
维护操作可以暂停就绪状态而不将进程标记为死亡。存活检查依据生命周期状态和进度更新时间，
不以业务端口是否开放作为判断依据。

注册为关键的任务其失败可被观测：服务必须以「运行到被取消」为契约时使用
`spawn_critical_service`，只把 panic 视为失败的工作使用 `spawn_critical`。
失败记录会一直停留在 `CriticalFailureState` 中直到被处理方取走，
因此通知通道写满也不会丢失该事实；只有属主取消被视为预期退出，
普通关闭因此不会触发失败处理。`ServiceLifecycle::spawn_critical_failure_monitor`
按 `CriticalFailureRecovery` 策略处理：仅撤销就绪、标记服务失败，或标记失败并请求有序关闭。
该监视任务必须挂在被监视组之外的属主下，因为中毒的组无法运行自己的监视任务。
存活状态保持独立：处理关键失败后，仍在推进的进程依旧报告未就绪。

使用 `ServiceLifecycle::from_env` 时，`ROCKETMQ_HEALTH_BIND_ADDR` 启用可选探针服务，
提供 `/readyz`、`/livez` 和 `/drainz`。
`ROCKETMQ_SHUTDOWN_TIMEOUT_SECONDS` 与 `ROCKETMQ_LIVENESS_STALE_SECONDS`
分别配置关闭和进度窗口。未配置探针绑定地址时，关闭协调仍然有效。

`/readyz` 和 `/livez` 接受 `GET` 与 `POST`。`/drainz` 会发起关闭，因此默认只接受
`POST`，对 `GET` 返回 `405` 并带 `Allow: POST`。Kubernetes 的 `preStop.httpGet`
只能发送 `GET`，此类钩子需设置 `ROCKETMQ_HEALTH_DRAIN_METHODS=GET,POST`，仓库提供的
chart 已经这样配置；其他取值属于配置错误。每个连接由生命周期任务组的独立任务处理，
同时最多 64 个，空闲或缓慢的客户端不会拖慢其他探针。服务会一直读到请求头结束，
请求头可以分片到达。资源耗尽（例如打开文件过多）导致的 `accept` 失败会退避重试；
只有监听器持续不可用时才将服务标记为失败。

首次关闭请求固定一个 `ShutdownDeadline`，重复的 pre-stop 或信号请求不会延长它。
将同一截止时间传递给组件关闭流程及 `owner.shutdown_runtime_blocking_until(deadline)`。

各关闭超时的关系如下：

| 超时 | 默认值 | 适用范围 |
| --- | --- | --- |
| `ServiceLifecycleConfig::shutdown_timeout`（`ROCKETMQ_SHUTDOWN_TIMEOUT_SECONDS`） | 45 秒 | 首次关闭请求固定的进程截止时间。入口把它传给每个组件和 owner；运行生命周期的进程以它为唯一来源。 |
| `RuntimeConfig::shutdown_timeout` | 30 秒 | 未显式传入截止时间的 owner 关闭调用，用于不运行生命周期的 owner。 |
| `ServiceManager` 关闭 | 30 秒 | 仅当调用方和父任务组都未提供截止时间时使用；否则取两者中较早者。 |
| 组件预算 | 各组件自定 | 限制单个组件在进程截止时间内的份额，不会延长进程截止时间。 |

任务组关闭时先停止登记并广播取消，再并发执行子组关闭和本组任务等待。
截止时间到达后中止尚未完成的受跟踪任务。报告在任务组级别缓存，
运行时所有者另外合并受管通道以及登记到其任务树的隔离执行器中的阻塞工作。

接受 `ShutdownDeadline` 的 API 绝不超过该截止时间等待：`TaskGroup::shutdown_until`、
`OperationContext::wait_until` 和 `BlockingExecutor::spawn_until` 会报告未确认的工作。
有两个按相对时间等待的 API 会在截止时间之后最多再用一秒确认中止：
`OperationContext::wait` / `cancel_and_wait`，以及剩余时间不足一秒时的中断式
`ServiceManager` 关闭。编排嵌套关闭步骤时应据此预留时间，或使用 `_until` 形式。

| API | 范围与保证 |
| --- | --- |
| `owner.shutdown_tasks().await` / `shutdown_tasks_until(deadline).await` | 关闭并等待受跟踪任务，保留 Tokio 运行时。 |
| `owner.shutdown_runtime_blocking()` / `shutdown_runtime_blocking_until(deadline)` | 消费所有者，先关闭受跟踪任务，再在剩余预算内释放 Tokio；必须在 Tokio 上下文之外调用，无需预先单独关闭任务。 |
| `TaskGroup::shutdown_now()` | 立即取消和中止，不等待异步完成。 |
| `owner.shutdown_background()` | 返回立即关闭任务的证据，并请求 Tokio 在后台关闭。 |
| `RuntimeOwner::drop` | 未显式关闭时的紧急清理，不是优雅关闭协议。 |

`ShutdownReport::is_healthy()` 要求 `leaked`、`failed`、`panicked`、`timed_out`
和 `blocking_still_running` 均为零，且所有子报告健康。`timed_out` 统计本次关闭在截止
时间后中止的任务以及仍然残留的任务；此前通过 `abort_task` 请求的中止不算超时。
仅有 `aborted` 计数不会使报告不健康。`remaining_tasks` 最多列出
`ShutdownReport::REMAINING_TASKS_LIMIT`（64）个任务，其余数量记在
`remaining_tasks_omitted`，`leaked` 仍包含它们。立即关闭报告不能证明全部 Future
已完成清理。阻塞快照只反映采样时刻的状态，不会终止超过截止时间仍在运行的闭包。

`ServiceManager` 在 `new_with_task_group` 传入的任务组下以服务任务运行 `ServiceTask`
循环。其状态（`ServiceTaskState`）是单个原子值；`shutdown_until(deadline)` 最晚在请求的
截止时间与父任务组已安装截止时间中较早者返回。中断式关闭会在该截止时间之后最多再给被中止
的循环一秒，用于确认其已被销毁。

## 诊断

`diagnostics_snapshot()` 提供内部详情，例如运行时和任务组身份、阻塞任务名称。
其 `events` 字段与 `TaskGroup::event_counts()` 一样，统计任务树中被静默吸收的失败：
被 panic 毒化的任务组，以及以已关闭子组应答的组件请求。
面向已认证运维 API 时，优先使用 `diagnostics_view_v1(RuntimeComponent::...)`：
其版本化视图聚合有界的任务类型和通道摘要，不包含原始 ID、名称、参数或配置对象。
认证仍由调用方负责。

`RuntimeDiagnosticsViewOptions` 控制摘要数量上限和长期运行阈值；
摘要被省略时设置 `truncated`。这些诊断无需 Tokio unstable 特性或 console subscriber，
也不能替代应用健康检查或性能测量。

`diagnostics_view_v2(RuntimeComponent::..., inputs)` 在相同保证之上补充显式范围：
每个小节都声明它覆盖的是 `local`、`subtree` 还是 `process_shared` 状态，
调用方不拥有的小节报告为缺失而不是空值，计划任务、保留元数据和关闭结果都以有界聚合呈现。
`RuntimeDiagnosticsViewOptionsV2` 还承载按需任务详情列表的扫描与输出预算，
因此被截断的列表会报告实际扫描了多少任务，而不是把局部总和当作整棵运行时。
扫描预算同时限制检查的任务数和访问的后代任务组数。V1 的字段和含义保持不变。

只需明细时使用 `TaskGroup::diagnostics_task_details(scan, output)`，跳过全树聚合。
返回的 `RuntimeTaskDetails` 包含 `tasks_scanned`、`group_entries_scanned` 和 `truncated`。
有序索引限制枚举和临时存储，即使任务频繁创建销毁后哈希表稀疏，或树中存在大量空组，也遵守预算。
明细不含名称或业务数据。维护脱敏任务索引增加注册与结算开销，可通过 convergence 基准测量。
V1/V2 的聚合仍遍历全部活动任务和组，不受明细预算限制。

## 兼容边界与工作区接入

`RocketMQRuntime` 及其根模块和 `compat` 模块导出已移除。构造方式应迁移到
`RuntimeOwner::plan(config)?.build()?`，向组件注入 `ChildServiceContext`，
明确选择调度重叠策略，并检查关闭报告。替代方式见
[API 迁移指南](../rocketmq-doc/en/release/1.0/api-migration.md)。

`RuntimeContext` 用于迁移和测试。executor service（`TokioExecutorService`、
`ScheduledExecutorService`、`FuturesExecutorService`）、`TaskScheduler`、
`ScheduledTaskManager`、`ActorRuntime`、`compat` 模块和旧的 `ServiceManager` 构造函数
均已删除，替代方式见 [MIGRATION.md](MIGRATION.md)。

[Broker](../rocketmq-broker/src/bin/broker_bootstrap_server.rs)、
[NameServer](../rocketmq-namesrv/src/bin/namesrv_bootstrap_server.rs)、
[Proxy](../rocketmq-proxy/src/bin/rocketmq_proxy_rust.rs) 和
[Controller](../rocketmq-controller/src/bin/controller_bootstrap.rs) 入口构建运行时所有者，
并使用服务生命周期截止时间。其他使用方包括 `rocketmq-client`、`rocketmq-transport`、
`rocketmq-store`、`rocketmq-auth`、`rocketmq-observability` 和管理工具。
ClientRuntime 必须注入应用拥有的子作用域，不会创建回退运行时；存储兼容辅助 API 保留显式适配边界；上述列表不表示所有调用点都使用
完全相同的所有权路径。独立应用遵循各自的宿主运行时与验证指南。

## 特性与验证

crate 的 edition 和最低 Rust 版本继承自[工作区清单](../Cargo.toml)。
该 crate 没有可选特性。`common::file_utils` 中的文件系统辅助 API 会阻塞；
异步代码应通过阻塞通道运行它们，或通过 `MetadataIoActor` 持久化。

任务生命周期变更可以从包级检查开始：

```bash
cargo fmt -p rocketmq-runtime -- --check
cargo test -p rocketmq-runtime --test runtime_model
```

根据实际变更行为选择额外检查，无需每次编辑都执行所有测试集：

| 范围 | 测试目标或命令 |
| --- | --- |
| 内部单元测试、错误通道、诊断、服务生命周期 | `cargo test -p rocketmq-runtime --lib` |
| 资源限制与队列行为 | `cargo test -p rocketmq-runtime --test resource_budget_tree` |
| 共享进程预算所有权 | `cargo test -p rocketmq-runtime --test runtime_resource_ownership` |
| 元数据持久化与故障处理 | `cargo test -p rocketmq-runtime --test metadata_io_actor` |
| 公开作用域限制 | `cargo test -p rocketmq-runtime --test service_context_scope_compile_fail` |
| 关闭或预算的并发交错 | 使用 `cargo test -p rocketmq-runtime --test <target>` 运行 `task_group_shutdown_loom` 或 `resource_budget_loom` |
| 迁移或大型 Future 提交 | 使用相同测试命令运行 `runtime_migration_fixture` 或 `task_submission_stack` |
| 文件系统辅助 API | `cargo test -p rocketmq-runtime --lib common::file_utils` |

需要时，针对受影响目标和特性运行
`cargo clippy -p rocketmq-runtime --no-deps -- -D warnings`。
共享行为变更需要验证直接受影响的使用方，独立项目遵循各自的本地指南。
启用特性的检查不能替代未启用特性时的覆盖。

编辑 README 时，检查本地链接，并编译、运行 Rust 代码块。
`cargo test --doc` 验证 crate Rustdoc，不会自动包含独立 README 的代码块；
这些示例需要使用 `rustdoc --test`，并传入已构建 crate 的 `--extern` 和依赖搜索路径。
两种语言版本应保持一致。

全工作区检查、运行时审计、Loom 模型和 Criterion 基准测试用于需要相应证据的变更，
或对应的 CI、集成任务。基准测试提供特定运行条件下的测量结果，不构成固定性能保证。
参见[仓库验证指南](../AGENTS.md)。

### 平台与规模实验

这些检查在相关变更需要平台或负载证据时运行，不是日常必经检查。
在 Windows 和 Linux 上运行 `cargo test -p rocketmq-runtime --no-default-features`，
覆盖未启用特性的路径。元数据 actor 测试既覆盖真实文件系统上的替换与清理，
也覆盖注入的故障和关卡；它不能证明断电恢复或独立进程之间的协调行为。

`cargo test -p rocketmq-runtime --test runtime_scale -- --nocapture` 检查
5,000 次嵌套作用域与动态键生成，以及 1,024 段显式退役的元数据历史。
后者使用注入的成功文件系统；真实持久化行为由元数据 actor 测试和基准测试覆盖。
保留的旧回执和逃逸的预算不能重新激活已退役的身份。

Linux cgroup 测试默认被忽略。先在受限单元之外编译，再将可执行文件放到真实限制下运行：

```bash
cargo test -p rocketmq-runtime --no-default-features --test runtime_scale \
  --no-run --message-format=json > /tmp/runtime-scale-build.json
test_bin=$(python3 -c 'import json; rows=[json.loads(x) for x in open("/tmp/runtime-scale-build.json")]; print(next(x["executable"] for x in rows if x.get("executable") and x.get("target", {}).get("name") == "runtime_scale"))')
sudo systemd-run --wait --pipe --collect \
  --property=MemoryMax=536870912 --property=MemorySwapMax=0 \
  --setenv=ROCKETMQ_TEST_CGROUP_BYTES=536870912 \
  "$test_bin" --ignored --exact \
  detects_actual_cgroup_limit_and_uses_it_in_owner_planning --nocapture
```

此测试要求 Linux cgroup v2 和 systemd，验证实际检测到的来源、字节限制，
以及运行时所有者据此生成的内存预算。文件视图测试仅提供独立的解析器证据。
被忽略的测试不能算作通过。

### 基准测试的测量边界

运行基准测试前，将 `CARGO_TARGET_DIR` 设置到预期的构建磁盘。
使用 `cargo bench -p rocketmq-runtime --bench <name>` 运行指定基准测试。

| 基准测试 | 测试规模与计时范围 |
| --- | --- |
| `runtime_diagnostics_bench` | 稳定的 1k/10k/100k 任务、八个子组；另有组数量变化和固定 32 组、深度 1/4/16 的场景。设置与关闭不计时；Criterion 包含返回值销毁。 |
| `budgeted_queue_bench` | 复用队列，测量填充/拒绝/排空、等待/释放或容量已满时的替换。队列和 Tokio 运行时构造不计时；等待场景包含生产者的生成与等待结束。 |
| `blocking_executor_bench` | 四个通道槽位、1 ms 模拟阻塞工作，测量 8/32 个任务从提交到完成。运行时创建与关闭不计时；超时场景保留真实阻塞闭包，直到释放。 |
| `metadata_io_bench` | 将首次真实文件系统写入停在关卡，测量排队提交到释放和回执完成。断言合并写入与冷热顺序；首次到达关卡、设置和关闭不计时。 |
| `runtime_boundaries_bench` | 混合阻塞通道、actor 预算满额与 RSS、注入慢目标隔离、有界明细分配量与全树聚合对比，以及关闭结算。通过 `cargo bench -p rocketmq-runtime --bench runtime_boundaries_bench` 运行，JSON 写入 `target/runtime-measurements`（或 `CARGO_TARGET_DIR`）。注入延迟不代表磁盘性能，真实写入使用 `metadata_io_bench`。 |
| `runtime_convergence_bench` | 1/4/8 个线程向同一共享任务组或每线程一个任务组提交 draining operation；共享根下的许可申请与释放；空闲任务组、操作与子上下文的分配次数和字节数；争用下阻塞工作的启动顺序。每次调用都计时以得到分位数，JSON 文件名取自 `ROCKETMQ_BENCH_LABEL`。 |

Criterion 提供按批次得出的估计值和置信区间，不是单次请求的 P99。
拒绝场景会有意在每个满额批次额外拒绝一项；等待和周转场景会断言成功准入及资源释放。
计时范围改变后，不应将旧结果与新结果直接比较并解释为代码提速。

运行诊断基准测试时设置 `ROCKETMQ_MEASURE_SAMPLING=1`，可额外采集独立的
分配样本和逐次提交观察值。生成的 `sampling-costs.json` 对每个任务规模与详情场景
保存 101 个样本，并在 10 ms 采样延迟下保存三组、每组 5,000 次提交与完成观察值。
分配计数仅覆盖采样线程上的成功分配或重分配请求，不代表进程的实时或峰值内存。
这些独立计时排除设置、清理和返回值销毁。

产物写入 `CARGO_TARGET_DIR/runtime-measurements`；Criterion 另行保留原始样本。
记录结果时应附上操作系统、CPU、工具链、后台负载、实际采样数、预热与重复次数，
以及分位数算法。这里的计时值都不是发布 SLO，无需源码指纹或文件哈希。

## Crate 结构

```text
rocketmq-runtime/
  src/public_api.rs        deliberate ownership and diagnostics exports
  src/prelude.rs           recommended entry path and common ownership imports
  src/config.rs            runtime and blocking-lane configuration
  src/owner.rs             validated construction and owned runtime lifecycle
  src/context.rs           borrowed runtime migration/test harness
  src/service_context.rs   sealed root and child capabilities
  src/task_spawner.rs      narrow task-submission capability
  src/task_group.rs        task tracking, cancellation, and shutdown
  src/task_group/          child registry and deadline coordination
  src/operation.rs         operation-local cancellation and bounded waits
  src/scheduled.rs         periodic drivers, runs, and metrics
  src/blocking.rs          blocking API exports
  src/blocking/            lane admission, execution, and snapshots
  src/resources.rs         shared process resource capabilities
  src/resource_budget/     resource trees, permits, queues, and memory discovery
  src/metadata_io.rs       generation-aware metadata persistence
  src/service_lifecycle.rs readiness, liveness, and shutdown requests
  src/shutdown_deadline.rs shared absolute shutdown deadline
  src/shutdown_report.rs   serializable shutdown evidence
  src/diagnostics.rs       raw snapshots and sanitized views
  src/task/                service loops run by ServiceManager
  src/common/              filesystem, time, and configuration-file helpers
```

## 许可证

本项目使用 Apache License 2.0 许可证。详情请参见 [`LICENSE-APACHE`](../LICENSE-APACHE)。
