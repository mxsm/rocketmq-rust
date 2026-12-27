# 原生 WebMCP 页面读取契约

事件页的 `get_incident_summary.logger_qualification` 与计划页的 `get_plan_status.logger_qualifications` 读取当前已加载的日志级别 TTL 准入结果。可见字段包括目标、资格与恢复演练的状态、来源类别、观测时间和本次判定的有效期限。计划包含多个步骤时，结果携带对应的步骤 ID。计划工具的 `first_dispatch_ready` 仅在已批准计划的每个步骤均有九项有效事实时返回 `true`。切换对象或资格过期后返回 `null`，首次执行和撤回批准仍由人在桌面操作。演练人员、Broker 实例标识、完整报告和动作参数保留在受限工作流中。

本清单维护桌面工作台的工具名、数据来源、可返回字段和人工操作边界。每个条目描述该路由可以提供的能力；工具是否可发现还取决于功能开关、浏览器、当前用户权限及数据是否就绪。默认工具契约版本为 1。浏览器接口及开发验证见 [UI 工程指南](AGENTS.md)。

所有工具都接受空对象 `{}`。只有 `list_incident_queue` 额外接受仅包含 `version` 的对象。租户、用户、允许访问的集群和活动筛选均取自页面。路由、身份、集群、查询或所选对象变更时，旧绑定失效。详情页须验证对象所有者；尚未提交的表单和未加载的详情不构成快照。快照工具不得发起 HTTP 请求或读取 DOM 文本，只投影具名数据源已加载的类型化结果。缺失、空、过期和部分结果须分开表达。列表最多 25 项，快照编码预算为 16 KiB，截断应可见。

事件队列的 `{}` 与 `{"version":"v1"}` 只返回 `observed_at`、`partial`、`has_more` 和 `incidents`。每项包含 `id`、`severity`、`status`、`updated_at`、`partial` 和 `stale`。后两项须为可核实的布尔值。如果前 25 条可见记录中任一项无法核实，工具统一返回不可用错误。未加载的记录不会被默认为完整或新鲜。

显式传入 `{"version":"v2"}` 后，结果增加 `schema_version`，值为 `rocketmq-sre.incident-queue.v2`。行内 `partial` 与 `stale` 可以为 `null`，另含可空的 `revision_count`、`coverage_partial` 和脱敏的 `source_gaps` 数组。列表 `partial` 表示集合是否完整，行内 `partial` 表示最新诊断是否完整，`coverage_partial` 表示来源是否有缺口。实际没有修订时 `revision_count` 为 0，未加载或已过期时为 `null`。证据在 `valid_until` 当刻仍有效，事件与告警时间不参与时效计算。其他版本、额外键和范围参数均在读取前拒绝。见[原生调用和手动刷新回归](e2e/health-quality.webmcp.spec.ts)。

只有 `list_incident_queue` 会按当前身份重新查询。Control Plane 的 [入口鉴权](../crates/rocketmq-sre-control-plane/src/phase1_api.rs)、[范围验证](../crates/rocketmq-sre-control-plane/src/workflow/service.rs) 和 [按租户、集群绑定的 SELECT](../crates/rocketmq-sre-control-plane/src/workflow/repository.rs) 共同约束这次读取。页面日期、搜索、状态、严重度和负责人筛选在该次读取后应用。其余 41 个工具只返回快照。两个人工入口及登录门不注册工具。

集群健康读取在缓存过期时可能保存评估，[SLO 服务](../crates/rocketmq-sre-control-plane/src/slo/service.rs) 负责该路径。[升级与容灾就绪读取](../crates/rocketmq-sre-control-plane/src/forecast/service.rs) 也会持久化报告。工具不能重新执行这些读取，不能启动状态评估、投递、审批、执行或回滚。现有[读取审计](../crates/rocketmq-sre-control-plane/src/read_audit.rs)遵循服务端策略。

### 原生浏览器验收

发送延迟调查的 `send-latency.v3` 修订在详情和 `get_investigation_summary` 中列出 Producer、Proxy 两段的采样状态及是否观测到直接父子跨度。网络耗时字段 `send_stages.network_duration_ms` 为 `null`。

从本目录运行 `npm run test:e2e:webmcp`，需已安装支持 WebMCP 的 Google Chrome。Playwright 启动独立临时浏览器与本地 Vite 服务，默认端口 32114，可通过 `SRE_WEBMCP_TEST_PORT` 调整。原生组在启动时打开 `WebMCP,WebMCPTesting`，用浏览器发现的原始对象调用各页工具。手动组在禁用该功能的 Chrome 中访问相同页面。浏览器不能发现工具时原生组会报告失败。

测试使用受控 OIDC 会话、页面演示数据和版本化 HTTP 响应。事件队列验证一次带当前集群参数的 GET 并与界面 ID 顺序比较，快照工具验证调用期间零业务请求。用例还覆盖收回身份或集群权限、拒绝注册、两个纯人工入口，以及敏感字段与输出大小。真实 Control Plane 和目标集群的部署验收应另行记录。[浏览器测试用例](e2e/webmcp.spec.ts)

### 值班台 · 7 个路由

| 路由 | 工具或处置 | 页面、数据来源及输出 | 约束与人工操作 |
| --- | --- | --- | --- |
| `/` | `get_duty_overview` | OverviewPage / DutyQueue；用页面已授权的调查、事件与聚合状态，返回待跟进数、补证数、最近观测时间。 | 保留待补证优先和 8 条可见上限。单来源失败时相应计数未知。旧接口回退时事件行的 `diagnosis` 单列修订数、诊断标记、来源覆盖和时效；未加载的摘要保留空值。 |
| `/incidents` | `list_incident_queue` | WorkflowPages::IncidentsPage；使用当前授权页的值班摘要和页面筛选，旧接口缺少摘要时保留未知。最多返回 25 项。 | 默认 v1 返回布尔质量标志，显式选择 v2 可读取空值和缺口。两个版本复用同一授权、分页、筛选和取消逻辑。 |
| `/incidents/:incidentId` | `get_incident_summary` | WorkflowPages::IncidentDetailPage；getIncident / getIncidentTopology，输出当前事件状态、严重度、修订、证据计数及时间线中通知尝试数（HTTP 受理、失败、等待重试、未核实）。 | 在当前事件范围内，签名回执及人工接手按各自关联的投递 ID 去重计数。诊断、确认和升级由人触发。  当前页交班返回版本、检查与接手时间、诊断及证据数量；创建、接手和更正由值班员操作。  已加载的 GitHub 工作流上下文包含运行 ID、尝试、阶段、结论、来源及接收时间，保留截断标记。 工作流和部署关联各取前五条并标示截断，后者含签名事件、目标镜像前后观测及同制品健康对照。 对于已绑定确切 Topic 的事件，`nameserver_route_history` 提供工作区起止时间、比较状态、历史样本与节点数、截断标记及保留范围。`latest_historical` 是窗内最后一次采样，`current` 单列近期采样。两者各提供证据 ID、实际观测时间及至多四个节点的逻辑标识、代际、发布时间、采样时间、Broker 刷新区间和端点数，并标明剩余节点是否截断。 |
| `/incidents/:incidentId/postmortem` | `get_postmortem_inputs` | PostmortemPages；从已读 getIncident 提取状态、证据数、诊断修订数。 | 无草稿也可查看输入是否齐备；创建草稿由人发起。 |
| `/postmortems/:postmortemId` | `get_postmortem_status` | PostmortemPages；getPostmortem 投影复盘状态、修订号、行动项数。 | 编辑、发布与归档保留人工操作；不返回操作笔记原文。 |
| `/operations` | `get_shift_handoff_summary` | OperationsPage；按页面选择的单集群或全部授权集群，投影 getShiftHandoff 的当前交接快照和 getOperationsReport 的日报/周报。 | 返回班内新增、班内结束、未解决、待接手各组的可见数量、有界事件 ID 与服务端截断标记；旧版缺组为未知。另返回当前账号的具名交班事件 ID 和截断状态。报表绑定自身期间，下载、静默及重新打开事件由人操作。 |
| `/action-items` | `list_visible_action_items` | PostmortemPages；listActionItems 共用筛选，返回行动项 ID、状态及已提供的到期信息。 | 尊重页面过滤和缺失值；不分派或修改行动项。 |

### 调查 · 8 个路由

| 路由 | 工具或处置 | 页面、数据来源及输出 | 约束与人工操作 |
| --- | --- | --- | --- |
| `/investigations` | `list_visible_investigations` | InvestigationsPage；listInvestigations 共用当前服务端页、局部过滤和已绑定窗口。 | 只返回可见页的 ID、状态、更新时间及是否还有候选；不要自动翻完所有页。 |
| `/investigations/:investigationId` | `get_investigation_summary` | 所选对话诊断或 run 修订的规则代码、进度和补采任务，包括负责组件、对象、来源代际、观测窗口、已关联事件数和有界的已存样本查询参数。 | 运行详情提供来源对话、已保存回答修订、原始证据和当前评估的反证与缺项计数。绑定租户、集群、调查和修订。手动复验会再次鉴权，工具调用仅读取页面快照。 已加载的 GitHub 工作流上下文包含运行 ID、尝试、阶段、结论、来源及接收时间，保留截断标记。 工作流和部署关联各取前五条并标示截断，后者含签名事件、目标镜像前后观测及同制品健康对照。 |
| `/ask` | `list_visible_conversations` | WorkflowPages::AskSrePage；listConversations 只列当前可见会话标识与更新时间。 | 不发送问题、创建会话、调用模型或触发 SSE turn。 |
| `/conversations/:conversationId` | `get_conversation_status` | WorkflowPages::ConversationDetailPage；getConversation / listConversationTurns，返回状态、轮次数及最近更新时间。 | 绑定所属集群；对话原文、提示词、完整模型回答不进入工具输出。  用户打开已保存回答的调查预览后，投影源修订、父调查、资源类型、采集窗口和证据状态计数。 |
| `/assets` | `list_visible_assets` | AssetsTopologyPages；listAssets，按页面类型及搜索筛选，输出资产标识、种类及受控状态。 | 不要展开属性包、地址、凭据引用或整份配置。 |
| `/topology` | `get_topology_summary` | AssetsTopologyPages；getTopology，以观测时间标识当前集群的拓扑快照，返回节点与边计数、已报告的缺口。 | 页面只按集群取数；仅投影该集群快照，不推断缺边或自动跨集群展开。 |
| `/evidence` | `list_evidence_metadata` | EvidenceExplorerPage / features/evidence；listEvidence、已选证据元数据，返回来源类别、引用 ID、观测时间及缺证标志。 | 验证对象与资源范围。禁止 getEvidenceContent、正文和对象存储链接。 |
| `/journeys` | `get_visible_message_journey` | InsightsPages；getMessageJourney 当前已提交查询，返回有限的跳点类型、观测时间、延迟和缺失状态。 | 仅已查的消息/跟踪记录；不接受任意消息标识做遍历，不输出消息体。 |

### 变更 · 12 个路由

| 路由 | 工具或处置 | 页面、数据来源及输出 | 约束与人工操作 |
| --- | --- | --- | --- |
| `/changes` | 人工入口 | SupervisedExecutionPages::ChangeCenterPage；本页由导航链接与按 ID 打开对象的表单组成。 | 在实际计划、执行或审计详情开放读取；本页无需构造查任意 ID 的工具。 |
| `/changes/runbooks` | `list_visible_runbooks` | RunbookPages / changeManagementClient；从 listRunbooks 已加载的列表中选择对比的两个版本，投影可见版本与结构差异。 | 沿用页面集群；不返回执行参数或完整脚本，不新建版本。 |
| `/changes/calendar` | `list_visible_change_windows` | ChangeCalendarPage；listChangeWindows 按页面 clusterId/from/to 取维护/冻结窗口的时间、类型和状态。 | 采用日历自身范围核对授权；创建窗口留在表单。 |
| `/changes/schedules` | `list_visible_schedules` | ChangeSchedulesPage；listSchedules 的当前结果，输出排程 ID、时间、状态和可见冲突数。 | 表单尚未请求 preview 时不自动生成，更不能创建或暂停排程。 |
| `/changes/schedules/:scheduleId` | `get_schedule_summary` | ChangeScheduleDetailPage；getSchedule 及已读 Runbook 版本，输出步骤数、当前状态、人工门状态。 | 绑定当前版本；恢复、取消、协调、批准门禁均由人执行。 |
| `/changes/releases` | `list_visible_releases` | ReleaseEscortPage；listReleases 沿用选中集群及发布状态，列 ID、阶段、最近变更时间。 | 保留空页/部分结果；创建发布由人发起。 |
| `/changes/releases` · Fleet 跨集群发布 | `get_fleet_release_summary` | 当前授权页最多 20 条发布，选中发布最多 12 个区域批次和 16 个目标，记录金丝雀、就绪原因码、回归及暂停事件原因码，超限标明部分结果。 | 仅展示调用者有权查看全部目标的发布。按主体、租户和集群集合绑定，换页、撤权或离开 Fleet 视图即丢弃旧结果。 |
| `/changes/releases/:releaseId` | `get_release_status` | ReleaseDetailPage；getRelease 投影阶段、验证、回滚及人工接管状态。 | 不开始验证、不启动/暂停/回滚发布，不记录外部观测。 |
| `/changes/integrations` | `get_delivery_summary` | 读取已授权集群的桌面快照。`deliveries` 保留协作集成投递，`notification_attempts` 来自 `listNotificationAttempts`，可按页面的 `incident_id` 筛选。结果包含尝试次数、时间、传输状态和已记录的成功 HTTP 状态码。 | `configuration_checks` 表示登记目标的配置检查，`notification_targets.last_transport` 表示渠道最近的传输观测。缺少传输观测时为 `null`，无证据的历史成功为 `unverified`，已记录的签名 Webhook 2xx 为 `receiver_accepted`。`signed_received_at` 来自验签回执，`human_acknowledged_at` 来自首次人工接手，各自缺少记录时为 `null`。工具保留 `partial`，接手由操作者在桌面确认。 |
| `/changes/plans/:planId` | `get_plan_status` | SupervisedExecutionPages / supervisedClient；getPlan，仅给状态、风险级别、所需门禁及已见审批状态。 | 不暴露完整 diff、计划哈希/幂等键或批准参数，不触发 Critic/审批。 |
| `/changes/executions/:executionId` | `get_execution_observation` | ExecutionObservationPage；getExecutionObservation 输出已见尝试、目标效果、技术验证、补偿和接管状态，以及独立业务判断及其原因、观测编号、流量群组、基线/结果窗口、合格数、总数与目标。过期快照隐藏判断和样本。 | 绑定现有 execution ID。恢复查询保留请求者校验；不提交或重放执行。 |
| `/changes/audit/:correlationId` | `get_scoped_audit_summary` | SupervisedExecutionPages；getAudit 逐条核对租户/授权集群，按类别计数和给出受限时间线。 | 过滤掉不匹配项时标记部分；旧 loader 接入前补取消或迟到结果拒收。 |
| `/changes/quarantines` | `list_visible_quarantines` | SupervisedExecutionPages；listQuarantines 目前固定 includeCleared=true；复用页面租户、集群及非集群资源的 resource_key 过滤，只返回资源类别、状态及时间。 | 隔离解除和证据提交走人工审批链路。 |

### 可靠性 · 7 个路由

| 路由 | 工具或处置 | 页面、数据来源及输出 | 约束与人工操作 |
| --- | --- | --- | --- |
| `/fleet` | `get_fleet_summary` | EnterpriseFleetPage / useEnterpriseData；读取已绑定企业快照，输出可见集群状态计数、选中区域、观测时间。 | 租户及授权集群集合；复用区域、环境、健康、负责人和登记表筛选，不泄露跨域明细。 |
| `/fleet/compliance` | `get_compliance_summary` | FleetCompliancePage；投影资产与现有发现的级别、状态、计数和缺项。 | 不重新执行会 upsert finding 的合规评估。 |
| `/fleet/dr` | `get_dr_summary` | DrCenterPage；投影已加载 DR 计划、演练和行动项的状态与观测时间。 | 不运行演练、登记恢复操作或开启跨区访问。 |
| `/inspections` | `list_visible_inspections` | WorkflowPages::InspectionsPage；listInspections 当前集群结果，返回巡检 ID、状态、观察时间。 | 不创建、启动巡检或接受建议。 |
| `/inspections/:inspectionId` | `get_inspection_summary` | WorkflowPages::InspectionDetailPage；getInspection / 已加载 getInspectionReport，投影建议数、阶段及缺证情况。 | 已有报告缺失时返回未知；不执行建议、不获取原始报告文件。 |
| 已打开的组件证据抽屉 | `get_component_counter_summary` | 仅在人工打开并校验范围的 Proxy 或 Broker 出站 Remoting 计数后注册，返回当前读数和最多十六个同代际窗内观测。Prometheus 证据还返回已验证的指标摘要及覆盖状态。 | 读取当前显示的证据，不发起请求或改变准入状态。 |
| `/forecasts` | `get_forecast_summary` | ForecastPage；getClusterForecasts 或已展示的预测快照，返回维度、预测区间、就绪报告时间和缺口。 | 目标版本、区域和场景从页面绑定；模拟与就绪报告生成不作为工具执行。  容量和积压输入含来源、单位、代际和样本覆盖，独立速率缺失时显示未知。warning_gate 带有已保存的准入结论、提醒窗口、降级原因、每种负载状态下的模型和基线误差、误报率、覆盖与有效提前量。容量和积压各保留输出预算，优先显示当前提醒和有回测的工作负载。单项最多四个工作负载，超限设置 truncated；整行被截断时返回 has_more。 |
| `/coverage` | `get_coverage_summary` | 当前场景或修订的覆盖状态和补采任务。独立事件、未关联调查、统计窗口及部分结果分别显示。 | 每次最多 24 项任务。来源未提供代际时返回 null，读取失败时任务列表为 null。 |

### 知识 · 1 个路由

| 路由 | 工具或处置 | 页面、数据来源及输出 | 约束与人工操作 |
| --- | --- | --- | --- |
| `/knowledge` | `get_knowledge_matches` | KnowledgePage / knowledgeClient；投影当前已提交搜索或可见元数据列表，返回 ID、匹配版本、审核和有效状态。 | 校验 binding 的租户/集群/版本/查询，与分页边界一同投影；不发布评审、反馈、全文或未授权条目。 |

### 设置 · 8 个路由

| 路由 | 工具或处置 | 页面、数据来源及输出 | 约束与人工操作 |
| --- | --- | --- | --- |
| `/clusters` | `list_authorized_clusters` | ClustersPage / SreDataContext；列当前身份可见集群的标识、环境、接入状态和时间。 | 授权列表模式；不枚举未知集群，不返回接入地址。 |
| `/clusters/onboard` | 人工录入 | AssetsTopologyPages::OnboardingPage；提交会保存接入元数据并触发能力握手。 | 不声明表单工具，不接受凭据或目标地址；已接入结果从集群详情查看。 |
| `/clusters/:clusterId` | `get_cluster_snapshot` | ClusterDetailPage；投影已有握手/能力及健康快照，返回版本、只读能力、新鲜度。 | 验证 URL 集群且已读；过期只标 stale，无工具驱动的握手/健康刷新。 |
| `/models` | `get_model_health_summary` | ModelsPage；getModelCapabilities、listModelProfileLifecycles 的健康、阶段、能力摘要。 | 遵守模型域权限；不返回私有 endpoint、密钥，不 smoke、切换或回滚。 |
| `/governance` | `get_governance_summary` | GovernanceCenterPage；企业快照与已选资产版本，投影状态、版本和合规计数。 | 先验治理权限；无权域不拼进返回值，不执行状态变更。 |
| `/finops` | `get_finops_summary` | FinOpsCenterPage；返回可见账单行和当前集群、同报告周期的调查实测汇总，包括有用证据时间、SLI 恢复、人工秒、核对账单、独立裁决与成本分母。 | 未取得的实测值为 null；只投影聚合字段，记录人、来源编号及账单明细留在人工页面。工具不登记观测或触发配额决策。 |
| `/autonomy` | `get_autonomy_summary` | AutonomyOperationsPage；getAutonomyOperationalReport / getOperationsAnalytics / listAutonomyOutcomes 中已显示的结果。 | 仅状态、次数、有效性窗口；配置、门禁开关和自主行动由人处理。 |
| `/system` | `get_system_status` | SystemStatusPage / SreDataContext；投影已有 health、readiness、catalog 与模型能力的受控状态枚举。 | 按组件标出未知来源；不重新探测依赖，不返回配置、token、内部拓扑地址。 |
