# RocketMQ-Rust AI SRE UI

独立的桌面端 AI SRE 工作台。生产构建默认使用 OIDC；开发会话和 mock
数据只在 Vite development 模式或显式开发配置下可用。UI 不调用 RocketMQ
Dashboard mutation API。

浏览器助手可读取的路由、数据来源、字段和人工操作边界见[原生 WebMCP 页面读取契约](webmcp-tools.md)。默认策略保留事件队列工具。其他工具按租户和功能域启用，配置示例、验证及回退步骤见[WebMCP 发布指南](webmcp-rollout.md)。

## 工作区与调查

主导航分为值班台、调查、变更、可靠性、知识、设置六区。当前区的二级导航
保留原有页面入口；既有深链接继续可用。`/investigations` 是调查列表，
`/investigations/:investigationId` 展示服务端保存的诊断修订、证据引用、
缺失证据、时间线及关联会话、事件和计划入口。首页优先显示待判断、待补证
队列与交接入口；审批仍通过变更中心的既有计划流程进入。

顶栏共享授权集群、资源和 UTC 绝对时间窗。URL 使用原有 `cluster_id`、
`resource_kind`、`resource_key`，并增加 `window_start`、`window_end`（带时区
的 ISO 8601 时间，开始必须早于结束）。内部导航、浏览器前进后退和刷新保留
完整范围。无范围的旧对象链接按服务端返回的授权对象对齐；显式范围与对象
冲突时，页面要求对齐后继续，不会把旧对象显示为新范围的数据。

默认时间窗在工作区打开时固定为此前 24 小时。调查列表、值班队列按更新时间
筛选，工作台按修订创建时间和时间线发生时间筛选。其他页面保留各自注明的
采样窗口；会话查询仍使用已有的相对 `window_seconds`，绝对窗不改变采集合同。
新查询可能产生窗外修订，工作台显示数量，并提供显式扩展时间窗操作。
证据保留原始观测时间，窗外证据有提示。规则支持评分不是校准概率。

调查列表按服务端 `next_cursor` 翻页，每次请求 `limit=50`，支持回到已访问页后
继续向前；搜索、状态和绝对时间窗仅筛选当前读取页，不声称全量搜索。切换身份、
集群、资源或时间窗后，游标历史和旧页结果失效。旧接口一次返回完整列表时仍每页
最多渲染 50 行。列表摘要未提供修订数时显示未知，打开调查才读取保存修订。

旧调查入口保留人工只读记录，补证和追问仍可从关联只读会话发起；有界运行的
创建、暂停和预算见下文“有界调查工作台”。升级事件调用既有工作流 API，
执行仍只从事件的受监督计划、审批与围栏路径进入。未新增目标写入能力。

范围或身份、租户、授权变化会释放旧页、请求与订阅，旧结果不能覆盖新范围；
同身份刷新和 token 续期保留当前表单。工作流订阅由同身份消费者共享，按
租户、集群和对象过滤，断流使用串行轮询。浅色/深色主题、语言和显示时区
保存在操作员偏好中；新增导航和调查界面提供中英文文案。

事件刷新等待实际数据请求结算，同一消费者最多保留一次待刷新，避免连续事件
反复取消请求而无法得到新快照。成功、失败、范围取消及卸载均结算刷新等待者。
Overview 的能力快照最多四路并发，由当前 SRE 数据上下文按 API 身份和授权集群
保存在内存中，离页后返页可复用成功结果。每次 HTTP 响应接收后最多复用 30 秒，
命中不续期；到期、显式刷新、身份/租户/权限/授权范围变化，或集群清单的配置元数据
（含 `updated_at`）变化时失效。退出登录释放缓存，不使用浏览器持久化存储。
同身份且同权限的 token 续期保留缓存，后续请求使用新 token。服务端尚未通知客户端的
撤权和源配置变更不会被缓存主动发现；需要刷新、更新会话/清单或等待最长 30 秒后重读。
缓存寿命不是源数据新鲜度：保留 `observed_at`，将缓存停留时间加到源报告的
`freshness_ms`，未知年龄仍为未知。到期或刷新期间隐藏旧结果；失败、错误集群响应
保持未采集，不回退到旧快照。数据源缺口保持可见，缓存不授予任何新增操作权限。

开发演示可访问 `/?demo=1`。历史演示记录位于 2026-07-27，需选择对应绝对
时间窗；新会话查询生成当前时间的演示修订与可读取证据。演示租户与 DEV
身份保持一致，生产租户校验不变。

## 证据质量与逐层能力

调查工作台和 `/evidence` 使用同一 EvidenceDrawer。抽屉支持 Esc、键盘焦点
循环和关闭后回到触发按钮；打开和关闭不会清空或重新加载原证据列表。
`evidence_id` 深链接继续可用。元数据先验证身份、租户、集群和资源，随后才允许
显式读取脱敏内容；当前保存修订明确引用的同集群关联资源可以查看，URL 本身
不能声明这种信任。切换范围、身份或修订时，旧内容和在途请求失效。

抽屉区分缺失、部分数据、未验证、无权限、未找到、暂不可用和窗外状态。
`freshness_seconds` 是源报告的证据年龄，不是 TTL；没有有效期策略时显示未知。
有已注册诊断包的 `max_age_seconds` 时，按服务端评估时刻核对时效。
内容按需读取，并再次移除凭据、消息正文、ACL/TLS 材料和完整配置，限制为 8 KiB。

`namesrv-route.v2` 的 AdminRpc 证据在显式读取内容后显示各声明节点的两轮路由
与视图检查、局部差异、未知维度、实际采集范围，以及计划和实际启动的读取数。
这是当前点状态上下文：所选历史窗、注册时刻、源版本和 Broker 可达性仍保持未知，
局部差异不能作为历史故障、根因或执行资格。两个地址本身不证明两个独立实例；
摘要明确区分操作员部署声明与缺失的协议身份证明。重新打开不会刷新证据时效。
摘要和展开审计都使用安全白名单，不反射原始地址、配置、未知错误文本或匿名域密钥；
旧 `namesrv-route.v1` 保存引用继续按原版本读取。

`/coverage` 明确发送当前授权 `cluster_id`，独立显示源码注册、处理器、启用配置、
目标观测、测试验证、生产验证六层事实，保留来源、原因和记录时刻。缺少质量投影、
源要求的字段或验证记录时保持未知或明确标出缺口，不把 source=queryable 当成
目标字段齐全，也不把描述符或单次合格样本当执行资格。
现有 `/v1/capabilities/coverage` endpoint 与 legacy 字段保留；省略集群选择器时，
服务端确定选择一个授权集群，修复原来混合多个集群记录的行为。

测试与生产验证事实可附带受控验证记录。选中对应单元格后，可核对验证环境、
方式、结果、精确诊断包版本、适用资源、采样时间窗、有效期、来源和验证身份；
审计详情保留记录 ID、报告摘要、I/R 绑定及 Evidence 引用。UI 只读呈现，普通会话
不能录入报告或授予资格；确定性合成样本不能证明生产验证，过期或撤销记录保持未知。
验证事实与记录的租户、集群、诊断包及独立 `pack_version`、I/R 和资源必须一致；
旧响应缺少可比较版本时保持未知，不从诊断包 ID 推导版本。不匹配事实的来源和时刻也会隐藏。
调查中的“查看逐层覆盖”携带成对 I/R，并先核对调查对象范围；页面明确显示绑定修订。
全局范围变化清除旧 I/R、证据和 canonical `resource` 查询。导航资源不会自动转换为
Evidence 的 canonical 路径；无绑定的集群总览不会套用单资源验证记录。

积压 + Store、发送延迟 + HA、路由变更 + 断连三条链，使用必须成对的
`investigation_id`、`revision_id` 只读绑定保存修订，并验证响应绑定。只有当前
修订的证据引用与信号要求交集进入链路；元数据还需符合身份、集群、来源、资源前缀、
所选绝对时间窗和诊断包时效。未知、读取失败、缺失、过期、部分及窗外样本不计完整。
支持和反证仅沿保存的显式关系展示；同期发布或未映射引用保留为上下文，不自动归因。

链路只预取当前场景实际用到的引用元数据，最多四路并发；其他上下文证据点击后再取。
证据列表每页最多显示 50 项，不为所有列表项读取详情或内容。开发模式附带三个明确
标注 `[演示]` 的保存场景，覆盖完整、缺失、部分、过期和同期发布样本；它们不代表
真实目标环境、测试环境或生产验证。

## API 类型生成

当前生成器的 OpenAPI 输入为
`../openapi/rocketmq-sre-phase05.openapi.json`。Control Plane 的
`/v1/openapi.json` 与 UI 生成器读取这一份来源；修改 API 合同后运行：

```bash
npm run generate:api
npm run check:api
```

生成产物为 `src/api/generated.d.ts`。`src/api/types.ts` 通过生成的
`components["schemas"]` 桥接 Evidence、Message Journey、SSE、巡检报告和
工作流请求类型。诊断 API 保持只读；审批与执行页面仅使用既有版本化的
Control Plane 受监督接口，不提供任意目标请求、配置补丁或 shell。

D13 的独立 InvestigationRun、Step、Command、Assessment、D14 持久事件和 D16 发现/
控制投影同样从 Rust JSON Schema 生成。`generate:api` 单独运行调查合同扩展器，避免
既有会话合同扩展早退跳过新类型。D15 的托管 dispatcher 执行固定只读采集与规则评估；
D16 工作台通过认证的 Control Plane 接口创建和控制有界调查。固定只读 SDK 保持原边界。
详见[调查运行合同](../docs/investigation-run-contract.md)。

### 有界调查工作台

旧 `/investigations/:id`、会话诊断修订和 Evidence 深链接继续显示手动调查记录。
运行发现栏默认由服务端按当前绝对时间窗和资源精确过滤，再以每页 20 条返回摘要；
“全部历史”显式列出该调查实际保存的范围，不在首批结果上假装全量筛选。
分页游标只属于当前身份和过滤条件，切范围后清空。

`run_id` 保存所选运行，`run_revision_id` 保存该运行实际关联的规则修订，刷新和浏览器
前进/后退均可恢复。历史运行显示自己的资源和完整时间窗，纳秒精度不会经 JavaScript
Date 截断。范围冲突时先显式对齐，才可发送命令；修改全局范围会清理运行、修订和
Evidence 选择，并取消旧请求。SavedR 必须与当前运行的真实包结果及 Evidence 引用匹配，
其证据仍通过共享 EvidenceDrawer 先校验元数据、再按需读取脱敏内容。

创建表单只使用服务端给出的父对象资源、精确诊断包版本和预算上限。父对象为集群范围、
全局却选了更窄资源时，需先显式对齐，避免默默扩大调查范围。控制按钮来自服务端同一
版本的可用命令投影，不由前端角色或状态推断。暂停/继续/取消需填写原因；收窄表单保持
资源身份，只能缩短当前窗口、减少包、显式保留已有证据，不能重置预算或延后截止时间。
服务端再次认证和验证实际 payload，仍可能返回状态冲突。

状态版本与控制代次使用无损十进制字符串比较。创建重放的原 queued 快照、命令的旧
幂等回执均不能替换较新的状态；提交后重新读取 controls。未确认请求只有服务端当前
`receipt_replay_allowed` 允许时才可核对原结果；保留原 command ID、幂等 key、版本、原因
和完整 body，不要求当前状态仍允许同类新命令，也不会生成新请求冒充重试。身份或范围
变化或服务端明确撤回重试权限会清理原请求，后续重新授权不会恢复旧意图；临时连接失败
保留原请求，明确拒绝后不继续重试。409 则刷新并要求复核。读取断流时关闭可用控制，
恢复连接后重新读取权威状态。controls 与持久事件采用串行、有界补读，单次最多 50 事件，
页面保留最近 128 条；事件缺口/旧游标按服务端明确快照回补。身份或授权声明变化立即
隐藏旧状态，相同身份 token 续期沿用现有认证 relay。

预算表展示服务端的已计费/保留预约及剩余量；准入尝试上限包含重试。步骤实际报告与
预约分开，未知或中断消耗显示未知而非零，superseded 结果保留消耗语义。暂停和取消
协调在途工作，并不承诺远端读取已撤回。完成/证据不足/预算不足/截止/无进展等原因均
沿服务端 typed 状态，规则结论仅供参考，不授予目标执行资格。已接受后台任务按有界委托
运行到其截止或取消；公开控制每次 fresh auth，工作台不声称后台实时查询了 IdP 撤权。

## 动作准备状态

事件页提供九种已接线动作的固定版本表单：日志 TTL、Broker/Topic/订阅组允许项配置、
Proxy 扩一个副本/单实例重启/单副本金丝雀、遥测采集器重启、凭据重叠轮换。
表单不提供 JSON、shell 或任意 Patch 输入。配置项必须显式选择，版本/代次/UID 和命名空间
不能从标题或目标别名猜测；凭据仅填写受管引用，评审隐藏引用全文。
先读取当前候选的 ActionReadiness，
服务端分别给出动作定义、处理器、部署开关、目标支持、证据有效性、策略、审批、
独立资格与补偿九阶段的事实和阻断原因。此只读投影不调用 Execution Agent；
只有显式点击只读前置检查且服务端允许时才发起实际预检。界面不从角色、覆盖矩阵
或是否存在 Evidence 推断动作就绪。

人工诊断确认只确认保存的诊断依据。成功后刷新事件的当前修订，随后重新读取候选
状态；动作同意仍由绑定精确参数、范围、证据与有效期的不可变计划审批承担。
前置证据须绑定当前候选并通过服务端来源检查。未知资格或补偿能力不变成执行许可；
服务端可允许只读准备和草稿创建，同时阻断新的派发。已接受工作的精确回执核对
和历史读取保留原有语义，不重新准入执行。

身份、授权声明、事件、诊断修订、全局范围或时间窗变化会立即移除旧准备状态并
取消请求；目标或参数编辑也清理旧预检与计划结果，忽略不遵守取消信号的迟到响应。
再次显式预检会清除当前选中的旧证据与计划链接；新证据不能替换或续期历史计划的原绑定。
准备状态使用服务端有效期，刷新不会续期原始不可变证据。同一身份 token 续期
保留表单并更新后续请求凭据。服务端发现更晚修订时，可显式刷新诊断后再继续。
切换动作同样清除旧候选，不复用其它动作的预检。计划评审按固定版本白名单显示
真实请求参数、CAS 前置条件、服务端风险与保存的验证/补偿声明；未提供当前值时明确未知，
不虚构 before/after。旧版本、未识别字段或无法精确读取的计数仅保留元数据与只读深链接，
不提供任意 JSON 兜底。人工批准记录按计划与记录自身截止时间自动转为历史状态，
不会等待其它交互重新渲染，也不把未到期记录当执行授权或自动续期。

打开计划是一次显式目标范围选择：单一目标来自已授权不可变 Plan 的实际步骤，
可与事件的逻辑资源名称不同；多个目标需要集群范围。历史裸深链接仍可按授权对象
对齐，显式冲突不会被 UUID 绕过。计划页逐步读取同一准备投影，每批至多 16 步、
同时最多四个请求；所有步骤的服务端事实新鲜且满足时才启用派发入口，提交仍需
服务端再次认证、检查当前修订、审批与最终前置条件。

新预检证据的审计 JSON 只展示白名单绑定元数据，来源 MAC 与私密 Agent 内容不会
在 EvidenceDrawer 中展开；原有公开治理签名元数据不受影响。抽屉仍先验证元数据，
再由用户显式读取脱敏内容。工程 fixture 与浏览器通过不代表真实 IdP 或生产目标资格。

## 执行与效果观察

执行深链接分别展示接收回执、动作效果、保存的策略窗口与业务恢复事实。时间线仅使用
该执行实际返回的日志，不根据状态顺序补全早先步骤。`succeeded` 是保存的执行终态，
不能替代独立业务观测。每个验证记录保留结果与证明质量的区别，并标明旧记录、工程
合成夹具或实际读取路径；声明的目标版本不等于物理版本已获证明。

观察页显示服务端的策略摘要、稳定时长、样本数、源时间、年龄和间隔限制、缺失条件及
精确证据引用。未提供的数值保持未知，不填零。过期快照和读失败保留明确标注的历史，
当前事实失效；授权失败隐藏旧结果。身份、范围、绝对窗或执行变化取消旧请求，忽略
不遵守 AbortSignal 的迟到响应。SSE、周期读取与显式刷新共用串行只读协调，既不重派
动作，也不在浏览器推算窗口已经满足。人工接管和补偿效果来自实际服务端记录，本页
只提供既有审计与隔离记录的只读定位。

首次显式提交前，当前页签的 sessionStorage 仅保存身份与范围绑定、Plan/hash、前置
摘要和原幂等键，不保存 token、Grant 或动作原始参数；隐式默认时间窗同时固定到 URL。
响应丢失或刷新后，只能用相同选择器只读查找回执。`not_observed` 不是“未执行”的证明，
不会重新开启提交或换键重试。已接收的计划请求也可由授权只读列表恢复定位。存储被
禁用、绑定改变或结果不完整时，新提交保持关闭；服务端仍负责每次实际准入和认证。

## 认证配置

生产构建默认使用 OIDC，并在缺少 `VITE_SRE_OIDC_AUTHORITY` 或
`VITE_SRE_OIDC_CLIENT_ID` 时 fail closed。通用 UI 镜像在容器启动时将
公开的 OIDC 环境变量写入 `/runtime-config.js`，页面先加载配置再初始化认证。
同一个镜像可以在不同部署环境中使用，发布 Action 无需配置 OIDC GitHub Variables。

容器运行时支持以下公开配置：

| 环境变量 | 用途 |
| --- | --- |
| `VITE_SRE_OIDC_AUTHORITY` | 必填，认证服务的 Issuer URL |
| `VITE_SRE_OIDC_CLIENT_ID` | 必填，已注册的浏览器应用 Client ID |
| `VITE_SRE_OIDC_REDIRECT_URI` | 可选，默认 `<当前页面 origin>/auth/callback` |
| `VITE_SRE_OIDC_POST_LOGOUT_REDIRECT_URI` | 可选，默认当前页面 origin |
| `VITE_SRE_OIDC_SCOPE` | 可选，默认 `openid profile rocketmq:read rocketmq:diagnose rocketmq:model-governance` |

运行时配置优先于原有的 OIDC build arguments；构建参数仍兼容现有的自定义镜像。
重新创建容器即可应用新的环境变量，配置响应禁止缓存。
运行时配置仅包含上述字段，不接受认证模式、开发身份或 token。
认证层订阅 OIDC `UserLoaded`、`UserUnloaded` 和 token 过期事件。相同身份续期
更新后续 HTTP 凭据并保留工作区；身份或授权声明变化立即隔离旧页，首次会话读取的
晚到结果不会覆盖更新的认证事件。

UI 的身份和角色提示读取 OIDC SDK 返回的 ID token / UserInfo `profile`：
`rocketmq_tenant` 为字符串，`rocketmq_clusters` 为字符串数组，操作角色由顶层
`roles` 字符串数组提供。IdP 应向该 profile 签发与 API access token 权限一致的
租户、集群和角色声明。只在 access token 的 `realm_access` 或 `resource_access`
中提供角色不能满足当前 UI 的角色提示契约；UI 不自行解码 access token 补造角色，
也不扫描其他客户端的角色。缺少租户或集群声明时登录失败；缺少所需角色声明时，
相应控件保持关闭。例如，知识审阅需要 `operator`，租户全局知识审阅还需要
`sre-admin`。UI 中显示控件不授予权限，API 始终独立验证 access token 并重新检查
角色、范围和对象状态。

Keycloak 浏览器客户端可使用标准 **User Realm Role** mapper，将用户已分配的
realm roles 映射到 `roles`：启用 `multivalued`，并启用 ID token、access token
和 UserInfo claim。随仓
[`enterprise-realm.json`](../deploy/dev/enterprise-realm.json) 的
`rocketmq-sre-ui` 客户端提供此映射；它不硬编码角色，也不改变用户的角色分配。
若部署仅使用 API 客户端角色，应显式配置目标 API 的角色映射到该 profile，
不能借用其他客户端的角色。修改 IdP mapper 后通过正常登录取得新会话，再检查
角色控件和对应 API 的授权结果。

默认 Compose 与 Kind 开发 profile 会显式构建
`VITE_SRE_AUTH_MODE=development` 的 UI，并注入固定的 Phase 00
开发租户、集群和一次性 bearer fixture。该值不是生产密钥，且只有
Control Plane 以 `ROCKETMQ_SRE_DEV_AUTH=true` 启动时才有效，禁止用于
生产镜像。Phase 00 的 OAuth fixture 只支持 Connector 到 MCP 的
client credentials，不是浏览器 OIDC/PKCE Provider。

## 验证

```bash
npm ci
npm run check:api
npm run lint
npm run test -- --run
npm run test:e2e:security
npm run test:e2e:evidence
npm run build
```

`test:e2e:security` 使用真实 Chromium 和开发态 mock API 验证 Conversation
的 provisional、`preview_reset`、安全终态、Evidence 引用和只读执行资格。
完整脱敏报告由上层 `scripts/conversation-security-qualification.ps1` 生成，
不写入 UI 项目目录。

`test:e2e:evidence` 使用独立的 HTTP/OIDC Playwright 配置。API-shaped 合成
fixture 只控制 HTTP 响应，应用仍通过真实 HTTP client 发送认证头和 AbortSignal。
测试覆盖同调查两个修订的迟到质量、元数据与内容，以及续期、换身份、撤销授权、
退出、抽屉关闭回焦和旧内容清理。OIDC 模块包装仅在该 spec 的浏览器路由中生效，
向应用实际 UserManager 发标准合成事件；它不验证真实 IdP 刷新、签名或生产环境。
不更改原有 mock 安全测试。HTTP 浏览器产物默认写系统临时目录，也可设置
`ROCKETMQ_SRE_UI_HTTP_ARTIFACTS`；在 Docker 中执行时将该目录挂载到工作树外。
同一配置的 `investigation-runs.spec.ts` 使用真实 HTTP client 覆盖运行发现、创建、
旧幂等回执、刷新/历史导航、迟到运行响应和身份替换，还使用 Chromium 离线网络栈验证
读失败/恢复，以及服务端已接受后断开响应时同请求核对与较新快照保护；fixture 不代表
真实目标验证。
`execution-observation.spec.ts` 在明确的合成 HTTP 场景中覆盖接收后断开响应、刷新恢复
原请求、空回执继续阻断新写、只读定位接受回执，以及离线读取失败与恢复。此测试不
声称真实目标成功、独立业务恢复或生产执行资格。
本轮所有生成、测试、lint 和 build 在任务 Docker 环境中执行。

本次工作区改动的聚焦回归可运行：

```bash
npm run test -- --run src/context src/hooks src/data/SreDataContext.test.tsx src/data/SreDataContext.demo.test.tsx src/data/mockApi.test.ts src/features/investigations src/features/scope src/pages/InvestigationWorkspacePage.test.tsx src/pages/SupervisedExecutionPages.test.tsx src/pages/WorkflowPages.test.tsx src/router.test.tsx
npm run test -- --run src/features/fleet src/pages/OverviewPage.test.tsx src/pages/InvestigationsPage.test.tsx src/api/client.test.ts
npm run test -- --run src/features/investigation-runs src/pages/InvestigationWorkspacePage.test.tsx src/context/workspaceScope.test.ts
```

覆盖范围投影、裸旧链接、浏览器历史、对象冲突、身份撤销、token 续期、
迟到响应、同范围刷新、共享订阅与串行轮询，以及证据定位、脱敏和取消。

桌面端验收视口为 `1280×720`、`1440×900` 和 `1920×1080`。当前阶段不做
移动端专项适配，只保证窄屏不会破坏基础导航和内容访问。
