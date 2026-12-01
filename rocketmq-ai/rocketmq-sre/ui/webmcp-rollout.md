# RocketMQ SRE WebMCP 分租户发布与回退

浏览器从当前 UI 站点的 `/webmcp-policy.json` 读取发布策略。随镜像发布的[默认策略](public/webmcp-policy.json)保留已登录用户的事件队列读取；另外 41 个工具需要显式启用。各工具沿用登录身份、Control Plane 权限和当前页面的数据范围。工具名、返回字段及人工入口见[页面读取契约](webmcp-tools.md)。

## 为指定租户开通

下面是测试配置。将租户替换为已获准试点的实际 UUID，先启用值班台，再根据该域的验收结果增加其他域。修改开发服务器的 `ui/public/webmcp-policy.json` 可测试同一条 HTTP 发布路径。生产构建中的文件位于 `ui/dist/webmcp-policy.json`，容器中的位置为 `/usr/share/nginx/html/webmcp-policy.json`。

```json
{
  "enabled": true,
  "domains": ["duty"],
  "tenants": ["00000000-0000-4000-8000-000000000001"],
  "legacyIncidentQueue": true
}
```

| 字段 | 生效规则 |
| --- | --- |
| `enabled` | 必填布尔值。设为 `false` 后所有租户、所有域和既有队列都停止注册。 |
| `domains` | 必填数组。可选 `duty`、`investigations`、`changes`、`reliability`、`knowledge` 和 `settings`。采用侧栏所属域，含其详情和深链。 |
| `tenants` | 必填的 UUID 数组。新工具只对域和租户均命中的已认证会话开放。空数组不授予试点资格。 |
| `legacyIncidentQueue` | 可选布尔值，缺省为 `false`。设为 `true` 时，保留值班台既有的 `list_incident_queue` 读取；总开关优先。 |
| `tenantDomains` | 可选数组，按租户进一步缩小站点的域名单。每项含 `tenant`（必须已在 `tenants` 中）与 `domains`。租户未列入此数组时沿用站点域名单。租户域与站点域的交集生效，空数组可关闭该租户的新增工具。原队列例外仍由 `legacyIncidentQueue` 控制。 |

同一站点可以给两个试点团队开放不同的域。以下策略允许第一个租户读值班台，第二个租户读调查。要即时撤回调查域，从站点 `domains` 中移除 `investigations` 即可。租户条目按 UUID 忽略大小写去重，未知租户、重复条目或无效域会让整份策略失效。策略文件上限为 32,768 个字符。

```json
{
  "enabled": true,
  "domains": ["duty", "investigations"],
  "tenants": ["00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000002"],
  "tenantDomains": [
    {"tenant": "00000000-0000-4000-8000-000000000001", "domains": ["duty"]},
    {"tenant": "00000000-0000-4000-8000-000000000002", "domains": ["investigations"]}
  ],
  "legacyIncidentQueue": false
}
```

未知字段、未知域、类型错误、重复项、通配符或多于 512 个租户会使整份策略失效。文件对可访问 UI 的浏览器可见，只包含发布选择值。策略文件不得包含凭据或其他租户资料。

## 按批验收

| 发布维护者 | 先验收的任务 | 继续放量的依据 |
| --- | --- | --- |
| 值班台与调查维护者 | `duty` 的总览、队列和详情。试点启用 `investigations` 后在证据页核对元数据。 | 同一数据版本下，可见事件 ID、顺序、时间和缺证标志一致。换租户、对象或筛选后旧工具不能返回数据。 |
| 调查与知识维护者 | 调查的版本/窗口、消息查询和 `knowledge` 的已提交搜索。 | 验证新旧修订、无搜索结果和无权用户。快照工具新增业务请求为 0。 |
| 变更维护者 | `changes` 的审批状态、执行观测、审计和投递状态。 | 逐项对照页面。一次调用没有创建审批、执行、通知重试或报告。 |
| 可靠性与设置维护者 | `reliability` 的 Fleet、就绪度、巡检和覆盖矩阵；`settings` 的权限域。 | 至少使用单集群、多集群和拒绝访问三种身份。未知与过期状态保持可辨，切换区域和窗口后重新验证。 |

在每批记录产品版本、域、数据模式、浏览器版本和原生能力开关、已验证的只读角色及检查结果。分别复核启用和不支持 WebMCP 的浏览器。将 Demo、真实 Control Plane 与生产试点的结果分别登记。确认整域已验收后再将下一个租户加入名单。

## 更新部署、观察与回退

1. 在目标副本部署策略，使用 `curl -i https://<ui-host>/webmcp-policy.json` 检查响应体、HTTP 200 和 `Cache-Control: no-store`。仓库的 Nginx 配置为这个确切路径返回文件或 404。自建反向代理应同样绕过缓存，并确保各副本内容一致。
2. 页面上存在可用读取任务时，原生适配器每 10 秒重新读取一次；窗口获得焦点或再次可见时立即重读。读取超时为 4 秒。策略失效、响应失败、超时或解析失败会立即撤销现有注册；最后一次成功读取超过 15 秒后，执行入口也会拒绝旧授权。网络恢复后通过下一次有效读取恢复。无可用原生 API 的浏览器沿用手动界面。
3. 发现越权、业务写入或错误的投递状态时，从 `domains` 移除该域，或从 `tenants` 移除试点租户。要连同既有事件队列一并关闭值班台，还需将 `legacyIncidentQueue` 设为 `false`。公共层故障时设 `enabled: false`，保留必填数组。配置生效后，已发现的工具和在途读取都被撤销。用此前保存的工具对象验证调用已失效，再手动打开原页面验证值班流程。
4. 单文件 Docker bind mount、Kubernetes `subPath` 和镜像内文件可能仍指向旧内容。按实际挂载方式更新容器文件或重建 UI 副本，并从每个副本重新读取发布策略。修复后重跑原故障用例，仅恢复原试点范围。

当前标签页以 `rocketmq-sre:webmcp-activity` 自定义事件提供诊断。事件只包含 `domain`、`tool`、`outcome`、`count`，执行事件另附整数 `elapsedMs`。计数按页面运行期间的域、固定工具名和结果累加，刷新页面后归零。结果包括注册成功/失败（`registered`、`registration_failed`）、成功、取消、无效输入、权限拒绝、来源不可用（`succeeded`、`cancelled`、`invalid_input`、`denied`、`unavailable`）及公共层截断（`truncated`）。`denied` 区分 401、403、明确的范围拒绝或执行期间会话过期这类访问问题与来源故障；不会附带响应正文。策略撤销和主动取消计入 `cancelled`。浏览器在进入应用回调前拦截的调用由浏览器报告。应用不会向远端上报这些事件。

```javascript
window.addEventListener("rocketmq-sre:webmcp-activity", ({ detail }) => {
  const { domain, tool, outcome, count, elapsedMs } = detail;
  console.table([{ domain, tool, outcome, count, elapsedMs }]);
});
```
