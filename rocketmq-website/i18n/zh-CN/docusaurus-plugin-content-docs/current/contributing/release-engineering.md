---
title: "发行工程"
---

仓库定义了社区分发、核心包范围及部署资产。本页解释这些部分如何协作，以及文档应如何描述它们；不宣布已发布版本，也不执行发布。产品身份和排除范围参见[发行范围](../overview/release-scope.md)。

## 遵循声明的范围

发布工作流从根工作区的 32 个成员中选择 30 个包发布到 crates.io，包括 `scripts/core-release-scope.json` 中标记为 `registry-publish` 的 29 个核心包，以及额外选入的 `rocketmq-dashboard-common`。`rocketmq-dashboard-storage` 和 `rocketmq-lab` 均设置了 `publish = false`。Admin CLI 归档包含 `rocketmq-lab` 可执行文件。独立的 Dashboard、MCP 和 SRE 产品各有自己的构建与部署文档。

发行身份为 `RocketMQ Rust Community Distribution`，身份类别是 `unofficial-community`，且 `official_apache_release: false`。发行说明和下载内容应一致使用该身份。采用 Apache 2.0 许可证，不代表产物是 Apache 项目的官方发行版。

## 使用 Cargo 打包注册表 crate

如需在本地检查工作区的包归档，请在仓库根目录运行以下命令。

```bash
cargo package --workspace --locked --no-verify
```

发布范围包括 Admin CLI、Admin TUI、存储检查工具和 Dashboard common。该命令在本地生成包归档。Cargo 会从发布的 manifest 中去掉仅声明 path 的同级开发依赖，并根据普通依赖和构建依赖确定发布顺序。

## 同步维护发行与网站文档

1. **选择文档对象。** 确认是源码搭建、注册表包还是独立产品，明确版本和 feature 假设。
2. **描述实际变化。** 覆盖行为、配置默认值、公共 API、协议/存储兼容性及迁移影响。对应边界复用 [Java 迁移](../migration/java-to-rust.md)、[Rust API 迁移](../migration/rust-api.md)和[升级回滚](../operations/upgrade-rollback.md)。
3. **区分能力与观察。** 已注册命令、声明目标或矩阵场景属于实现事实。运行或恢复成功需要实际观察及其范围。
4. **更新两种语言。** 保持页面 ID、命令、配置键、单位和图示语义一致，并明确标注描述开发中源码的内容。
5. **产物存在后更新安装链接。** 指向实际产物与说明，再检查相关网站路由和示例。避免推测下载 URL 或笼统声明生产就绪。

文档工作不需要指纹流程、固定工作副本、新审批阶段或额外 CI 门禁。

## 源码参考

- [核心包范围](https://github.com/mxsm/rocketmq-rust/blob/main/scripts/core-release-scope.json)和[发行身份](https://github.com/mxsm/rocketmq-rust/blob/main/distribution/release-identity.json)。
