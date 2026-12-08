# Flare Server Core

[English](README.md) · 简体中文

> ## ⚠ 请与同级仓库一起 clone

本 crate 通过**路径依赖**引用 `../flare-im-core-protocol` 和 `../flare-im-core-protocol-grpc`。单独 clone 这一个仓是编译不过的——
`cargo metadata` 在读到你的代码之前就会失败，而报错指向一个内部工作区成员，
完全看不出真正的原因。

```bash
mkdir flare && cd flare
git clone https://github.com/flare-im/flare-im-core-protocol.git
git clone https://github.com/flare-im/flare-im-core-protocol-grpc.git
git clone https://github.com/flare-im/flare-im-server-runtime.git
cd flare-im-server-runtime && cargo check
```


> ## ℹ 这是通信基础设施，不是开箱即用的 IM 产品
>
> 说在前面，免得你 clone 完才发现登不上去：**开源部分不含账号体系**
> （没有注册登录、好友关系、群角色/审批/禁言、朋友圈）。
>
> 但它自带完整且可插拔的鉴权契约，两条路都在开源侧：
>
> - **`CoreJwtTokenValidator`** —— 本地验 JWT。手签一个 token 就能跑起来做
>   demo / POC，**不需要任何用户体系**。
> - **`HttpHookTokenValidator`** —— 把 token POST 到你自己的接口，
>   **这是接入自有用户体系的入口**。
>
> 业务规则同理：`flare-im-core-server/crates/flare-im-core-hooks` 提供 9 个扩展点
> （PreSend / PostSend / Delivery / Recall / MessageRead / MessageReaction /
> ConversationLifecycle / ConversationMember / GetConversationParticipants）。
>
> 要上生产，你需要自行实现用户体系并按上述契约接入 —— 与 Sendbird /
> Twilio Conversations 的「自带身份」模型一致，区别是 Flare 可自托管、
> 协议与核心可审计。
>
> 边界详情见 [GOVERNANCE.md](.github/GOVERNANCE.md)。


[![Crates.io](https://img.shields.io/crates/v/flare-im-server-runtime.svg)](https://crates.io/crates/flare-im-server-runtime)
[![Documentation](https://docs.rs/flare-im-server-runtime/badge.svg)](https://docs.rs/flare-im-server-runtime)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-1.94%2B-orange.svg)](https://www.rust-lang.org/)

`flare-im-server-runtime` 是 Flare IM 各项服务所使用的服务端基础设施工具包。它把可复用的
运行时、传输、消息、鉴权、上下文传播、服务发现、遥测以及错误处理等构建块，打包成
一组小而可组合的 crate。

本包与业务无关：它不承载 IM 产品规则、收件箱同步策略、内容审核或应用专属的工作流。
这些应归属于应用服务和更上层的领域 crate。

API 文档：[docs.rs/flare-im-server-runtime](https://docs.rs/flare-im-server-runtime)

## 安装

```toml
[dependencies]
flare-im-server-runtime = "1.0.0"
```

按功能聚焦的示例：

```toml
# HTTP + 鉴权 + 遥测
flare-im-server-runtime = { version = "1.0.0", features = ["http", "auth", "telemetry"] }

# 带服务发现的 gRPC 服务
flare-im-server-runtime = { version = "1.0.0", features = ["grpc", "discovery"] }

# 事件与 MQ 集成
flare-im-server-runtime = { version = "1.0.0", features = ["nats", "kafka"] }

# 全部功能
flare-im-server-runtime = { version = "1.0.0", features = ["full"] }
```

它是一个 crate，包含这些模块：

| 模块 | 用途 |
|------|------|
| `base` | 上下文、错误、ID 以及共享类型。 |
| `config` | 分层配置加载：文件、环境变量覆盖、密钥引用和启动校验。 |
| `lifecycle` | 服务生命周期、任务编排、健康检查、优雅关闭以及状态追踪。 |
| `infra` | KV、token 校验、鉴权辅助工具以及遥测配置。 |
| `transport` | HTTP、gRPC、服务发现以及传输中间件。 |
| `messaging` | 事件总线、主题总线、NATS、Kafka、生产者、消费者以及重试辅助工具。 |
| `gateway` | 描述驱动的 HTTP 网关和签名 gRPC 准入（feature `gateway`）。 |

crate 根还再导出了多数服务要用的类型，如 `FlareError`、`Context`、`ServiceRuntime`。

## 功能开关（Feature Flags）

| Feature | 说明 |
|---------|-------|
| `http` | Axum HTTP 辅助工具、响应模型以及中间件。 |
| `grpc` | Tonic gRPC 客户端/服务端上下文工具以及中间件。 |
| `discovery` | 服务发现以及客户端侧的服务选择。 |
| `nats` | NATS JetStream 生产者/消费者支持。 |
| `kafka` | Kafka 生产者/消费者支持。 |
| `kv` | 基础设施 KV 抽象。 |
| `auth` | Token 校验、principal 模型以及组合校验器。 |
| `telemetry` | Tracing subscriber 以及 OpenTelemetry 辅助工具。 |
| `postgres` / `redis` | SQLx 与 Redis 错误转换；PostgreSQL 连接获取观测。 |
| `proto` | 到 `flare-im-core-protocol` 结构化载荷的可选桥接。 |
| `gateway` | `gateway` 模块。 |
| `full` | 启用所有公开的 server-core 能力。 |

默认 feature：`postgres`、`redis`、`kv`、`auth`、`telemetry`、`redis-auth`、`mq`、`eventbus`。

## 架构

```text
Application service
      |
flare-im-server-runtime        one crate; features pick the modules' optional parts
      |
+--------------------+----------------------+---------------------+
| base               | lifecycle            | infra               |
| context/errors/id  | lifecycle/tasks      | auth/kv/telemetry   |
+--------------------+----------------------+---------------------+
| config             | transport            | messaging           |
| layered config     | HTTP/gRPC/discovery  | eventbus/MQ/NATS/Kafka |
+--------------------+----------------------+---------------------+
| gateway (feature)  descriptor-driven HTTP gateways, signed gRPC admission |
+--------------------------------------------------------------------------+
```

## 运行时示例

```rust,no_run
use flare_im_server_runtime::ServiceRuntime;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    ServiceRuntime::new("gateway")
        .with_address("0.0.0.0:8080".parse()?)
        .add_spawn("worker", async { Ok(()) })
        .run()
        .await?;

    Ok(())
}
```

## 上下文与错误

```rust
use flare_im_server_runtime::{Context, ErrorBuilder, ErrorCode, Result};

fn require_app(ctx: &Context) -> Result<&str> {
    ctx.app_id().ok_or_else(|| {
        ErrorBuilder::new(ErrorCode::ConfigurationError, "app is required").build_error()
    })
}
```

## 发布校验

包级别的检查：

```bash
cargo test --all-features
RUSTDOCFLAGS="-D warnings" cargo doc --all-features --no-deps
cargo package
```

需要外部服务的用例统一标 `#[ignore = "requires ..."]`，上面的命令把它们记为 ignored，不会记为
passed。目前只有 etcd（`localhost:2379`）与 Consul（`localhost:8500`）两个服务发现后端的用例。
用 `cargo test --features discovery --test etcd_backend_test -- --ignored`（或
`consul_backend_test`）显式运行；服务不可达时直接失败，不会跳过。新增需要外部服务的用例照此写。

先发布 `flare-im-core-protocol` 和 `flare-im-core-protocol-grpc`：`cargo package` 会用它们的已发布版本验证本 crate。

## 许可证

基于 [Apache License, Version 2.0](LICENSE) 授权。

---

## 下一步

| 想做什么 | 去哪里 |
|---|---|
| **五分钟跑起来** | [QUICKSTART](https://github.com/flare-im/flare-im-core-server/blob/main/docs/QUICKSTART.zh-CN.md) —— 起服务、手签 token、调通接口，**不需要自建用户体系** |
| 接入自己的用户系统 | 实现 `TokenValidator`（`CoreJwtTokenValidator` 本地验签 / `HttpHookTokenValidator` 调你的接口） |
| 加自己的业务规则 | `flare-im-core-hooks` 的 9 个扩展点：PreSend / PostSend / Delivery / Recall / MessageRead / MessageReaction / ConversationLifecycle / ConversationMember / GetConversationParticipants |
| 做界面 | [`@flareim/design-vue`](https://www.npmjs.com/package/@flareim/design-vue) —— 107 个组件，四端一致的契约 |
| 报安全问题 | [SECURITY.md](.github/SECURITY.md)，**请勿开公开 issue** |

## 需要账号体系与业务能力时

开源部分是**通信基础设施**。如果你需要的是现成的账号、好友关系、群治理（角色 / 入群审批 / 禁言）、朋友圈，
这些在商业模块里 —— 自研这一层通常要数月，且都是与通信无关的重复劳动。

企业场景另有 SSO / 组织架构 / 审计导出 / 数据驻留 / SLA 支持。

咨询：`flare1522@163.com`

> 边界划分与不变承诺见 [GOVERNANCE](https://github.com/flare-im/flare-im-core-server/blob/main/.github/GOVERNANCE.md)。
> 简言之：**已开源的不会被收回，鉴权与 hooks 契约永远开源、不会为逼迫付费而阉割。**

## 扩展入口

本仓负责服务进程复用的基础设施。[Core](https://github.com/flare-im/flare-im-core-server) 负责消息行为，[插件 DevKit](https://github.com/flare-im/flare-im-plugin-sdk) 负责公开插件宿主契约。
