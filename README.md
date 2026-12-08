# Flare Server Core

English · [Simplified Chinese](README.zh-CN.md)

> ## ⚠ Clone this next to its sibling repos

This crate depends on `flare-im-core-protocol` and `flare-im-core-protocol-grpc` by **path**, at `../flare-im-core-protocol` and `../flare-im-core-protocol-grpc`. Cloning this
repository on its own does not build — `cargo metadata` fails before it reaches your
code, with an error naming an internal workspace member that tells you nothing about
the real cause.

```bash
mkdir flare && cd flare
git clone https://github.com/flare-im/flare-im-core-protocol.git
git clone https://github.com/flare-im/flare-im-core-protocol-grpc.git
git clone https://github.com/flare-im/flare-im-server-runtime.git
cd flare-im-server-runtime && cargo check
```


## Integration Boundary

The open-source stack provides business-neutral messaging and pluggable authentication. Use the Core quickstart with a locally signed token or integrate your identity service through the Core authentication contract. Flare IM provides account, contact and group features in a separate stack. See [Governance](.github/GOVERNANCE.md) for the boundary.


[![Crates.io](https://img.shields.io/crates/v/flare-im-server-runtime.svg)](https://crates.io/crates/flare-im-server-runtime)
[![Documentation](https://docs.rs/flare-im-server-runtime/badge.svg)](https://docs.rs/flare-im-server-runtime)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-1.94%2B-orange.svg)](https://www.rust-lang.org/)

`flare-im-server-runtime` is the server-side infrastructure toolkit used by Flare IM
services. It packages reusable runtime, transport, messaging, authentication,
context propagation, service discovery, telemetry, and error-handling building
blocks into a small set of composable crates.

The package is business-neutral: it does not own IM product rules, inbox sync
policy, moderation, or app-specific workflows. Those belong in application
services and higher-level domain crates.

API documentation: [docs.rs/flare-im-server-runtime](https://docs.rs/flare-im-server-runtime)

## Installation

```toml
[dependencies]
flare-im-server-runtime = "1.0.0"
```

Feature-focused examples:

```toml
# HTTP + auth + telemetry
flare-im-server-runtime = { version = "1.0.0", features = ["http", "auth", "telemetry"] }

# gRPC service with discovery
flare-im-server-runtime = { version = "1.0.0", features = ["grpc", "discovery"] }

# Eventing and MQ integrations
flare-im-server-runtime = { version = "1.0.0", features = ["nats", "kafka"] }

# Everything
flare-im-server-runtime = { version = "1.0.0", features = ["full"] }
```

It is one crate. Its modules:

| Module | Purpose |
|--------|---------|
| `base` | Context, errors, IDs, and shared types. |
| `config` | Layered configuration loading: files, environment overrides, secret references and startup validation. |
| `lifecycle` | Service lifecycle, task orchestration, health, shutdown, and state tracking. |
| `infra` | KV, token validation, auth helpers, and telemetry setup. |
| `transport` | HTTP, gRPC, service discovery, and transport middleware. |
| `messaging` | Event bus, topic bus, NATS, Kafka, producers, consumers, and retry helpers. |
| `gateway` | Descriptor-driven HTTP gateways and signed gRPC admission (feature `gateway`). |

The crate root also re-exports the items most services use, such as `FlareError`, `Context` and `ServiceRuntime`.

## Feature Flags

| Feature | Description |
|---------|-------------|
| `http` | Axum HTTP helpers, response models, and middleware. |
| `grpc` | Tonic gRPC client/server context utilities and middleware. |
| `discovery` | Service discovery and client-side service selection. |
| `nats` | NATS JetStream producer/consumer support. |
| `kafka` | Kafka producer/consumer support. |
| `kv` | Infrastructure KV abstractions. |
| `auth` | Token validation, principal model, and composite validators. |
| `telemetry` | Tracing subscriber and OpenTelemetry helpers. |
| `postgres` / `redis` | SQLx and Redis error conversions; PostgreSQL acquisition observation. |
| `proto` | Optional bridge to `flare-im-core-protocol` structured payloads. |
| `gateway` | The `gateway` module. |
| `full` | Enables all public server-core capabilities. |

Default features: `postgres`, `redis`, `kv`, `auth`, `telemetry`, `redis-auth`, `mq`, `eventbus`.

## Architecture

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

## Runtime Example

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

## Context And Errors

```rust
use flare_im_server_runtime::{Context, ErrorBuilder, ErrorCode, Result};

fn require_app(ctx: &Context) -> Result<&str> {
    ctx.app_id().ok_or_else(|| {
        ErrorBuilder::new(ErrorCode::ConfigurationError, "app is required").build_error()
    })
}
```

## Release Verification

For package-level checks:

```bash
cargo test --all-features
RUSTDOCFLAGS="-D warnings" cargo doc --all-features --no-deps
cargo package
```

Tests that need a running service are marked `#[ignore = "requires ..."]`, so the
command above reports them as ignored, never as passed. Today these are the etcd
(`localhost:2379`) and Consul (`localhost:8500`) discovery backend tests. Run them
explicitly with `cargo test --features discovery --test etcd_backend_test -- --ignored`
(or `consul_backend_test`); an unreachable service fails the test instead of
skipping it. New tests that need external services follow the same rule.

Publish `flare-im-core-protocol` and `flare-im-core-protocol-grpc` first: `cargo package` verifies this crate against their published versions.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).

---

## Next Steps

| Goal | Start here |
| --- | --- |
| Start a Core messaging server | [Core quickstart](https://github.com/flare-im/flare-im-core-server/blob/main/docs/QUICKSTART.md) |
| Connect your own identity provider | [Core authentication and token issuance](https://github.com/flare-im/flare-im-core-server/blob/main/docs/AUTH-TOKEN-ISSUANCE.md) |
| Add business rules around messaging | [Core hook contract](https://github.com/flare-im/flare-im-core-server/blob/main/docs/HOOK-PLUGIN-CONTRACT.md) |
| Build an IM interface | [Flare UI](https://github.com/flare-im/flare-im-design) |
| Report a security issue | [Security policy](.github/SECURITY.md) |

## Identity and Business Features

The open-source Core provides messaging infrastructure. You can connect your own identity and business logic through the Core authentication and hook contracts. Flare IM is maintained separately and provides accounts, contacts, group management, and moments. See the [Core governance policy](https://github.com/flare-im/flare-im-core-server/blob/main/.github/GOVERNANCE.md) for the open-source boundary.

## Where to Extend the Stack

Use this repository for infrastructure shared by server processes. [Core](https://github.com/flare-im/flare-im-core-server) owns messaging behavior, and [Plugin DevKit](https://github.com/flare-im/flare-im-plugin-sdk) owns the public plugin host contract.
