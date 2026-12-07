# Installation

## Requirements

| Requirement | Detail |
|---|---|
| Rust | Edition 2021. `Cargo.toml` declares no `rust-version` (no stated MSRV); CI tests on stable Rust. |
| Async runtime | Tokio. `map`, `map_tolerant`, `Pool` and `run_worker` are `async fn`s that use `tokio::spawn` and `tokio::time::sleep`, so they must run inside a Tokio runtime, for example under `#[tokio::main]`. |
| Serialization | Item and result types implement serde's `Serialize` / `Deserialize`. They travel as JSON. |
| AWS | An account set up with `burst-core setup`, AWS credentials the AWS SDK for Rust can find, and a default VPC in the region. |
| Worker image | A Linux container image in ECR whose entrypoint runs your binary. ferro does not build it; see [Architecture](architecture.md#worker-image). |

ferro defines no Cargo features (`[features] default = []`). It always pulls in
`tokio` (with `full`), `aws-config`, `aws-sdk-s3`, `aws-sdk-ecs` and
`aws-sdk-ec2`.

## Add ferro to your crate

!!! warning "Do not use `cargo add ferro`"
    The crates.io name `ferro` belongs to an unrelated text editor, so
    `cargo add ferro` or `ferro = "0.1"` installs the wrong crate. This ferro is
    not on crates.io. Use the git dependency below until the naming question in
    [scttfrdmn/ferro#5](https://github.com/scttfrdmn/ferro/issues/5) is resolved.

```sh
cargo add --git https://github.com/scttfrdmn/ferro ferro
cargo add tokio --features full
cargo add serde --features derive
```

Or edit `Cargo.toml` directly:

```toml
[dependencies]
ferro = { git = "https://github.com/scttfrdmn/ferro" }
tokio = { version = "1", features = ["full"] }
serde = { version = "1", features = ["derive"] }
```

A bare git dependency tracks the default branch. To pin a release, add a tag
from the [releases page](https://github.com/scttfrdmn/ferro/releases), for
example `ferro = { git = "https://github.com/scttfrdmn/ferro", tag = "v0.2.0" }`,
or pin a commit with `rev = "<sha>"`.

## burst-core CLI

ferro does not provision AWS resources. Install the `burst-core` CLI first:
[burst-core.dev/installation](https://burst-core.dev/installation/).

## AWS setup

Run `burst-core setup` once per account and region. It creates the S3 bucket,
IAM roles and ECS cluster and writes `~/.burst/config.json`:
[burst-core.dev/setup](https://burst-core.dev/setup/).

ferro reads that file at the start of every `map` call (or once per `Pool`).
Set `BURST_CONFIG_PATH` to use a different file. If the file is missing,
`map` returns `FerroError::Config` with a message that says to run
`burst-core setup`.

ferro loads AWS credentials and region through the AWS SDK for Rust's default
provider chain (`aws_config::defaults`). The `region` from the config file, or
from `MapOptions::region`, is used only when that chain finds no region of its
own; see [`MapOptions::region`](api.md#mapoptions-region).

Workers launch into the default VPC's subnets with a public IP and a security
group named `default` (see [Architecture](architecture.md#ecs-launch)). Without
a default VPC, `map` returns `FerroError::Setup`.
