# ferro

Cloud bursting for Rust: a distributed parallel map across AWS ECS/Fargate workers.

ferro runs a registered Rust function over a `Vec` of items on ECS Fargate
tasks and returns the results in input order. It stands in for a local
`items.into_iter().map(f).collect::<Vec<_>>()` when the work is too large for
one machine. Your own binary is the worker: register functions at startup,
check for worker mode, then call `ferro::map`. ferro serializes the items as
JSON, uploads them to S3 in chunks, starts one Fargate task per chunk running
the same binary, and collects the results.

## Install

The crates.io name `ferro` belongs to an unrelated crate, so add ferro as a git
dependency:

```sh
cargo add --git https://github.com/scttfrdmn/ferro ferro
```

See [Installation](installation.md) for the full requirements, including the
Tokio runtime and the burst-core setup.

## Quick example

```rust
use ferro::{is_worker, map, register, run_worker, MapOptions};
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
struct Item { value: f64 }

#[derive(Debug, Serialize, Deserialize)]
struct Output { squared: f64 }

fn square(item: Item) -> Result<Output, String> {
    Ok(Output { squared: item.value * item.value })
}

#[tokio::main]
async fn main() {
    // Register every function before the worker check.
    register!("square", square);

    // In an ECS task this binary runs the worker and exits.
    if is_worker() {
        std::process::exit(run_worker().await);
    }

    let items: Vec<Item> = (0..1000).map(|i| Item { value: i as f64 }).collect();

    let results: Vec<Output> = map(
        "square",
        items,
        MapOptions::new()
            .workers(20)
            .image_uri("123456789012.dkr.ecr.us-west-2.amazonaws.com/my-image:latest"),
    )
    .await
    .unwrap();

    println!("Processed {} items", results.len());
}
```

`image_uri` names a container image that runs this binary. ferro does not build
images; see [Architecture](architecture.md#worker-image).

## How it fits

ferro is the Rust client of [burst-core](https://burst-core.dev/). The
burst-core CLI provisions the shared AWS resources (S3 bucket, IAM roles, ECS
cluster) and writes `~/.burst/config.json`, which ferro reads. Workers run as
ECS Fargate tasks in your own AWS account, and session data lives in your S3
bucket under the same `sessions/{session_id}/` layout the other burst libraries
use.

Part of the [burst family](https://burst-core.dev/).
