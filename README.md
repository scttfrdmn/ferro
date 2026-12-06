# ferro

Cloud bursting for Rust — distributed parallel map via AWS ECS/Fargate.

Part of the [burst family](https://github.com/scttfrdmn/burst-core): the same pattern across Go (`aji`), Python (`adder`), TypeScript (`stet`), Julia (`Fatou.jl`), and now Rust (`ferro`).

**Your binary IS the worker.** Register functions, check for worker mode at startup, push the binary's worker image with `ferro::setup`, then call `ferro::map` to distribute work across Fargate.

## Install

```toml
[dependencies]
ferro = "0.1"
tokio = { version = "1", features = ["full"] }
serde = { version = "1", features = ["derive"] }
```

## Quick start

```rust
use ferro::{map, register, is_worker, run_worker, MapOptions, SetupOptions};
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
    // 1. Register all functions before the worker check
    register!("square", square);

    // 2. Worker mode: same binary, driven by ECS env vars
    if is_worker() {
        std::process::exit(run_worker().await);
    }

    // 3. Build and push this binary's worker image (a no-op once it is in ECR)
    ferro::setup(SetupOptions::new()).await.unwrap();

    // 4. Normal application code — call map() to burst
    let items: Vec<Item> = (0..1000).map(|i| Item { value: i as f64 }).collect();

    let results: Vec<Output> = map(
        "square",
        items,
        MapOptions::new()
            .workers(20)
            .cpu(1)
            .memory_gb(2)
            .timeout(300),
    )
    .await
    .unwrap();

    println!("Processed {} items", results.len());
}
```

## Worker image

Your binary is the worker. `ferro::setup()` packages it into a container image and pushes it to ECR. Call it from the same binary that calls `map`, before the first `map`. When the image is already in ECR, it only does one lookup.

```rust
// After the is_worker() check, before map():
ferro::setup(ferro::SetupOptions::new()).await?;
```

The image is `{ecr_base_uri}/burst-workers-rust:{env_hash}-{arch}`:

- `env_hash` identifies the running binary: the SHA-256 of its path, modification time and size, as aji computes it. Rebuilding the binary changes it, so the next `setup()` builds a new image. It is written to the session manifest.
- `arch` is `amd64` (default) or `arm64`. Pass the same value to `SetupOptions::arch` and `MapOptions::arch`.
- The image is `gcr.io/distroless/static:nonroot` with the binary at `/worker` and the entrypoint `["/worker", "--ferro-worker"]`.

`setup()` needs Docker (or Podman) and a statically linked Linux build of your program. It uses, in order:

1. `SetupOptions::binary_path(path)`: a build you made, e.g. with `cross build --release --target x86_64-unknown-linux-musl`;
2. the running binary, if it already is a static Linux build for the architecture;
3. `cargo build --release --target x86_64-unknown-linux-musl` (or `aarch64-...` for arm64) for the running binary's `--bin` or `--example`, using `cargo zigbuild` when [cargo-zigbuild](https://github.com/rust-cross/cargo-zigbuild) is installed. The crate is the first directory above the binary with a `Cargo.toml`, or `SetupOptions::manifest_dir`. Cross-compiling needs the target installed (`rustup target add x86_64-unknown-linux-musl`) and a linker for it. On macOS, cargo-zigbuild is the simplest way to get one.

`map` looks the image up before writing anything. If it is missing, `map` returns `FerroError::Setup` with step `verify ECR image`. To use an image you build yourself, pass `MapOptions::image_uri`. It must run your binary with `--ferro-worker` or `BURST_WORKER=1`.

## Config

ferro reads `~/.burst/config.json` (or `$BURST_CONFIG_PATH`):

```json
{
  "region": "us-west-2",
  "s3_bucket": "burst-us-west-2",
  "ecs_cluster": "burst-cluster",
  "ecr_base_uri": "123456789012.dkr.ecr.us-west-2.amazonaws.com",
  "execution_role_arn": "arn:aws:iam::123456789012:role/burst-execution-role",
  "task_role_arn": "arn:aws:iam::123456789012:role/burst-task-role",
  "default_workers": 10,
  "default_cpu": 2,
  "default_memory_gb": 4,
  "backend": "fargate",
  "spot": false,
  "fargate_quota_vcpu": 4000
}
```

Run `burst-core setup` (from the [burst-core](https://github.com/scttfrdmn/burst-core) CLI) to create this file and provision AWS resources.

## MapOptions builder

```rust
MapOptions::new()
    .workers(20)       // number of ECS tasks
    .cpu(2)            // vCPUs per task (Fargate valid values: 1,2,4,8,16)
    .memory_gb(4)      // GB RAM per task
    .spot(true)        // use Fargate Spot (cheaper, interruptible)
    .max_cost(5.0)     // abort if estimated cost > $5/hr
    .timeout(600)      // seconds before FerroError::Timeout
    .region("us-east-1")
    .arch("arm64")     // Graviton workers; default "x86_64"
    .image_uri("123.dkr.ecr.us-west-2.amazonaws.com/my-image:latest") // instead of ferro::setup()'s image
```

## Reusing config with Pool

```rust
let pool = ferro::Pool::new(MapOptions::new().workers(10)).await?;

// Reuse across multiple calls — config loaded once
let r1: Vec<Output> = pool.map("square", batch1).await?;
let r2: Vec<Output> = pool.map("square", batch2).await?;
```

## Error handling

```rust
use ferro::FerroError;

match ferro::map("square", items, opts).await {
    Ok(results) => { /* all succeeded */ }
    Err(FerroError::Partial { results, errors, failed, succeeded }) => {
        eprintln!("{failed} items failed, {succeeded} succeeded");
        // results[i] is Some(val) for successes, None for failures
        // errors[i]  is Some("msg") for failures, None for successes
    }
    Err(FerroError::Timeout { session_id }) => {
        eprintln!("timed out: session {session_id}");
    }
    Err(e) => eprintln!("error: {e}"),
}
```

## S3 protocol

ferro is wire-compatible with all burst family libraries. Session files follow this layout:

```
sessions/{session_id}/manifest.json
sessions/{session_id}/tasks/task-0000.task
sessions/{session_id}/tasks/task-0000.result
sessions/{session_id}/tasks/task-0000.status
```

Session IDs use the `rs-` prefix: `rs-20240115-a1b2c3d4`.

## License

Apache-2.0
