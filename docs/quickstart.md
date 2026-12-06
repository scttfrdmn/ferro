# Quickstart

This walk-through builds one binary that both submits work and runs as the
worker. It assumes `burst-core setup` has written `~/.burst/config.json` (see
[Installation](installation.md)) and that you have pushed a worker image that
runs this binary (see [Architecture](architecture.md#worker-image)).

## 1. Define the item types and the function

Items and results are any types that serde can turn into and out of JSON. The
function takes one item and returns `Ok(result)` or `Err(message)`. It is a
plain synchronous `fn` or closure; ferro cannot register `async` functions.

```rust
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
struct Item { value: f64 }

#[derive(Debug, Serialize, Deserialize)]
struct Output { squared: f64 }

fn square(item: Item) -> Result<Output, String> {
    if item.value < 0.0 {
        return Err(format!("negative input: {}", item.value));
    }
    Ok(Output { squared: item.value * item.value })
}
```

Return a non-empty message in `Err`. ferro treats an empty error string as
success.

## 2. Register, then check for worker mode

Register every function under a name before the worker check. Inside an ECS
task, `is_worker()` returns `true` (ferro sets `BURST_WORKER=1` in the task
definition), and `run_worker()` processes one chunk and returns the process exit
code.

```rust
use ferro::{is_worker, register, run_worker};

#[tokio::main]
async fn main() -> ferro::Result<()> {
    register!("square", square);

    if is_worker() {
        std::process::exit(run_worker().await);
    }

    // Normal application code continues below.
    Ok(())
}
```

`is_worker()` also returns `true` when `--ferro-worker` is among the
command-line arguments.

## 3. Map over the items

`map` takes the registered name, a `Vec` of items, and a `MapOptions`. Unset
options fall back to the config file (`default_workers`, `default_cpu`,
`default_memory_gb`, and so on).

```rust
use ferro::{map, MapOptions};

let items: Vec<Item> = (0..1000).map(|i| Item { value: i as f64 }).collect();

let opts = MapOptions::new()
    .workers(20)
    .cpu(1)
    .memory_gb(2)
    .timeout(300)
    .image_uri("123456789012.dkr.ecr.us-west-2.amazonaws.com/my-image:latest");

let results: Vec<Output> = map("square", items, opts).await?;
println!("Processed {} items", results.len());
```

ferro splits the 1000 items into 20 chunks, uploads one task file per chunk,
starts 20 Fargate tasks, polls S3 every 2 seconds until every task reports a
terminal status, then downloads the results.

## 4. Read the results

`results[i]` is the output for `items[i]`. The `Vec` has the same length and
order as the input.

## 5. Handle partial failures

If any item's function returns `Err`, `map` returns `FerroError::Partial`. It
carries the raw results and errors, both in input order:

```rust
use ferro::FerroError;

match map::<Item, Output>("square", items, opts).await {
    Ok(results) => println!("all {} succeeded", results.len()),
    Err(FerroError::Partial { errors, failed, succeeded, .. }) => {
        eprintln!("{failed} items failed, {succeeded} succeeded");
        for (i, err) in errors.iter().enumerate() {
            if let Some(msg) = err {
                eprintln!("item {i}: {msg}");
            }
        }
    }
    Err(FerroError::Timeout { session_id }) => {
        eprintln!("timed out: session {session_id}");
    }
    Err(e) => eprintln!("error: {e}"),
}
```

In `Partial`, `results` is `Vec<Option<serde_json::Value>>`: `Some(value)` for
successes, `None` for failures. Deserialize the values yourself if you need them
typed.

To get typed results with gaps instead of an error, use `map_tolerant`. It
returns `None` for each failed item and drops the error messages:

```rust
use ferro::map_tolerant;

let results: Vec<Option<Output>> = map_tolerant("square", items, opts).await?;
for (i, r) in results.iter().enumerate() {
    match r {
        Some(out) => println!("{i}: {}", out.squared),
        None => eprintln!("{i}: failed"),
    }
}
```

`MapOptions::new().tolerant(true)` has the same effect on how failures are
collected, but `map` still returns `Vec<U>`, so a failed item then surfaces as a
`FerroError::Aws` ("result[i] is null ..."). Use `map_tolerant` for tolerant
runs.

Infrastructure failures (S3, ECS, config) are `Err` in both functions.

## 6. Reuse the config with `Pool`

`Pool` loads the config once and reuses the same options for every call:

```rust
use ferro::Pool;

let pool = Pool::new(
    MapOptions::new()
        .workers(10)
        .image_uri("123456789012.dkr.ecr.us-west-2.amazonaws.com/my-image:latest"),
)
.await?;

let r1: Vec<Output> = pool.map("square", batch1).await?;
let r2: Vec<Option<Output>> = pool.map_tolerant("square", batch2).await?;
```

Per-call option overrides are not supported. Create another `Pool` for
different options.

## 7. Timeouts and cost ceiling

- `timeout(secs)` makes `map` return `FerroError::Timeout { session_id }` once
  `secs` seconds pass without every task finishing. The default (`0`) waits
  forever, and a worker that dies before writing its status file leaves `map`
  polling indefinitely, so set a timeout. On timeout ferro does not stop the ECS
  tasks or delete the session's S3 files.
- `max_cost(usd)` compares an hourly estimate against `usd` before anything is
  uploaded or launched and returns `FerroError::CostLimit { limit, estimated }`
  if the estimate is higher. The estimate is
  `workers × (cpu × $0.04048 + memory_gb × $0.004445)` per hour, a fixed
  approximation of us-west-2 on-demand Fargate rates; it does not account for
  region, Spot or architecture. With 20 workers of 1 vCPU and 2 GB it is about
  $0.99/hr. If `max_cost` is unset, `max_cost_per_job` from the config file is
  used; `0` means no limit.

## Logs and cost output

On the calling side ferro prints nothing and reports no actual cost. It emits
[`tracing`](https://docs.rs/tracing) events: session start, chunk count, task
upload, worker launch, completion and partial-failure warnings. Install a
`tracing` subscriber in your binary to see them. In a worker, `run_worker`
writes a fatal error to stderr as `ferro worker error: ...`; worker containers
send their output to the CloudWatch Logs group `/burst/workers`.
