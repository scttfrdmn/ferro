# Architecture

This page describes how ferro implements the burst-core contract, taken from
ferro's source. The full cross-language contract (S3 key schema, manifest,
error types, config file) is at
[burst-core.dev/burst-core/architecture](https://burst-core.dev/burst-core/architecture/).

## Session flow

Every `map`, `map_tolerant` and `Pool` call runs one session
(`ferro::session::run_session`):

1. Resolve options: unset `MapOptions` values come from the config file.
2. Estimate the hourly cost and return `FerroError::CostLimit` if it exceeds the
   ceiling. Nothing has touched AWS yet.
3. Create S3, ECS and EC2 clients. The S3 client uses path-style addressing.
4. Split the items into `min(workers, items.len())` chunks.
5. Upload one `.task` object per chunk, up to 20 at a time.
6. Write `manifest.json`.
7. Register a task definition, find the default VPC's network, and call
   `RunTask` once per chunk.
8. Poll the `.status` objects every 2 seconds until all are terminal or the
   timeout passes.
9. Download every `.result` object, up to 20 at a time.
10. Start a background cleanup of the task files.
11. Flatten the results in input order and return them, or return
    `FerroError::Partial` if any item failed and the call is not tolerant.

## Session and task IDs

Session IDs are `rs-{yyyymmdd}-{8 hex}`, for example `rs-20240115-a1b2c3d4`.
The date is the current UTC date; the hex is the first 4 bytes of a random
UUID v4.

Task IDs are the chunk index padded to four digits: `task-0000`, `task-0001`,
and so on. Chunk `i` is processed by the ECS task launched with
`BURST_TASK_ID=task-{i}`.

Chunks are contiguous: each holds `len / n` items and the last one also takes
the remainder. 1000 items over 20 workers gives 20 chunks of 50; 10 items over
3 workers gives 3, 3 and 4.

## S3 keys

All keys live in the `s3_bucket` from the config file.

| Key | Written by | Content | Removed |
|---|---|---|---|
| `sessions/{session_id}/manifest.json` | Caller, before launch | JSON manifest | Kept |
| `sessions/{session_id}/tasks/{task_id}.task` | Caller | JSON task payload | By cleanup |
| `sessions/{session_id}/tasks/{task_id}.status` | Worker | Plain text: `running`, then `done`, `partial` or `failed` | By cleanup |
| `sessions/{session_id}/tasks/{task_id}.result` | Worker | JSON result payload | By cleanup |

ferro writes no `.error` objects. Per-item error messages travel in the
`.result` payload.

## Serialization

Items and results are JSON, produced with `serde_json` from your `Serialize`
types. A `.task` object holds one chunk:

```json
{"items": [{"value": 0.0}, {"value": -1.0}], "function": "square", "chunk_index": 0}
```

A `.result` object holds one entry per item, in chunk order:

```json
{"results": [{"squared": 0.0}, null], "errors": [null, "negative input: -1"]}
```

`results[i]` is `null` where item `i` failed, and `errors[i]` holds its message.
When reading results, ferro counts an item as failed only if its error string is
present and non-empty.

## Manifest

ferro writes `manifest.json` once, before launching workers, and does not
update it afterwards. The fields and the values ferro writes:

| Field | Value |
|---|---|
| `session_id` | The `rs-...` session ID |
| `language` | `"rust"` |
| `status` | `"running"` (never updated) |
| `tasks_total`, `chunk_count`, `task_count`, `workers_actual` | Number of chunks |
| `tasks_complete`, `tasks_failed`, `workers_active` | `0` |
| `workers_requested` | Resolved `workers` |
| `cost_actual` | `0.0` |
| `cost_estimate_per_hour` | The pre-flight estimate in USD |
| `created_at` | RFC 3339 timestamp, UTC |
| `cpu`, `memory_gb`, `backend`, `spot`, `region` | Resolved options |
| `env_hash` | `""` |
| `library_version` | `ferro::session::LIBRARY_VERSION` (`"0.1.0"`) |

## ECS launch

ferro registers one task definition per session:

| Setting | Value |
|---|---|
| Family | `burst-{session_id}` |
| Network mode | `awsvpc` |
| Compatibility | `FARGATE` |
| CPU / memory | `cpu × 1024` units / `memory_gb × 1024` MiB |
| Roles | `execution_role_arn` and `task_role_arn` from the config |
| Runtime platform | Linux, `ARM64` if `arch` is `"arm64"`, otherwise `X86_64` |
| Container | Named `worker`, image `image_uri`, essential, no command override |
| Environment | `BURST_SESSION_ID`, `BURST_S3_BUCKET`, `BURST_REGION`, `BURST_WORKER=1` |
| Logs | `awslogs` driver, group `/burst/workers`, stream prefix `worker`, `awslogs-create-group` `true` |

It then calls `RunTask` on `ecs_cluster` once per chunk, sequentially, with a
container override that adds `BURST_TASK_ID` and `BURST_FUNCTION_NAME`. With
Spot enabled the request uses the `FARGATE_SPOT` capacity provider (weight 1);
otherwise it uses the `FARGATE` launch type.

Networking comes from the default VPC: all of its subnets, a public IP, and the
first security group named `default` returned by `DescribeSecurityGroups`. That
lookup filters on the group name only, not on the VPC. If there is no default
VPC, no subnets in it, or no such security group, `map` returns
`FerroError::Setup`.

If `fargate_quota_vcpu` in the config is above zero, launches are grouped into
waves of `fargate_quota_vcpu / cpu` tasks. ferro does not wait between waves,
so every task is requested in the same pass.

A `RunTask` error or a reported launch failure stops the launch loop with
`FerroError::Aws`. Tasks already started keep running. ferro never stops tasks
and never deregisters the task definitions it registers.

## Worker mode

The container runs your binary. `is_worker()` is `true` because the task
definition sets `BURST_WORKER=1`, and `run_worker()` then:

1. Reads `BURST_SESSION_ID`, `BURST_TASK_ID`, `BURST_S3_BUCKET`, `BURST_REGION`
   and `BURST_FUNCTION_NAME`. If any is missing it exits with code 1 without
   writing to S3.
2. Creates an S3 client. The region comes from the AWS SDK's default provider
   chain, with `BURST_REGION` as the fallback.
3. Writes `running` to the task's `.status`.
4. Downloads the `.task` object. If the download fails it exits with code 1 and
   the status stays `running`. If the payload does not parse it writes `failed`
   and exits with code 1, without a `.result`.
5. Calls the function named by `BURST_FUNCTION_NAME` (not the payload's
   `function` field) on each item in turn, recording a result or an error
   message per item.
6. Uploads the `.result` object.
7. Writes `partial` to `.status` if any item failed, otherwise `done`, and
   exits with code 0.

How these cases reach the caller:

| Worker outcome | Caller sees |
|---|---|
| All items succeeded (`done`) | Results |
| Some items failed (`partial`) | `FerroError::Partial`, or `None` entries in tolerant mode |
| Payload did not parse (`failed`, no `.result`) | `FerroError::Aws` when downloading the missing result |
| Exited before writing a terminal status | Polling continues until the timeout; with no timeout, `map` does not return |

## Polling and collection

Every 2 seconds the caller reads each task's `.status` object in turn. `done`,
`partial` and `failed` are terminal; a missing object or any other content is
not. The timeout, if set, is checked at the start of each round.

When every task is terminal, the caller downloads every `.result` object
(missing ones are `FerroError::Aws`), keeps them in task order, and flattens
them. Because chunks are contiguous, the flattened list is in input order.

## Cleanup

After the results are downloaded, ferro spawns a Tokio task that deletes each
task's `.task`, `.result` and `.status` objects. It is not awaited, so a program
that exits right after `map` returns can leave some objects behind. The manifest
is always kept. A session that ends in a timeout, or in an error before the
download, is not cleaned up.

## Worker image

ferro does not build or push container images, and it does not derive an image
URI from the config. Build a Linux image for the architecture you pass to
`arch()` (default x86_64) whose default command runs your binary, push it to
ECR, and pass its URI with `MapOptions::image_uri` on every call. The image must
contain a build that registers every function name you map over. The execution
role from the config is what pulls the image. ferro writes an empty `env_hash`
to the manifest.

## Config file

ferro reads `~/.burst/config.json`, or the file named by `BURST_CONFIG_PATH`,
with [`load_config`](api.md#load_config):

| Fields | Used for |
|---|---|
| `region` | Fallback region, worker `BURST_REGION`, log configuration, manifest |
| `s3_bucket` | All session objects; worker `BURST_S3_BUCKET` |
| `ecs_cluster` | `RunTask` |
| `execution_role_arn`, `task_role_arn` | Task definition |
| `default_workers`, `default_cpu`, `default_memory_gb`, `backend`, `spot`, `max_cost_per_job` | Defaults for unset `MapOptions` |
| `fargate_quota_vcpu` | Launch wave size |
| `ecr_base_uri` | Required by the parser, not otherwise used |

The field types and defaults are in the [API reference](api.md#config).

## Reading ferro sessions from other tools

Points that matter when another burst library or the burst-core CLI looks at a
bucket ferro has written to:

- Session IDs start with `rs-`, and the manifest's `language` is `"rust"`.
- `.task` and `.result` objects are the JSON payloads shown above.
- A `.status` can be `partial` (some items failed) as well as `running`, `done`
  and `failed`.
- There are no `.error` objects.
- The manifest stays at `"status": "running"` with zero counters and an empty
  `env_hash`.
- Workers get `BURST_SESSION_ID`, `BURST_TASK_ID`, `BURST_S3_BUCKET`,
  `BURST_REGION`, `BURST_WORKER` and `BURST_FUNCTION_NAME`. ferro does not set
  `BURST_LANG`.
- The container is named `worker`, and its log streams use the prefix `worker`.
