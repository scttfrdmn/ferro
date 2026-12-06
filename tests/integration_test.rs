/// Integration tests for ferro.
///
/// Unit-style tests (session ID format, chunking, serialization, registry) run
/// unconditionally with `cargo test`.
///
/// S3 integration tests require substrate or real AWS:
///   BURST_INTEGRATION_TEST=1 cargo test -- --include-ignored
///
/// Real AWS:
///   BURST_INTEGRATION_TEST=1 BURST_USE_REAL_AWS=1 cargo test -- --include-ignored
use ferro::registry::call_registered;
use ferro::serialize::{deserialize_result, deserialize_task, serialize_result, serialize_task};
use ferro::session::{chunk_items, generate_session_id, task_id};

// ---------- session ID format ----------

#[test]
fn test_session_id_format() {
    let id = generate_session_id();
    let re = regex_lite::Regex::new(r"^rs-\d{8}-[0-9a-f]{8}$").unwrap();
    assert!(
        re.is_match(&id),
        "session ID {id:?} did not match expected format rs-YYYYMMDD-xxxxxxxx"
    );
}

// ---------- task ID format ----------

#[test]
fn test_task_id_format() {
    assert_eq!(task_id(0), "task-0000");
    assert_eq!(task_id(1), "task-0001");
    assert_eq!(task_id(99), "task-0099");
    assert_eq!(task_id(9999), "task-9999");
}

// ---------- chunking ----------

#[test]
fn test_chunk_items_even() {
    let items: Vec<i32> = (0..10).collect();
    let chunks = chunk_items(items, 5);
    assert_eq!(chunks.len(), 5);
    for chunk in &chunks {
        assert_eq!(chunk.len(), 2);
    }
}

#[test]
fn test_chunk_items_uneven() {
    let items: Vec<i32> = (0..10).collect();
    let chunks = chunk_items(items, 3);
    assert_eq!(chunks.len(), 3);
    let total: usize = chunks.iter().map(|c| c.len()).sum();
    assert_eq!(total, 10);
}

#[test]
fn test_chunk_items_more_chunks_than_items() {
    let items: Vec<i32> = (0..3).collect();
    let chunks = chunk_items(items, 10);
    // Should produce at most 3 non-empty chunks
    let non_empty: Vec<_> = chunks.into_iter().filter(|c| !c.is_empty()).collect();
    assert_eq!(non_empty.len(), 3);
}

#[test]
fn test_chunk_items_empty() {
    let items: Vec<i32> = vec![];
    let chunks = chunk_items(items, 5);
    assert!(chunks.iter().all(|c| c.is_empty()));
}

#[test]
fn test_chunk_items_zero_chunks() {
    let items: Vec<i32> = (0..5).collect();
    let chunks = chunk_items(items, 0);
    assert!(chunks.is_empty());
}

// ---------- serialize roundtrip ----------

#[test]
fn test_serialize_task_roundtrip() {
    let items = vec![
        serde_json::json!(1),
        serde_json::json!(2),
        serde_json::json!(3),
    ];
    let data = serialize_task("my_fn", 0, items.clone()).expect("serialize_task");
    let payload = deserialize_task(&data).expect("deserialize_task");
    assert_eq!(payload.function, "my_fn");
    assert_eq!(payload.chunk_index, 0);
    assert_eq!(payload.items, items);
}

#[test]
fn test_serialize_empty_task() {
    let data = serialize_task("fn", 5, vec![]).expect("serialize empty task");
    let payload = deserialize_task(&data).expect("deserialize empty task");
    assert_eq!(payload.function, "fn");
    assert_eq!(payload.chunk_index, 5);
    assert!(payload.items.is_empty());
}

#[test]
fn test_serialize_result_roundtrip() {
    let results = vec![
        Some(serde_json::json!(10)),
        None,
        Some(serde_json::json!(30)),
    ];
    let errors = vec![None, Some("item 1 failed".to_string()), None];
    let data = serialize_result(results.clone(), errors.clone()).expect("serialize_result");
    let payload = deserialize_result(&data).expect("deserialize_result");
    assert_eq!(payload.results, results);
    assert_eq!(payload.errors, errors);
}

// ---------- registry ----------

#[test]
fn test_register_and_call() {
    ferro::registry::register(
        "test_double",
        |x: i64| -> std::result::Result<i64, String> { Ok(x * 2) },
    );
    let result = call_registered("test_double", serde_json::json!(21)).expect("call test_double");
    assert_eq!(result, serde_json::json!(42));
}

#[test]
fn test_register_and_call_struct() {
    use serde::{Deserialize, Serialize};

    #[derive(Serialize, Deserialize)]
    struct Point {
        x: f64,
        y: f64,
    }

    ferro::registry::register(
        "scale_point",
        |p: Point| -> std::result::Result<Point, String> {
            Ok(Point {
                x: p.x * 2.0,
                y: p.y * 2.0,
            })
        },
    );

    let input = serde_json::json!({"x": 3.0, "y": 4.0});
    let result = call_registered("scale_point", input).expect("call scale_point");
    assert_eq!(result["x"], 6.0);
    assert_eq!(result["y"], 8.0);
}

#[test]
fn test_call_unregistered_returns_error() {
    let result = call_registered("definitely_not_registered", serde_json::json!(1));
    assert!(result.is_err());
    let msg = result.unwrap_err();
    assert!(
        msg.contains("not registered"),
        "expected 'not registered' in error message, got: {msg}"
    );
}

// ---------- macro ----------

#[test]
fn test_register_macro() {
    ferro::register!("macro_fn", |x: i32| -> std::result::Result<i32, String> {
        Ok(x + 1)
    });
    let result = call_registered("macro_fn", serde_json::json!(41)).expect("macro_fn call");
    assert_eq!(result, serde_json::json!(42));
}

// ---------- map_tolerant result assembly ----------

/// Tests that the tolerant result assembly logic correctly converts
/// `Vec<Option<Value>>` (with Nones for failed items) into `Vec<Option<U>>`.
#[test]
fn test_map_tolerant_assembles_option_results() {
    // Simulate what run_session returns in tolerant mode:
    // items [0, 1, 2] where item 1 failed → [Some(0), None, Some(4)]
    let raw: Vec<Option<serde_json::Value>> =
        vec![Some(serde_json::json!(0)), None, Some(serde_json::json!(4))];

    // Replicate the map_tolerant deserialization step inline
    let results: Vec<Option<i64>> = raw
        .into_iter()
        .map(|v| match v {
            None => Ok(None),
            Some(val) => serde_json::from_value::<i64>(val).map(Some),
        })
        .collect::<std::result::Result<Vec<_>, _>>()
        .expect("deserialization should succeed");

    assert_eq!(results[0], Some(0));
    assert_eq!(results[1], None);
    assert_eq!(results[2], Some(4));
}

/// Tests that a fully-successful run in tolerant mode still returns all
/// Some values (no Nones inserted for good results).
#[test]
fn test_map_tolerant_all_success_returns_all_some() {
    let raw: Vec<Option<serde_json::Value>> = vec![
        Some(serde_json::json!(2)),
        Some(serde_json::json!(4)),
        Some(serde_json::json!(6)),
    ];

    let results: Vec<Option<i64>> = raw
        .into_iter()
        .map(|v| v.map(|val| serde_json::from_value::<i64>(val).unwrap()))
        .collect();

    assert!(results.iter().all(|r| r.is_some()));
    assert_eq!(results, vec![Some(2), Some(4), Some(6)]);
}

/// Tests that a fully-failed run in tolerant mode returns all Nones.
#[test]
fn test_map_tolerant_all_failed_returns_all_none() {
    let raw: Vec<Option<serde_json::Value>> = vec![None, None, None];

    let results: Vec<Option<i64>> = raw
        .into_iter()
        .map(|v| v.map(|val| serde_json::from_value::<i64>(val).unwrap()))
        .collect();

    assert!(results.iter().all(|r| r.is_none()));
}

/// Verifies that RunOptions correctly carries `tolerant = true` when built
/// from a tolerant MapOptions.
#[test]
fn test_run_options_tolerant_flag_propagates() {
    use ferro::session::RunOptions;

    // We can't call load_config() in a unit test, so build a minimal config inline
    let cfg = ferro::config::Config {
        region: "us-east-1".to_string(),
        s3_bucket: "test-bucket".to_string(),
        ecs_cluster: "test-cluster".to_string(),
        ecr_base_uri: "123.dkr.ecr.us-east-1.amazonaws.com".to_string(),
        execution_role_arn: "arn:aws:iam::123:role/exec".to_string(),
        task_role_arn: "arn:aws:iam::123:role/task".to_string(),
        default_workers: 10,
        default_cpu: 1,
        default_memory_gb: 2,
        max_cost_per_job: 10.0,
        cost_alert_threshold: 0.0,
        backend: "fargate".to_string(),
        spot: false,
        fargate_quota_vcpu: 256.0,
    };

    let opts_non_tolerant = ferro::MapOptions::new();
    let run_opts = RunOptions::from_map_options(&opts_non_tolerant, &cfg);
    assert!(!run_opts.tolerant, "tolerant should default to false");

    let opts_tolerant = ferro::MapOptions::new().tolerant(true);
    let run_opts_t = RunOptions::from_map_options(&opts_tolerant, &cfg);
    assert!(
        run_opts_t.tolerant,
        "tolerant should be true after .tolerant(true)"
    );
}

// ---------- S3 integration (requires BURST_INTEGRATION_TEST=1) ----------
// Tests the full S3 orchestration path: upload tasks, simulate workers writing
// results, poll for completion, download and verify results.
// Does NOT launch ECS workers — simulates them directly.

fn require_integration() -> bool {
    std::env::var("BURST_INTEGRATION_TEST").as_deref() == Ok("1")
}

#[tokio::test]
#[ignore = "requires BURST_INTEGRATION_TEST=1 and substrate or real AWS"]
async fn test_s3_task_upload_poll_collect() {
    if !require_integration() {
        return;
    }

    use aws_sdk_s3::Client as S3Client;
    use ferro::serialize::serialize_result;
    use ferro::session::{
        build_aws_config, download_results, poll_results, s3_result_key, s3_status_key,
        upload_tasks, Manifest, LIBRARY_VERSION,
    };

    let region = std::env::var("AWS_DEFAULT_REGION").unwrap_or_else(|_| "us-east-1".to_string());
    let bucket =
        std::env::var("FERRO_TEST_BUCKET").unwrap_or_else(|_| "burst-us-east-1".to_string());

    let aws_cfg = build_aws_config(&region).await;
    let s3 = S3Client::new(&aws_cfg);

    // Create bucket (substrate or real AWS may already have it)
    let _ = s3.create_bucket().bucket(&bucket).send().await;

    // Register the test function
    ferro::registry::register(
        "s3_integration_double",
        |x: i64| -> std::result::Result<i64, String> { Ok(x * 2) },
    );

    let items: Vec<serde_json::Value> = (0i64..12).map(|i| serde_json::json!(i)).collect();
    let n_workers = 3usize;
    let chunks = chunk_items(items.clone(), n_workers);
    let n_chunks = chunks.len();
    let session_id = generate_session_id();

    // Upload task files
    upload_tasks(
        &s3,
        &bucket,
        &session_id,
        "s3_integration_double",
        chunks.clone(),
    )
    .await
    .expect("upload_tasks");

    // Write manifest
    use ferro::session::write_manifest;
    let manifest = Manifest {
        session_id: session_id.clone(),
        language: "rust".to_string(),
        status: "running".to_string(),
        tasks_total: n_chunks,
        tasks_complete: 0,
        tasks_failed: 0,
        workers_active: 0,
        cost_actual: 0.0,
        cost_estimate_per_hour: 0.0,
        created_at: chrono::Utc::now().to_rfc3339(),
        updated_at: chrono::Utc::now().to_rfc3339(),
        elapsed_seconds: 0.0,
        chunk_count: n_chunks,
        task_count: n_chunks,
        workers_requested: n_workers,
        workers_actual: n_chunks,
        cpu: 1,
        memory_gb: 2,
        backend: "fargate".to_string(),
        spot: false,
        region: region.clone(),
        env_hash: String::new(),
        library_version: LIBRARY_VERSION.to_string(),
    };
    write_manifest(&s3, &bucket, &manifest)
        .await
        .expect("write_manifest");

    // Simulate workers: process each chunk and write result + status files
    for (i, chunk) in chunks.iter().enumerate() {
        let results: Vec<Option<serde_json::Value>> = chunk
            .iter()
            .map(|v| {
                let x = v.as_i64().unwrap();
                Some(serde_json::json!(x * 2))
            })
            .collect();
        let errors: Vec<Option<String>> = vec![None; chunk.len()];
        let result_bytes = serialize_result(results, errors).expect("serialize result");
        let tid = task_id(i);

        s3.put_object()
            .bucket(&bucket)
            .key(s3_result_key(&session_id, &tid))
            .body(aws_sdk_s3::primitives::ByteStream::from(result_bytes))
            .send()
            .await
            .expect("put result");

        s3.put_object()
            .bucket(&bucket)
            .key(s3_status_key(&session_id, &tid))
            .body(aws_sdk_s3::primitives::ByteStream::from(b"done".to_vec()))
            .send()
            .await
            .expect("put status");
    }

    // Poll until all done
    poll_results(&s3, &bucket, &session_id, n_chunks, None)
        .await
        .expect("poll_results");

    // Download and verify
    let payloads = download_results(&s3, &bucket, &session_id, n_chunks)
        .await
        .expect("download_results");

    let flat: Vec<i64> = payloads
        .into_iter()
        .flat_map(|p| p.results.into_iter().flatten())
        .map(|v| v.as_i64().unwrap())
        .collect();

    let expected: Vec<i64> = (0i64..12).map(|x| x * 2).collect();
    assert_eq!(
        flat, expected,
        "results do not match expected doubled values"
    );
}
