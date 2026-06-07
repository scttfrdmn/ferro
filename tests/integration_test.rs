/// Integration tests for ferro.
///
/// Unit-style tests (session ID format, chunking, serialization, registry) run
/// unconditionally with `cargo test`.
///
/// Full end-to-end tests that make real AWS calls are gated on
/// `BURST_INTEGRATION_TEST=1` and are marked `#[ignore]` so they are skipped
/// by the default `cargo test` run. Pass `-- --include-ignored` to run them.
use ferro::registry::call_registered;
use ferro::serialize::{deserialize_result, deserialize_task, serialize_result, serialize_task};
use ferro::session::{chunk_items, generate_session_id, task_id};

// ---------- session ID format ----------

#[test]
fn test_session_id_format() {
    let id = generate_session_id();
    // Expected: rs-YYYYMMDD-xxxxxxxx  (8 hex chars)
    let re = regex_lite::Regex::new(r"^rs-\d{8}-[0-9a-f]{8}$").unwrap();
    assert!(
        re.is_match(&id),
        "session ID {id:?} does not match expected format rs-YYYYMMDD-xxxxxxxx"
    );
}

// ---------- task ID format ----------

#[test]
fn test_task_id_format() {
    assert_eq!(task_id(0), "task-0000");
    assert_eq!(task_id(99), "task-0099");
    assert_eq!(task_id(9999), "task-9999");
    assert_eq!(task_id(1), "task-0001");
}

// ---------- chunk_items ----------

#[test]
fn test_chunk_items_even() {
    let items: Vec<i32> = (0..10).collect();
    let chunks = chunk_items(items, 5);
    assert_eq!(chunks.len(), 5);
    for c in &chunks {
        assert_eq!(c.len(), 2);
    }
}

#[test]
fn test_chunk_items_uneven() {
    let items: Vec<i32> = (0..11).collect();
    let chunks = chunk_items(items, 3);
    assert_eq!(chunks.len(), 3);
    // chunks[0]=3, chunks[1]=3, chunks[2]=5 (absorbs remainder)
    let total: usize = chunks.iter().map(|c| c.len()).sum();
    assert_eq!(total, 11);
}

#[test]
fn test_chunk_items_more_chunks_than_items() {
    let items: Vec<i32> = (0..3).collect();
    let chunks = chunk_items(items, 10);
    // Should produce at most 3 chunks (one per item)
    assert!(chunks.len() <= 3);
    let total: usize = chunks.iter().map(|c| c.len()).sum();
    assert_eq!(total, 3);
}

#[test]
fn test_chunk_items_empty() {
    let items: Vec<i32> = Vec::new();
    let chunks = chunk_items(items, 5);
    assert!(chunks.is_empty());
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
        serde_json::json!({"x": 1}),
        serde_json::json!({"x": 2}),
        serde_json::json!({"x": 3}),
    ];
    let data = serialize_task("my_fn", 7, items.clone()).expect("serialize_task failed");
    let payload = deserialize_task(&data).expect("deserialize_task failed");

    assert_eq!(payload.function, "my_fn");
    assert_eq!(payload.chunk_index, 7);
    assert_eq!(payload.items.len(), 3);
    assert_eq!(payload.items[0], serde_json::json!({"x": 1}));
}

#[test]
fn test_serialize_result_roundtrip() {
    let results = vec![
        Some(serde_json::json!(42)),
        None,
        Some(serde_json::json!("hello")),
    ];
    let errors = vec![None, Some("item 1 failed".to_string()), None];

    let data =
        serialize_result(results.clone(), errors.clone()).expect("serialize_result failed");
    let payload = deserialize_result(&data).expect("deserialize_result failed");

    assert_eq!(payload.results.len(), 3);
    assert_eq!(payload.results[0], Some(serde_json::json!(42)));
    assert_eq!(payload.results[1], None);
    assert_eq!(payload.results[2], Some(serde_json::json!("hello")));
    assert_eq!(payload.errors[1], Some("item 1 failed".to_string()));
    assert_eq!(payload.errors[0], None);
}

#[test]
fn test_serialize_empty_task() {
    let data = serialize_task("fn", 0, vec![]).expect("serialize empty task");
    let payload = deserialize_task(&data).expect("deserialize empty task");
    assert!(payload.items.is_empty());
}

// ---------- registry ----------

#[test]
fn test_register_and_call() {
    ferro::registry::register("test_double", |x: i64| -> std::result::Result<i64, String> {
        Ok(x * 2)
    });

    let result = call_registered("test_double", serde_json::json!(21))
        .expect("call_registered failed");
    assert_eq!(result, serde_json::json!(42));
}

#[test]
fn test_register_and_call_struct() {
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Serialize, Deserialize)]
    struct Point {
        x: f64,
        y: f64,
    }

    ferro::registry::register("scale_point", |p: Point| -> std::result::Result<Point, String> {
        Ok(Point { x: p.x * 2.0, y: p.y * 2.0 })
    });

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
    ferro::register!("macro_fn", |x: i32| -> std::result::Result<i32, String> { Ok(x + 1) });

    let result = call_registered("macro_fn", serde_json::json!(41)).expect("macro_fn call");
    assert_eq!(result, serde_json::json!(42));
}

// ---------- integration (requires BURST_INTEGRATION_TEST=1) ----------

#[tokio::test]
#[ignore = "requires AWS credentials and BURST_INTEGRATION_TEST=1"]
async fn test_full_session_integration() {
    if std::env::var("BURST_INTEGRATION_TEST").as_deref() != Ok("1") {
        return;
    }

    ferro::registry::register(
        "integration_double",
        |x: i64| -> std::result::Result<i64, String> { Ok(x * 2) },
    );

    let items: Vec<i64> = (0..20).collect();
    let results: Vec<i64> = ferro::map(
        "integration_double",
        items.clone(),
        ferro::MapOptions::new().workers(4),
    )
    .await
    .expect("integration map failed");

    assert_eq!(results.len(), items.len());
    for (i, (&input, &output)) in items.iter().zip(results.iter()).enumerate() {
        assert_eq!(
            output,
            input * 2,
            "result mismatch at index {i}: expected {}, got {}",
            input * 2,
            output
        );
    }
}
