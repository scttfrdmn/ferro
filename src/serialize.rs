use serde::{Deserialize, Serialize};

use crate::errors::Result;

/// Task payload written to S3 for each chunk.
///
/// JSON format: `{"items": [...], "function": "fn_name", "chunk_index": 0}`
#[derive(Debug, Serialize, Deserialize)]
pub struct TaskPayload {
    /// The items to process, serialized as JSON values.
    pub items: Vec<serde_json::Value>,
    /// The name of the registered function to call on each item.
    #[serde(rename = "function")]
    pub function: String,
    /// Zero-based index of this chunk within the session.
    pub chunk_index: usize,
}

/// Result payload written to S3 by a worker after processing a chunk.
///
/// JSON format: `{"results": [...or null...], "errors": ["", "err msg", ""]}`
#[derive(Debug, Serialize, Deserialize)]
pub struct ResultPayload {
    /// Per-item results; `null` where the item failed.
    pub results: Vec<Option<serde_json::Value>>,
    /// Per-item error strings; `null` (or empty string) where the item succeeded.
    pub errors: Vec<Option<String>>,
}

/// Serializes a task chunk to JSON bytes.
///
/// # Errors
/// Returns `FerroError::Serialize` if any item cannot be serialized.
pub fn serialize_task(
    fn_name: &str,
    chunk_index: usize,
    items: Vec<serde_json::Value>,
) -> Result<Vec<u8>> {
    let payload = TaskPayload {
        items,
        function: fn_name.to_string(),
        chunk_index,
    };
    Ok(serde_json::to_vec(&payload)?)
}

/// Deserializes a task payload from raw bytes.
///
/// # Errors
/// Returns `FerroError::Serialize` if the bytes are not valid task JSON.
pub fn deserialize_task(data: &[u8]) -> Result<TaskPayload> {
    Ok(serde_json::from_slice(data)?)
}

/// Serializes a result payload to JSON bytes.
///
/// `results[i]` is `None` and `errors[i]` is `Some(msg)` where item `i` failed.
///
/// # Errors
/// Returns `FerroError::Serialize` if serialization fails.
pub fn serialize_result(
    results: Vec<Option<serde_json::Value>>,
    errors: Vec<Option<String>>,
) -> Result<Vec<u8>> {
    let payload = ResultPayload { results, errors };
    Ok(serde_json::to_vec(&payload)?)
}

/// Deserializes a result payload from raw bytes.
///
/// # Errors
/// Returns `FerroError::Serialize` if the bytes are not valid result JSON.
pub fn deserialize_result(data: &[u8]) -> Result<ResultPayload> {
    Ok(serde_json::from_slice(data)?)
}
