use std::collections::HashMap;
use std::sync::Mutex;

use once_cell::sync::OnceCell;
use serde::de::DeserializeOwned;
use serde::Serialize;

/// Type-erased worker function: takes a JSON Value, returns a JSON Value or an error string.
pub type BoxedFn = Box<
    dyn Fn(serde_json::Value) -> std::result::Result<serde_json::Value, String>
        + Send
        + Sync
        + 'static,
>;

static REGISTRY: OnceCell<Mutex<HashMap<String, BoxedFn>>> = OnceCell::new();

fn registry() -> &'static Mutex<HashMap<String, BoxedFn>> {
    REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Registers a function under `name` for use as a burst worker.
///
/// `f` receives items of type `T` (deserialized from JSON) and must return
/// `Ok(U)` on success or `Err(String)` on failure. Both `T` and `U` must be
/// JSON-serializable.
///
/// # Panics
/// Panics if the registry mutex is poisoned (only possible after a prior panic).
pub fn register<F, T, U>(name: &str, f: F)
where
    T: DeserializeOwned + 'static,
    U: Serialize + 'static,
    F: Fn(T) -> std::result::Result<U, String> + Send + Sync + 'static,
{
    let wrapped: BoxedFn = Box::new(move |val: serde_json::Value| {
        let item: T = serde_json::from_value(val)
            .map_err(|e| format!("deserialize input: {e}"))?;
        let result = f(item)?;
        serde_json::to_value(result).map_err(|e| format!("serialize output: {e}"))
    });
    registry()
        .lock()
        .expect("ferro registry mutex poisoned")
        .insert(name.to_string(), wrapped);
    tracing::debug!("ferro: registered function {:?}", name);
}

/// Calls the function registered under `name` with `item`, returning the JSON result.
///
/// # Errors
/// Returns `Err(String)` if the function is not registered or if it returns an error.
pub fn call_registered(
    name: &str,
    item: serde_json::Value,
) -> std::result::Result<serde_json::Value, String> {
    let lock = registry()
        .lock()
        .expect("ferro registry mutex poisoned");
    let f = lock
        .get(name)
        .ok_or_else(|| format!("function {name:?} not registered — call ferro::register() before map()"))?;
    f(item)
}

/// Expands to `ferro::registry::register("name", closure)`.
///
/// # Example
/// ```rust,ignore
/// ferro::register!("double", |x: i64| Ok::<i64, String>(x * 2));
/// ```
#[macro_export]
macro_rules! register {
    ($name:expr, $f:expr) => {
        $crate::registry::register($name, $f)
    };
}
