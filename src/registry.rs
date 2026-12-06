use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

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

static REGISTRY: OnceCell<Mutex<HashMap<String, Arc<BoxedFn>>>> = OnceCell::new();

/// Locks the registry. The lock is never held while a registered function
/// runs, so a panic cannot leave the map half-updated; a poisoned lock is
/// taken over rather than turned into a panic.
fn registry() -> MutexGuard<'static, HashMap<String, Arc<BoxedFn>>> {
    REGISTRY
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

/// Registers a function under `name` for use as a burst worker.
///
/// `f` receives items of type `T` (deserialized from JSON) and must return
/// `Ok(U)` on success or `Err(String)` on failure. Both `T` and `U` must be
/// JSON-serializable.
pub fn register<F, T, U>(name: &str, f: F)
where
    T: DeserializeOwned + 'static,
    U: Serialize + 'static,
    F: Fn(T) -> std::result::Result<U, String> + Send + Sync + 'static,
{
    let wrapped: BoxedFn = Box::new(move |val: serde_json::Value| {
        let item: T = serde_json::from_value(val).map_err(|e| format!("deserialize input: {e}"))?;
        let result = f(item)?;
        serde_json::to_value(result).map_err(|e| format!("serialize output: {e}"))
    });
    registry().insert(name.to_string(), Arc::new(wrapped));
    tracing::debug!("ferro: registered function {:?}", name);
}

/// Calls the function registered under `name` with `item`, returning the JSON result.
///
/// The registry is not locked while the function runs, so it may itself call
/// [`register`] or `call_registered`.
///
/// # Errors
/// Returns `Err(String)` if the function is not registered or if it returns an error.
pub fn call_registered(
    name: &str,
    item: serde_json::Value,
) -> std::result::Result<serde_json::Value, String> {
    let f = registry().get(name).cloned().ok_or_else(|| {
        format!("function {name:?} not registered — call ferro::register() before map()")
    })?;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registered_function_can_call_another() {
        register("registry_test_inc", |x: i64| Ok::<i64, String>(x + 1));
        register("registry_test_inc_twice", |x: i64| {
            let once = call_registered("registry_test_inc", serde_json::json!(x))?;
            let twice = call_registered("registry_test_inc", once)?;
            serde_json::from_value::<i64>(twice).map_err(|e| e.to_string())
        });
        // Deadlocked before: the registry lock was held while the outer
        // function ran.
        let out = call_registered("registry_test_inc_twice", serde_json::json!(1)).unwrap();
        assert_eq!(out, serde_json::json!(3));
    }

    #[test]
    fn panic_in_a_function_does_not_break_the_registry() {
        register("registry_test_panics", |_: i64| -> Result<i64, String> {
            panic!("boom")
        });
        register("registry_test_ok", |x: i64| Ok::<i64, String>(x));
        let caught = std::panic::catch_unwind(|| {
            let _ = call_registered("registry_test_panics", serde_json::json!(1));
        });
        assert!(caught.is_err());
        // Before, the panic poisoned the mutex and every later call panicked.
        let out = call_registered("registry_test_ok", serde_json::json!(7)).unwrap();
        assert_eq!(out, serde_json::json!(7));
    }
}
