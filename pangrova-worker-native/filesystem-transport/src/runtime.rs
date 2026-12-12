//! One process-owned runtime shared by provider and table-format calls.
//! Handles retain the actual runtime, including an in-flight joined call.
use std::sync::{Arc, Mutex};
use tokio::runtime::Runtime;

static RUNTIME: Mutex<Option<Arc<Runtime>>> = Mutex::new(None);

pub fn runtime() -> Result<Arc<Runtime>, String> {
    let mut active = RUNTIME.lock().unwrap_or_else(|failure| failure.into_inner());
    if let Some(runtime) = active.as_ref() {
        return Ok(runtime.clone());
    }
    let created = Arc::new(tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .thread_name("pangrova-native-io")
        .enable_all().build().map_err(|error| error.to_string())?);
    *active = Some(created.clone());
    Ok(created)
}

pub fn shutdown() {
    let active = RUNTIME.lock().unwrap_or_else(|failure| failure.into_inner()).take();
    // Runtime drop can join; never hold the global mutex while waiting.
    drop(active);
}
