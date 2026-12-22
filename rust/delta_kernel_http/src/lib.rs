//! A default engine that sends its HTTP requests with the application's HTTP client. It uses nothing
//! but the kernel's public API, so the kernel doesn't need to be patched for it.

mod engine;
mod store;

use std::ffi::{c_char, CStr};
use std::sync::Arc;

use delta_kernel::{Engine, KernelResult};
use delta_kernel_default_engine::executor::tokio::TokioMultiThreadExecutor;
use delta_kernel_default_engine::DefaultEngineBuilder;
use delta_kernel_ffi::error::{AllocateError, AllocateErrorFn};
use delta_kernel_ffi::handle::Handle;
use delta_kernel_ffi::{ExternEngine, SharedExternEngine};

use crate::engine::HttpEngine;
use crate::store::{application_store, HttpContext};

#[repr(C)]
pub struct EngineOption {
    key: *const c_char,
    value: *const c_char,
}

struct HttpExternEngine {
    engine: Arc<dyn Engine>,
    allocate_error: AllocateErrorFn,
}

impl ExternEngine for HttpExternEngine {
    fn engine(&self) -> Arc<dyn Engine> {
        self.engine.clone()
    }

    fn error_allocator(&self) -> &dyn AllocateError {
        &self.allocate_error
    }
}

fn build_engine(
    path: &str,
    options: Vec<(String, String)>,
    http: HttpContext,
) -> KernelResult<Arc<dyn Engine>> {
    let store = application_store(&delta_kernel::try_parse_uri(path)?, options, http)?;
    let executor = Arc::new(TokioMultiThreadExecutor::new_owned_runtime(None, None)?);
    let engine = DefaultEngineBuilder::new(store)
        .with_task_executor(executor)
        .build();
    Ok(Arc::new(HttpEngine(engine)))
}

/// Like the kernel's `builder_build`, but the engine sends its HTTP requests with `http`, which it
/// frees when it no longer needs it, also on failure. On failure this returns false and writes a
/// NUL-terminated message to `error`.
///
/// # Safety
///
/// The strings must be NUL-terminated, and `error` must have room for `error_capacity` bytes, at
/// least one.
#[no_mangle]
pub unsafe extern "C" fn delta_http_engine(
    path: *const c_char,
    options: *const EngineOption,
    option_count: usize,
    http: HttpContext,
    allocate_error: AllocateErrorFn,
    engine: *mut Handle<SharedExternEngine>,
    error: *mut c_char,
    error_capacity: usize,
) -> bool {
    let string = |text| {
        unsafe { CStr::from_ptr(text) }
            .to_string_lossy()
            .into_owned()
    };
    let options = (0..option_count)
        .map(|i| unsafe { &*options.add(i) })
        .map(|option| (string(option.key), string(option.value)))
        .collect();
    match build_engine(&string(path), options, http) {
        Ok(built) => {
            let built: Arc<dyn ExternEngine> = Arc::new(HttpExternEngine {
                engine: built,
                allocate_error,
            });
            unsafe { engine.write(built.into()) };
            true
        }
        Err(err) => {
            let message = err.to_string();
            let length = message.len().min(error_capacity - 1);
            unsafe {
                std::ptr::copy_nonoverlapping(message.as_ptr().cast(), error, length);
                error.add(length).write(0);
            }
            false
        }
    }
}
