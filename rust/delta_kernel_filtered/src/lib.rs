//! A default engine that connects only to the addresses the application allows, for applications
//! that read tables on behalf of untrusted users. It uses nothing but the kernel's public API, so
//! the kernel doesn't need to be patched for it.

mod engine;
mod store;

use std::ffi::{c_char, c_void, CStr};
use std::sync::Arc;

use delta_kernel::{Engine, KernelResult};
use delta_kernel_default_engine::executor::tokio::TokioMultiThreadExecutor;
use delta_kernel_default_engine::DefaultEngineBuilder;
use delta_kernel_ffi::error::{AllocateError, AllocateErrorFn};
use delta_kernel_ffi::handle::Handle;
use delta_kernel_ffi::{ExternEngine, SharedExternEngine};

use crate::engine::FilteredEngine;
use crate::store::{filtered_store, ConnectFilter};

#[repr(C)]
pub struct EngineOption {
    key: *const c_char,
    value: *const c_char,
}

struct FilteredExternEngine {
    engine: Arc<dyn Engine>,
    allocate_error: AllocateErrorFn,
}

impl ExternEngine for FilteredExternEngine {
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
    filter: ConnectFilter,
) -> KernelResult<Arc<dyn Engine>> {
    let store = filtered_store(&delta_kernel::try_parse_uri(path)?, options, filter)?;
    let executor = Arc::new(TokioMultiThreadExecutor::new_owned_runtime(None, None)?);
    let engine = DefaultEngineBuilder::new(store)
        .with_task_executor(executor)
        .build();
    Ok(Arc::new(FilteredEngine(engine)))
}

/// Like the kernel's `builder_build`, but the engine connects only to the addresses for which
/// `filter` returns true. It gets 16 bytes: an IPv6 address, or an IPv4-mapped one. On failure this
/// returns false and writes a NUL-terminated message to `error`.
///
/// # Safety
///
/// The strings must be NUL-terminated, and `error` must have room for `error_capacity` bytes, at
/// least one. `filter` is called from any thread, with a `context` that must stay valid for as long
/// as anything built from the engine.
#[no_mangle]
pub unsafe extern "C" fn delta_filtered_engine(
    path: *const c_char,
    options: *const EngineOption,
    option_count: usize,
    filter: extern "C" fn(context: *const c_void, address: *const u8) -> bool,
    context: *const c_void,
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
    // An integer, since a pointer can't be shared between threads
    let context = context as usize;
    let filter: ConnectFilter = Arc::new(move |ip| {
        let address = match ip {
            std::net::IpAddr::V4(ip) => ip.to_ipv6_mapped(),
            std::net::IpAddr::V6(ip) => ip,
        };
        filter(context as *const c_void, address.octets().as_ptr())
    });
    match build_engine(&string(path), options, filter) {
        Ok(built) => {
            let built: Arc<dyn ExternEngine> = Arc::new(FilteredExternEngine {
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
