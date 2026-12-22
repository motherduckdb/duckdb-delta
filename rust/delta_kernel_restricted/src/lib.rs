//! Builds the kernel's default engine for applications that read tables on behalf of untrusted
//! users: it doesn't connect to the networks they must not reach. This uses nothing but the kernel's public API, so
//! the kernel doesn't need to be patched for it.

mod address;
mod engine;
mod store;

use std::sync::Arc;

use delta_kernel_ffi::error::ExternResult;
use delta_kernel_ffi::handle::Handle;
use delta_kernel_ffi::{builder_build, ExclusiveEngineBuilder, ExternEngine, SharedExternEngine};

/// Like the kernel's `builder_build`, but the engine doesn't connect to the networks in the
/// builder's [`store::BLOCKED_NETWORKS`] option, which must be set.
///
/// # Safety
///
/// Same as `builder_build`.
#[no_mangle]
pub unsafe extern "C" fn delta_build_restricted_engine(
    builder: Handle<ExclusiveEngineBuilder>,
) -> ExternResult<Handle<SharedExternEngine>> {
    store::register();
    match unsafe { builder_build(builder) } {
        ExternResult::Ok(engine) => {
            let engine = unsafe { engine.into_inner() };
            let engine: Arc<dyn ExternEngine> = Arc::new(engine::NoPresignedUrls(engine));
            ExternResult::Ok(engine.into())
        }
        error => error,
    }
}
