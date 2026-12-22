use std::sync::Arc;

use bytes::Bytes;
use delta_kernel::schema::SchemaRef;
use delta_kernel::{
    CancellationTokenRef, Engine, EngineData, EvaluationHandler, FileDataReadResultIterator,
    FileMeta, FileSize, FileSlice, JsonHandler, KernelError, KernelResult,
    KernelResultIteratorStatic, ParquetFooter, ParquetHandler, PredicateRef, StorageHandler,
};
use delta_kernel_default_engine::executor::tokio::TokioMultiThreadExecutor;
use delta_kernel_default_engine::DefaultEngine;
use url::Url;

/// The default engine reads presigned URLs with its own HTTP client instead of its object store. A
/// table can contain them, for example as the path of a deletion vector, so this refuses to read
/// them.
pub(crate) struct HttpEngine(pub(crate) DefaultEngine<TokioMultiThreadExecutor>);

impl Engine for HttpEngine {
    fn evaluation_handler(&self) -> Arc<dyn EvaluationHandler> {
        self.0.evaluation_handler()
    }

    fn storage_handler(&self) -> Arc<dyn StorageHandler> {
        Arc::new(NoPresignedUrls(self.0.storage_handler()))
    }

    fn json_handler(&self) -> Arc<dyn JsonHandler> {
        self.0.json_handler()
    }

    fn parquet_handler(&self) -> Arc<dyn ParquetHandler> {
        Arc::new(NoPresignedUrls(self.0.parquet_handler()))
    }
}

struct NoPresignedUrls<T: ?Sized>(Arc<T>);

fn check<'a>(urls: impl IntoIterator<Item = &'a Url>) -> KernelResult<()> {
    // The signature is in the query, which the other URLs don't have
    if urls.into_iter().any(|url| url.query().is_some()) {
        return Err(KernelError::generic(
            "Reading presigned URLs is not supported",
        ));
    }
    Ok(())
}

impl StorageHandler for NoPresignedUrls<dyn StorageHandler> {
    fn list_from(&self, path: &Url) -> KernelResult<KernelResultIteratorStatic<FileMeta>> {
        self.0.list_from(path)
    }

    fn list_from_with_cancellation(
        &self,
        path: &Url,
        token: Option<CancellationTokenRef>,
    ) -> KernelResult<KernelResultIteratorStatic<FileMeta>> {
        self.0.list_from_with_cancellation(path, token)
    }

    fn read_files(&self, files: Vec<FileSlice>) -> KernelResult<KernelResultIteratorStatic<Bytes>> {
        self.read_files_with_cancellation(files, None)
    }

    fn read_files_with_cancellation(
        &self,
        files: Vec<FileSlice>,
        token: Option<CancellationTokenRef>,
    ) -> KernelResult<KernelResultIteratorStatic<Bytes>> {
        check(files.iter().map(|(url, _)| url))?;
        self.0.read_files_with_cancellation(files, token)
    }

    fn copy_atomic(&self, src: &Url, dest: &Url) -> KernelResult<()> {
        self.0.copy_atomic(src, dest)
    }

    fn put(&self, path: &Url, data: Bytes, overwrite: bool) -> KernelResult<()> {
        self.0.put(path, data, overwrite)
    }

    fn head(&self, path: &Url) -> KernelResult<FileMeta> {
        self.0.head(path)
    }

    fn delete(&self, path: &Url) -> KernelResult<()> {
        self.0.delete(path)
    }
}

impl ParquetHandler for NoPresignedUrls<dyn ParquetHandler> {
    fn read_parquet_files(
        &self,
        files: &[FileMeta],
        schema: SchemaRef,
        predicate: Option<PredicateRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        self.read_parquet_files_with_cancellation(files, schema, predicate, None)
    }

    fn read_parquet_files_with_cancellation(
        &self,
        files: &[FileMeta],
        schema: SchemaRef,
        predicate: Option<PredicateRef>,
        token: Option<CancellationTokenRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        check(files.iter().map(|file| &file.location))?;
        self.0
            .read_parquet_files_with_cancellation(files, schema, predicate, token)
    }

    fn write_parquet_file(
        &self,
        location: Url,
        data: KernelResultIteratorStatic<Box<dyn EngineData>>,
    ) -> KernelResult<FileSize> {
        self.0.write_parquet_file(location, data)
    }

    fn read_parquet_footer(&self, file: &FileMeta) -> KernelResult<ParquetFooter> {
        self.read_parquet_footer_with_cancellation(file, None)
    }

    fn read_parquet_footer_with_cancellation(
        &self,
        file: &FileMeta,
        token: Option<CancellationTokenRef>,
    ) -> KernelResult<ParquetFooter> {
        check([&file.location])?;
        self.0.read_parquet_footer_with_cancellation(file, token)
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::c_void;

    use super::*;
    use crate::store::{HttpContext, Request, Response};

    #[test]
    fn refuses_presigned_urls() {
        extern "C" fn send(_: *mut c_void, _: &Request, _: &mut Response) {}
        extern "C" fn free(_: *mut c_void) {}
        let http = HttpContext::new(std::ptr::null_mut(), send, free);
        let engine = crate::build_engine("s3://bucket/table", vec![], http).unwrap();
        let url: Url = "http://127.0.0.1:1/x?X-Amz-Signature=x".parse().unwrap();
        let file = FileMeta::new(url.clone(), 0, 1);
        let schema = Arc::new(delta_kernel::schema::StructType::try_new([]).unwrap());
        let parquet = engine.parquet_handler();
        let errors = [
            engine.storage_handler().read_files(vec![(url, None)]).err(),
            parquet
                .read_parquet_files(&[file.clone()], schema, None)
                .err(),
            parquet.read_parquet_footer(&file).err(),
        ];
        for error in errors {
            assert!(error.unwrap().to_string().contains("presigned"));
        }
    }
}
