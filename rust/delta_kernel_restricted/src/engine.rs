use std::sync::Arc;

use bytes::Bytes;
use delta_kernel::schema::SchemaRef;
use delta_kernel::{
    Engine, EngineData, EvaluationHandler, FileDataReadResultIterator, FileMeta, FileSize,
    FileSlice, JsonHandler, KernelError, KernelResult, KernelResultIteratorStatic, ParquetFooter,
    ParquetHandler, PredicateRef, StorageHandler,
};
use delta_kernel_ffi::error::AllocateError;
use delta_kernel_ffi::ExternEngine;
use url::Url;

/// The default engine reads presigned URLs without its object store, which would bypass the address
/// filter. A table can contain them, for example as the path of a deletion vector, so this refuses
/// to read them. Everything else is passed on.
pub(crate) struct NoPresignedUrls<T: ?Sized>(pub(crate) Arc<T>);

fn check(url: &Url) -> KernelResult<()> {
    // The signature is in the query, which the other URLs don't have
    match url.query() {
        Some(_) => Err(KernelError::generic(
            "Reading presigned URLs is not supported",
        )),
        None => Ok(()),
    }
}

impl StorageHandler for NoPresignedUrls<dyn StorageHandler> {
    fn read_files(&self, files: Vec<FileSlice>) -> KernelResult<KernelResultIteratorStatic<Bytes>> {
        files.iter().try_for_each(|(url, _)| check(url))?;
        self.0.read_files(files)
    }
    fn list_from(&self, path: &Url) -> KernelResult<KernelResultIteratorStatic<FileMeta>> {
        self.0.list_from(path)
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
        files.iter().try_for_each(|file| check(&file.location))?;
        self.0.read_parquet_files(files, schema, predicate)
    }
    fn read_parquet_footer(&self, file: &FileMeta) -> KernelResult<ParquetFooter> {
        check(&file.location)?;
        self.0.read_parquet_footer(file)
    }
    fn write_parquet_file(
        &self,
        location: Url,
        data: KernelResultIteratorStatic<Box<dyn EngineData>>,
    ) -> KernelResult<FileSize> {
        self.0.write_parquet_file(location, data)
    }
}

impl Engine for NoPresignedUrls<dyn Engine> {
    fn storage_handler(&self) -> Arc<dyn StorageHandler> {
        Arc::new(NoPresignedUrls(self.0.storage_handler()))
    }
    fn parquet_handler(&self) -> Arc<dyn ParquetHandler> {
        Arc::new(NoPresignedUrls(self.0.parquet_handler()))
    }
    fn json_handler(&self) -> Arc<dyn JsonHandler> {
        self.0.json_handler()
    }
    fn evaluation_handler(&self) -> Arc<dyn EvaluationHandler> {
        self.0.evaluation_handler()
    }
}

impl ExternEngine for NoPresignedUrls<dyn ExternEngine> {
    fn engine(&self) -> Arc<dyn Engine> {
        Arc::new(NoPresignedUrls(self.0.engine()))
    }
    fn error_allocator(&self) -> &dyn AllocateError {
        self.0.error_allocator()
    }
}
