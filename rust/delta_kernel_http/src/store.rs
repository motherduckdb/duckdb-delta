use std::ffi::{c_char, c_void, CStr};
use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use delta_kernel::object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService,
};
use delta_kernel::object_store::{self, ClientOptions, DynObjectStore, ObjectStoreScheme};
use delta_kernel::KernelResult;
use http_body_util::BodyExt;
use url::Url;

#[repr(C)]
pub struct Header {
    name: *const c_char,
    value: *const c_char,
}

#[repr(C)]
pub struct Request {
    method: *const c_char,
    url: *const c_char,
    headers: *const Header,
    header_count: usize,
    body: *const u8,
    body_size: usize,
}

/// Filled in by the functions below
#[derive(Default)]
pub struct Response {
    status: u16,
    headers: Vec<(Vec<u8>, Vec<u8>)>,
    body: Vec<u8>,
    error: String,
}

/// # Safety
///
/// `response` must be the one that `HttpContext::send` got, and `body` must have `size` bytes.
#[no_mangle]
pub unsafe extern "C" fn delta_http_set_response(
    response: &mut Response,
    status: u16,
    body: *const u8,
    size: usize,
) {
    response.status = status;
    response.body = unsafe { std::slice::from_raw_parts(body, size) }.to_vec();
}

/// # Safety
///
/// See `delta_http_set_response`. The strings must be NUL-terminated.
#[no_mangle]
pub unsafe extern "C" fn delta_http_add_header(
    response: &mut Response,
    name: *const c_char,
    value: *const c_char,
) {
    let bytes = |text| unsafe { CStr::from_ptr(text) }.to_bytes().to_vec();
    response.headers.push((bytes(name), bytes(value)));
}

/// # Safety
///
/// See `delta_http_add_header`.
#[no_mangle]
pub unsafe extern "C" fn delta_http_set_error(response: &mut Response, error: *const c_char) {
    response.error = unsafe { CStr::from_ptr(error) }
        .to_string_lossy()
        .into_owned();
}

/// The application's side of the HTTP client. `send` is called from several threads at once.
#[repr(C)]
pub struct HttpContext {
    context: *mut c_void,
    send: extern "C" fn(context: *mut c_void, request: &Request, response: &mut Response),
    free: extern "C" fn(context: *mut c_void),
}

#[cfg(test)]
impl HttpContext {
    pub(crate) fn new(
        context: *mut c_void,
        send: extern "C" fn(*mut c_void, &Request, &mut Response),
        free: extern "C" fn(*mut c_void),
    ) -> Self {
        Self {
            context,
            send,
            free,
        }
    }
}

unsafe impl Send for HttpContext {}
unsafe impl Sync for HttpContext {}

impl Drop for HttpContext {
    fn drop(&mut self) {
        (self.free)(self.context);
    }
}

#[derive(Debug)]
struct RequestFailed(String);

impl fmt::Display for RequestFailed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for RequestFailed {}

/// object_store doesn't retry these: the application already did where that is safe
fn failed(error: impl ToString) -> HttpError {
    HttpError::new(HttpErrorKind::Unknown, RequestFailed(error.to_string()))
}

#[derive(Clone)]
struct ApplicationClient(Arc<HttpContext>);

impl fmt::Debug for ApplicationClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ApplicationClient")
    }
}

impl HttpConnector for ApplicationClient {
    fn connect(&self, _options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(self.clone()))
    }
}

#[async_trait]
impl HttpService for ApplicationClient {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let (parts, body) = request.into_parts();
        let body = body.collect().await?.to_bytes();
        let context = self.0.clone();
        let response = tokio::task::spawn_blocking(move || send(&context, &parts, &body))
            .await
            .map_err(failed)??;
        let mut builder = http::Response::builder().status(response.status);
        for (name, value) in response.headers {
            builder = builder.header(name, value);
        }
        builder.body(response.body.into()).map_err(failed)
    }
}

fn send(
    context: &HttpContext,
    parts: &http::request::Parts,
    body: &[u8],
) -> Result<Response, HttpError> {
    let string = |bytes: &[u8]| std::ffi::CString::new(bytes).map_err(failed);
    let method = string(parts.method.as_str().as_bytes())?;
    let url = string(parts.uri.to_string().as_bytes())?;
    let headers = parts
        .headers
        .iter()
        .map(|(name, value)| Ok((string(name.as_str().as_bytes())?, string(value.as_bytes())?)))
        .collect::<Result<Vec<_>, HttpError>>()?;
    let headers: Vec<_> = headers
        .iter()
        .map(|(name, value)| Header {
            name: name.as_ptr(),
            value: value.as_ptr(),
        })
        .collect();
    let request = Request {
        method: method.as_ptr(),
        url: url.as_ptr(),
        headers: headers.as_ptr(),
        header_count: headers.len(),
        body: body.as_ptr(),
        body_size: body.len(),
    };
    let mut response = Response::default();
    (context.send)(context.context, &request, &mut response);
    if response.error.is_empty() {
        Ok(response)
    } else {
        Err(failed(response.error))
    }
}

/// Like [`object_store::parse_url_opts`], which has no way to pass a connector.
pub(crate) fn application_store(
    url: &Url,
    options: Vec<(String, String)>,
    context: HttpContext,
) -> KernelResult<Arc<DynObjectStore>> {
    macro_rules! build {
        ($builder:ty, $url:expr) => {{
            let mut builder = <$builder>::new()
                .with_url($url.to_string())
                .with_http_connector(ApplicationClient(Arc::new(context)));
            for (key, value) in options {
                if let Ok(key) = key.to_ascii_lowercase().parse() {
                    builder = builder.with_config(key, value);
                }
            }
            Arc::new(builder.build()?)
        }};
    }
    let (scheme, _) = ObjectStoreScheme::parse(url).map_err(object_store::Error::from)?;
    Ok(match scheme {
        ObjectStoreScheme::AmazonS3 => build!(object_store::aws::AmazonS3Builder, url),
        ObjectStoreScheme::GoogleCloudStorage => {
            build!(object_store::gcp::GoogleCloudStorageBuilder, url)
        }
        ObjectStoreScheme::MicrosoftAzure => {
            build!(object_store::azure::MicrosoftAzureBuilder, url)
        }
        ObjectStoreScheme::Http => {
            build!(
                object_store::http::HttpBuilder,
                &url[..url::Position::BeforePath]
            )
        }
        _ => Arc::new(object_store::parse_url_opts(url, options)?.0),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    extern "C" fn echo(_: *mut c_void, request: &Request, response: &mut Response) {
        unsafe {
            let headers = std::slice::from_raw_parts(request.headers, request.header_count);
            if CStr::from_ptr(request.method) != c"PUT" {
                return delta_http_set_error(response, c"refused".as_ptr());
            }
            delta_http_add_header(response, headers[0].name, headers[0].value);
            delta_http_set_response(response, 412, request.body, request.body_size);
        }
    }

    extern "C" fn free(freed: *mut c_void) {
        unsafe { *freed.cast::<bool>() = true };
    }

    #[tokio::test]
    async fn passes_requests_to_the_application() {
        let mut freed = false;
        let client = HttpClient::new(ApplicationClient(Arc::new(HttpContext {
            context: (&raw mut freed).cast(),
            send: echo,
            free,
        })));
        let request = |method: &str| {
            http::Request::builder()
                .method(method)
                .uri("https://host/a%20b?c=d")
                .header("if-none-match", "*")
                .body(bytes::Bytes::from("body").into())
                .unwrap()
        };
        let response = client.execute(request("PUT")).await.unwrap();
        assert_eq!(response.status(), 412);
        assert_eq!(response.headers()["if-none-match"], "*");
        assert_eq!(response.into_body().bytes().await.unwrap(), "body");

        let error = client.execute(request("GET")).await.unwrap_err();
        assert_eq!(error.kind(), HttpErrorKind::Unknown);
        assert!(error.to_string().contains("refused"));
        drop(client);
        assert!(freed);
    }
}
