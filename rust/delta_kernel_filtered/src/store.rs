use std::error::Error;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use delta_kernel::object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService,
};
use delta_kernel::object_store::{
    self, ClientConfigKey, ClientOptions, DynObjectStore, ObjectStoreScheme,
};
use delta_kernel::KernelResult;
use url::{Host, Url};

/// Returns whether connecting to the address is allowed.
pub(crate) type ConnectFilter = Arc<dyn Fn(IpAddr) -> bool + Send + Sync>;

#[derive(Debug)]
struct ConnectRefused;

impl std::fmt::Display for ConnectRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Connecting to this address is not allowed")
    }
}

impl Error for ConnectRefused {}

/// reqwest only asks the resolver about names, so hosts that are IP addresses are checked here.
fn check_ip_host(filter: &ConnectFilter, url: &Url) -> Result<(), ConnectRefused> {
    let allowed = match url.host() {
        Some(Host::Ipv4(ip)) => filter(ip.into()),
        Some(Host::Ipv6(ip)) => filter(ip.into()),
        _ => true,
    };
    allowed.then_some(()).ok_or(ConnectRefused)
}

struct FilteringResolver(ConnectFilter);

impl reqwest::dns::Resolve for FilteringResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let filter = self.0.clone();
        Box::pin(async move {
            let mut addresses: Vec<_> =
                tokio::net::lookup_host((name.as_str(), 0)).await?.collect();
            addresses.retain(|address| filter(address.ip()));
            if addresses.is_empty() {
                return Err(ConnectRefused.into());
            }
            Ok(Box::new(addresses.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

struct FilteringConnector(ConnectFilter);

impl std::fmt::Debug for FilteringConnector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FilteringConnector")
    }
}

impl HttpConnector for FilteringConnector {
    /// Of the client options only `allow_http` is supported. The timeouts are object_store's
    /// defaults.
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        let allow_http = options.get_config_value(&ClientConfigKey::AllowHttp);
        let filter = self.0.clone();
        let client = reqwest::Client::builder()
            .https_only(allow_http.as_deref() != Some("true"))
            .timeout(Duration::from_secs(30))
            .connect_timeout(Duration::from_secs(5))
            // The filter would only see the proxy's address
            .no_proxy()
            .dns_resolver(Arc::new(FilteringResolver(self.0.clone())))
            .redirect(reqwest::redirect::Policy::custom(move |attempt| {
                if attempt.previous().len() > 10 {
                    return attempt.error("too many redirects");
                }
                match check_ip_host(&filter, attempt.url()) {
                    Ok(()) => attempt.follow(),
                    Err(refused) => attempt.error(refused),
                }
            }))
            .build()
            .map_err(|source| object_store::Error::Generic {
                store: "FilteringConnector",
                source: source.into(),
            })?;
        Ok(HttpClient::new(FilteringClient {
            client,
            filter: self.0.clone(),
        }))
    }
}

struct FilteringClient {
    client: reqwest::Client,
    filter: ConnectFilter,
}

impl std::fmt::Debug for FilteringClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FilteringClient")
    }
}

#[async_trait]
impl HttpService for FilteringClient {
    async fn call(&self, req: HttpRequest) -> Result<HttpResponse, HttpError> {
        // object_store retries connection errors for minutes, but not unknown ones
        let refused = || HttpError::new(HttpErrorKind::Unknown, ConnectRefused);
        let url = Url::parse(&req.uri().to_string())
            .map_err(|err| HttpError::new(HttpErrorKind::Request, err))?;
        check_ip_host(&self.filter, &url).map_err(|_| refused())?;
        self.client.call(req).await.map_err(|err| {
            let mut cause: Option<&(dyn Error + 'static)> = Some(&err);
            while let Some(current) = cause {
                if current.is::<ConnectRefused>() {
                    return refused();
                }
                cause = current.source();
            }
            err
        })
    }
}

/// Like [`object_store::parse_url_opts`], which has no way to pass a connector.
pub(crate) fn filtered_store(
    url: &Url,
    options: impl IntoIterator<Item = (String, String)>,
    filter: ConnectFilter,
) -> KernelResult<Arc<DynObjectStore>> {
    macro_rules! build {
        ($builder:ty, $url:expr) => {{
            let mut builder = <$builder>::new()
                .with_url($url.to_string())
                .with_http_connector(FilteringConnector(filter));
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
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    async fn error_of(url: &str, filter: ConnectFilter) -> String {
        let options = ClientOptions::new().with_allow_http(true);
        let client = FilteringConnector(filter).connect(&options).unwrap();
        let mut request = HttpRequest::new(bytes::Bytes::new().into());
        *request.uri_mut() = url.parse().unwrap();
        let err = client.execute(request).await.unwrap_err();
        assert_eq!(err.kind(), HttpErrorKind::Unknown, "{url}: {err}");
        err.to_string()
    }

    #[tokio::test]
    async fn refuses_addresses_and_names() {
        for host in ["127.0.0.1", "[::1]", "2130706433", "0x7f.1", "localhost"] {
            let err = error_of(
                &format!("http://{host}:1/"),
                Arc::new(|ip| !ip.is_loopback()),
            )
            .await;
            assert!(err.contains("is not allowed"), "{host}: {err}");
        }
    }

    #[tokio::test]
    async fn refuses_redirects() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let _ = socket.read(&mut [0; 1024]).await.unwrap();
            let response =
                "HTTP/1.1 302 Found\r\nLocation: http://10.0.0.1/\r\nContent-Length: 0\r\n\r\n";
            socket.write_all(response.as_bytes()).await.unwrap();
        });
        let err = error_of(
            &format!("http://127.0.0.1:{port}/"),
            Arc::new(|ip| ip.is_loopback()),
        )
        .await;
        assert!(err.contains("is not allowed"), "{err}");
    }
}
