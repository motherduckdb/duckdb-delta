use std::collections::HashMap;
use std::error::Error;
use std::sync::{Arc, Once};
use std::time::Duration;

use async_trait::async_trait;
use delta_kernel::object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService,
};
use delta_kernel::object_store::path::Path;
use delta_kernel::object_store::{
    self, ClientConfigKey, ClientOptions, ObjectStore, ObjectStoreScheme,
};
use delta_kernel_default_engine::storage::insert_url_handler;
use url::{Host, Url};

use crate::address::AddressFilter;

/// The options of the kernel's engine builder with the networks for the [`AddressFilter`]. Without
/// the first one there is no filter.
pub(crate) const BLOCKED_NETWORKS: &str = "blocked_networks";
const ALLOWED_NETWORKS: &str = "allowed_networks";

#[derive(Debug)]
struct ConnectRefused;

impl std::fmt::Display for ConnectRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Connecting to this address is not allowed")
    }
}

impl Error for ConnectRefused {}

/// reqwest only asks the resolver about names, so hosts that are IP addresses are checked here.
fn check_ip_host(filter: &AddressFilter, url: &Url) -> Result<(), ConnectRefused> {
    let allowed = match url.host() {
        Some(Host::Ipv4(ip)) => filter.allows(ip.into()),
        Some(Host::Ipv6(ip)) => filter.allows(ip.into()),
        _ => true,
    };
    allowed.then_some(()).ok_or(ConnectRefused)
}

struct FilteringResolver(AddressFilter);

impl reqwest::dns::Resolve for FilteringResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let filter = self.0.clone();
        Box::pin(async move {
            let mut addresses: Vec<_> =
                tokio::net::lookup_host((name.as_str(), 0)).await?.collect();
            addresses.retain(|address| filter.allows(address.ip()));
            if addresses.is_empty() {
                return Err(ConnectRefused.into());
            }
            Ok(Box::new(addresses.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

struct FilteringConnector(AddressFilter);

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
    filter: AddressFilter,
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

/// Makes the kernel build its object stores with [`build_store`]. That is for the whole process, but
/// changes nothing for engines without [`BLOCKED_NETWORKS`].
pub(crate) fn register() {
    static REGISTERED: Once = Once::new();
    REGISTERED.call_once(|| {
        // All schemes for which object_store has a store that uses the network
        for scheme in [
            "s3", "s3a", "gs", "az", "adl", "azure", "abfs", "abfss", "http", "https",
        ] {
            insert_url_handler(scheme, Arc::new(build_store)).unwrap();
        }
    });
}

fn build_store(
    url: &Url,
    mut options: HashMap<String, String>,
) -> object_store::Result<(Box<dyn ObjectStore>, Path)> {
    let Some(blocked) = options.remove(BLOCKED_NETWORKS) else {
        return object_store::parse_url_opts(url, options);
    };
    let allowed = options.remove(ALLOWED_NETWORKS).unwrap_or_default();
    let filter =
        AddressFilter::new(&blocked, &allowed).map_err(|err| object_store::Error::Generic {
            store: "AddressFilter",
            source: err.into(),
        })?;
    // object_store::parse_url_opts has no way to pass a connector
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
            Box::new(builder.build()?)
        }};
    }
    let (scheme, path) = ObjectStoreScheme::parse(url)?;
    let store: Box<dyn ObjectStore> = match scheme {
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
        _ => {
            return Err(object_store::Error::NotImplemented {
                operation: format!("reading {}:// URLs", url.scheme()),
                implementer: "AddressFilter".into(),
            })
        }
    };
    Ok((store, path))
}
