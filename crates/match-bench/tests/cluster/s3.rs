use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use match_raft::S3Snapshots;
use object_store::RetryConfig;
use object_store::aws::AmazonS3Builder;
use parking_lot::Mutex;
use tokio::net::TcpListener;
use tokio::sync::Notify;

const INDEX: &str = "x-amz-meta-log-index";

pub struct Endpoint {
    pub port: u16,
    pub prefix: String,
}

impl Endpoint {
    pub async fn compatible() -> Self {
        match std::env::var("MATCH_E2E_MOTO_PORT") {
            Ok(port) => Self {
                port: port.parse().unwrap(),
                prefix: format!("cluster-{}", rand::random::<u64>()),
            },
            Err(_) => mock().await.0,
        }
    }

    pub fn client(&self) -> S3Snapshots {
        let builder = AmazonS3Builder::new()
            .with_bucket_name("matching-e2e")
            .with_region("us-east-1")
            .with_endpoint(format!("http://127.0.0.1:{}", self.port))
            .with_virtual_hosted_style_request(false)
            .with_allow_http(true)
            .with_access_key_id("test")
            .with_secret_access_key("test")
            .with_retry(RetryConfig {
                max_retries: 0,
                ..Default::default()
            });
        S3Snapshots::new(builder, &self.prefix)
            .unwrap()
            .with_poll_interval(Duration::from_millis(50))
    }
}

#[derive(Clone)]
pub struct Object {
    index: String,
    pub body: Bytes,
}

#[derive(Default)]
pub struct Service {
    pub object: Option<Object>,
    pub published: usize,
    pub offline: bool,
    pub failed_requests: usize,
    pub block_uploads: bool,
    pub failed_uploads: usize,
    pub delay_next_upload: Option<Arc<Notify>>,
    pub stale_uploads: usize,
    pub corrupt_downloads: bool,
    pub corrupted_reads: usize,
    pub polls: usize,
    pub downloads: usize,
}

pub async fn mock() -> (Endpoint, Arc<Mutex<Service>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let service = Arc::new(Mutex::new(Service::default()));
    let router = Router::new()
        .fallback(request)
        .layer(axum::extract::DefaultBodyLimit::max(128 << 20))
        .with_state(service.clone());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let prefix = "test-cluster".into();
    (Endpoint { port, prefix }, service)
}

async fn request(
    State(service): State<Arc<Mutex<Service>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let known = uri.path() == "/matching-e2e/test-cluster/market-1.snapshot";
    if !known || !headers.contains_key(header::AUTHORIZATION) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if method == Method::PUT {
        let delay = service.lock().delay_next_upload.take();
        if let Some(release) = delay {
            release.notified().await;
        }
    }
    let mut s = service.lock();
    if s.offline {
        s.failed_requests += 1;
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    match method {
        Method::HEAD | Method::GET => s.get(method == Method::HEAD, &headers),
        Method::PUT => s.put(&headers, body),
        _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
    }
}

impl Service {
    fn e_tag(&self) -> String {
        format!("\"{}\"", self.published)
    }

    fn get(&mut self, head: bool, headers: &HeaderMap) -> Response {
        self.polls += usize::from(head);
        let Some(Object { index, mut body }) = self.object.clone() else {
            return StatusCode::NOT_FOUND.into_response();
        };
        let e_tag = self.e_tag();
        if !head {
            if headers[header::IF_MATCH] != e_tag.as_str() {
                return StatusCode::PRECONDITION_FAILED.into_response();
            }
            self.downloads += 1;
            if self.corrupt_downloads {
                let mut bytes = body.to_vec();
                *bytes.last_mut().unwrap() ^= 1;
                body = bytes.into();
                self.corrupted_reads += 1;
            }
        }
        let headers = [
            (header::ETAG.as_str(), e_tag),
            ("last-modified", "Mon, 01 Jan 2024 00:00:00 GMT".to_owned()),
            ("content-length", body.len().to_string()),
            (INDEX, index),
        ];
        (headers, body).into_response()
    }

    fn put(&mut self, headers: &HeaderMap, body: Bytes) -> Response {
        if self.block_uploads {
            self.failed_uploads += 1;
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        let has = |name, value: &str| headers.get(name).is_some_and(|v| v == value);
        let allowed = match self.object {
            Some(_) => has(header::IF_MATCH, &self.e_tag()),
            None => has(header::IF_NONE_MATCH, "*"),
        };
        if !allowed {
            self.stale_uploads += 1;
            return StatusCode::PRECONDITION_FAILED.into_response();
        }
        let index = headers[INDEX].to_str().unwrap().to_owned();
        self.object = Some(Object { index, body });
        self.published += 1;
        ([(header::ETAG, self.e_tag())], ()).into_response()
    }
}
