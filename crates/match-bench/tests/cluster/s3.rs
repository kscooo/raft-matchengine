use std::collections::HashMap;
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

#[derive(Default)]
pub struct Service {
    pub objects: HashMap<String, (String, Bytes)>,
    writes: u64,
    pub offline: bool,
    pub omit_verification: bool,
    pub unverified_reads: usize,
    pub block_manifest: bool,
    pub corrupt_downloads: bool,
    pub failed_requests: usize,
    pub failed_manifests: usize,
    pub corrupted_reads: usize,
    pub delay_next_manifest: Option<Arc<Notify>>,
    pub stale_manifests: usize,
    pub published: usize,
    pub bodies: usize,
    pub manifest_reads: usize,
    pub body_reads: usize,
}

pub async fn mock() -> (Endpoint, Arc<Mutex<Service>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let service = Arc::new(Mutex::new(Service::default()));
    let router = Router::new()
        .fallback(request)
        .layer(axum::extract::DefaultBodyLimit::max(128 * 1024 * 1024))
        .with_state(service.clone());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (
        Endpoint {
            port,
            prefix: "test-cluster".into(),
        },
        service,
    )
}

async fn request(
    State(service): State<Arc<Mutex<Service>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let path = uri.path();
    let manifest = path.ends_with("/latest.json");
    if !path.starts_with("/matching-e2e/test-cluster/market-1/")
        || !headers.contains_key(header::AUTHORIZATION)
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    if method == Method::PUT && manifest {
        let delay = service.lock().delay_next_manifest.take();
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
        Method::GET => {
            let Some((etag, mut data)) = s.objects.get(path).cloned() else {
                return StatusCode::NOT_FOUND.into_response();
            };
            if manifest {
                s.manifest_reads += 1;
            } else {
                s.body_reads += 1;
            }
            if manifest && s.omit_verification {
                let mut json: serde_json::Value = serde_json::from_slice(&data).unwrap();
                assert_eq!(
                    json.as_object_mut().unwrap().remove("learner_verified"),
                    Some(true.into())
                );
                data = serde_json::to_vec(&json).unwrap().into();
                s.unverified_reads += 1;
            }
            if !manifest && s.corrupt_downloads {
                s.corrupted_reads += 1;
                let mut bytes = data.to_vec();
                *bytes.last_mut().unwrap() ^= 1;
                data = bytes.into();
            }
            (
                [
                    (header::ETAG, etag.as_str()),
                    (header::LAST_MODIFIED, "Mon, 01 Jan 2024 00:00:00 GMT"),
                ],
                data,
            )
                .into_response()
        }
        Method::PUT => {
            if manifest && s.block_manifest {
                s.failed_manifests += 1;
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
            let allowed = match s.objects.get(path) {
                Some((etag, _)) => {
                    manifest
                        && headers
                            .get(header::IF_MATCH)
                            .is_some_and(|v| v == etag.as_str())
                }
                None => headers.get(header::IF_NONE_MATCH).is_some_and(|v| v == "*"),
            };
            if !allowed {
                if manifest {
                    s.stale_manifests += 1;
                }
                return StatusCode::PRECONDITION_FAILED.into_response();
            }
            if manifest {
                let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
                if json["group_id"] != 1 || json["version"] != 3 || json["learner_verified"] != true
                {
                    return StatusCode::BAD_REQUEST.into_response();
                }
                let key = json["key"].as_str().unwrap();
                if !s.objects.contains_key(&format!("/matching-e2e/{key}")) {
                    return StatusCode::CONFLICT.into_response();
                }
                s.published += 1;
            } else {
                s.bodies += 1;
            }
            s.writes += 1;
            let etag = format!("\"{}\"", s.writes);
            s.objects.insert(path.to_owned(), (etag.clone(), body));
            ([(header::ETAG, etag)], ()).into_response()
        }
        _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
    }
}
