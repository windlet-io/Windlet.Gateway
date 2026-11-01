use std::collections::HashMap;
use std::convert::Infallible;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use bytes::Bytes;
use http_body::{Body, Frame};
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::{self, HeaderMap, HeaderName, HeaderValue};
use hyper::service::service_fn;
use hyper::upgrade::OnUpgrade;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;

use crate::address::{addressed, Addressed};
use crate::platform::{hash_of, Platform, Route};
use crate::routes::Routes;
use crate::settings::Settings;
use crate::tunnels::Tunnels;

type Error = Box<dyn std::error::Error + Send + Sync>;
type Answer = Response<BoxBody<Bytes, Error>>;

const TUNNEL_PROTOCOL: &str = "windlet-tunnel";
const API_KEY: &str = "x-api-key";
const NEVER_PASSED: [&str; 13] = [
    API_KEY,
    "authorization",
    "proxy-authorization",
    "proxy-authenticate",
    "forwarded",
    "x-forwarded-for",
    "x-forwarded-host",
    "x-forwarded-proto",
    "x-forwarded-port",
    "x-real-ip",
    "keep-alive",
    "te",
    "trailer",
];

pub struct Gateway {
    settings: Settings,
    platform: Arc<dyn Platform>,
    routes: Routes,
    tunnels: Tunnels,
    relayed: Mutex<HashMap<String, Arc<AtomicU64>>>,
}

impl Gateway {
    pub fn new(settings: Settings, platform: Arc<dyn Platform>) -> Self {
        Self {
            routes: Routes::new(settings.key_bound),
            settings,
            platform,
            tunnels: Tunnels::default(),
            relayed: Mutex::new(HashMap::new()),
        }
    }

    pub async fn serve(self: Arc<Self>, listener: TcpListener) {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                continue;
            };
            let gateway = self.clone();
            tokio::spawn(async move {
                let service = service_fn(move |request| {
                    let gateway = gateway.clone();
                    async move { Ok::<_, Infallible>(gateway.answer(request).await) }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(socket), service)
                    .with_upgrades()
                    .await;
            });
        }
    }

    pub fn relayed_bytes(&self, order: &str) -> u64 {
        self.relayed
            .lock()
            .unwrap()
            .get(order)
            .map_or(0, |count| count.load(Ordering::Relaxed))
    }

    async fn answer(self: Arc<Self>, request: Request<Incoming>) -> Answer {
        let host = request
            .headers()
            .get(header::HOST)
            .and_then(|h| h.to_str().ok())
            .unwrap_or_default()
            .to_string();
        match addressed(&host, &self.settings.domain) {
            Addressed::Tunnel => self.attach(request).await,
            Addressed::Order(order) => self.carry(&order, request).await,
            Addressed::Nothing => said(StatusCode::NOT_FOUND, "Nothing is served at this address."),
        }
    }

    async fn attach(self: Arc<Self>, mut request: Request<Incoming>) -> Answer {
        let Some(key) = key_of(request.headers()) else {
            return no_key();
        };
        let wants_tunnel = request
            .headers()
            .get(header::UPGRADE)
            .is_some_and(|u| u.as_bytes().eq_ignore_ascii_case(TUNNEL_PROTOCOL.as_bytes()));
        if !wants_tunnel {
            return said(
                StatusCode::UPGRADE_REQUIRED,
                "This address carries a node's tunnel and nothing else.",
            );
        }
        let node = match self.platform.node_of(&hash_of(&key)).await {
            Ok(Some(node)) => node,
            Ok(None) => return said(StatusCode::UNAUTHORIZED, "This key is no node's."),
            Err(_) => {
                return said(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "The platform did not answer. Connect again.",
                )
            }
        };
        let upgrade = hyper::upgrade::on(&mut request);
        let gateway = self.clone();
        tokio::spawn(async move {
            if let Ok(upgraded) = upgrade.await {
                gateway.tunnels.hold(&node, TokioIo::new(upgraded)).await;
            }
        });
        let mut answer = Response::new(empty());
        *answer.status_mut() = StatusCode::SWITCHING_PROTOCOLS;
        answer
            .headers_mut()
            .insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
        answer
            .headers_mut()
            .insert(header::UPGRADE, HeaderValue::from_static(TUNNEL_PROTOCOL));
        answer
    }

    async fn carry(self: Arc<Self>, order: &str, mut request: Request<Incoming>) -> Answer {
        let Some(key) = key_of(request.headers()) else {
            return no_key();
        };
        let route = match self.routes.route(self.platform.as_ref(), order, &hash_of(&key)).await {
            Ok(Some(route)) => route,
            Ok(None) => {
                return said(
                    StatusCode::NOT_FOUND,
                    "No running job that this key may reach listens at this address. Check the order's endpoint with get-job.",
                )
            }
            Err(_) => return said(StatusCode::SERVICE_UNAVAILABLE, "The platform did not answer. Try again."),
        };
        let count = self.count_of(&route);
        if count.load(Ordering::Relaxed) >= self.settings.relay_bytes_per_order {
            return said(
                StatusCode::TOO_MANY_REQUESTS,
                "This order has carried all the traffic an order may. Order again to carry more.",
            );
        }
        let Some(mut stream) = self.tunnels.stream_to(&route.node).await else {
            return said(
                StatusCode::BAD_GATEWAY,
                "The machine running this job is not connected to the gateway right now. Try again.",
            );
        };
        if stream.write_all(format!("{}\n", route.order).as_bytes()).await.is_err() {
            return unreachable_job();
        }
        let Ok((mut sender, connection)) = hyper::client::conn::http1::handshake(TokioIo::new(stream)).await else {
            return unreachable_job();
        };
        tokio::spawn(connection.with_upgrades());

        let from_caller: Option<OnUpgrade> = wants_upgrade(request.headers()).then(|| hyper::upgrade::on(&mut request));
        let (mut parts, body) = request.into_parts();
        cleaned_for_job(&mut parts.headers, from_caller.is_some());
        let body = Counted {
            inner: body,
            count: count.clone(),
        }
        .boxed();
        let Ok(mut answer) = sender.send_request(Request::from_parts(parts, body)).await else {
            return unreachable_job();
        };

        if answer.status() == StatusCode::SWITCHING_PROTOCOLS {
            if let Some(from_caller) = from_caller {
                let from_job = hyper::upgrade::on(&mut answer);
                let count = count.clone();
                tokio::spawn(async move {
                    if let (Ok(caller), Ok(job)) = (from_caller.await, from_job.await) {
                        let (mut caller, mut job) = (TokioIo::new(caller), TokioIo::new(job));
                        if let Ok((up, down)) = tokio::io::copy_bidirectional(&mut caller, &mut job).await {
                            count.fetch_add(up + down, Ordering::Relaxed);
                        }
                    }
                });
            }
            let (parts, _) = answer.into_parts();
            return Response::from_parts(parts, empty());
        }

        let (mut parts, body) = answer.into_parts();
        cleaned_for_caller(&mut parts.headers);
        let body = Counted { inner: body, count }.boxed();
        Response::from_parts(parts, body)
    }

    fn count_of(&self, route: &Route) -> Arc<AtomicU64> {
        self.relayed
            .lock()
            .unwrap()
            .entry(route.order.clone())
            .or_default()
            .clone()
    }
}

fn key_of(headers: &HeaderMap) -> Option<String> {
    if let Some(key) = headers.get(API_KEY).and_then(|k| k.to_str().ok()) {
        return Some(key.to_string());
    }
    let bearer = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let (scheme, token) = bearer.split_once(' ')?;
    scheme.eq_ignore_ascii_case("bearer").then(|| token.trim().to_string())
}

fn wants_upgrade(headers: &HeaderMap) -> bool {
    headers.contains_key(header::UPGRADE)
}

fn named_by_connection(headers: &HeaderMap) -> Vec<HeaderName> {
    headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .filter_map(|name| HeaderName::from_bytes(name.trim().as_bytes()).ok())
        .collect()
}

fn cleaned_for_job(headers: &mut HeaderMap, upgrading: bool) {
    for name in named_by_connection(headers) {
        if !(upgrading && name == header::UPGRADE) {
            headers.remove(name);
        }
    }
    for name in NEVER_PASSED {
        headers.remove(name);
    }
    if upgrading {
        headers.insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
    } else {
        headers.remove(header::CONNECTION);
        headers.remove(header::UPGRADE);
    }
}

fn cleaned_for_caller(headers: &mut HeaderMap) {
    for name in named_by_connection(headers) {
        headers.remove(name);
    }
    headers.remove(header::CONNECTION);
    headers.remove("keep-alive");
    let cookies: Vec<HeaderValue> = headers
        .get_all(header::SET_COOKIE)
        .iter()
        .filter(|cookie| !names_a_domain(cookie.as_bytes()))
        .cloned()
        .collect();
    headers.remove(header::SET_COOKIE);
    for cookie in cookies {
        headers.append(header::SET_COOKIE, cookie);
    }
}

fn names_a_domain(cookie: &[u8]) -> bool {
    String::from_utf8_lossy(cookie)
        .split(';')
        .skip(1)
        .any(|attribute| attribute.trim().to_ascii_lowercase().starts_with("domain"))
}

fn empty() -> BoxBody<Bytes, Error> {
    Full::new(Bytes::new()).map_err(|never| match never {}).boxed()
}

fn said(status: StatusCode, words: &'static str) -> Answer {
    let mut answer = Response::new(
        Full::new(Bytes::from_static(words.as_bytes()))
            .map_err(|never| match never {})
            .boxed(),
    );
    *answer.status_mut() = status;
    answer.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    answer
}

fn no_key() -> Answer {
    let mut answer = said(
        StatusCode::UNAUTHORIZED,
        "Send the account's key, as X-Api-Key or as Authorization: Bearer.",
    );
    answer
        .headers_mut()
        .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    answer
}

fn unreachable_job() -> Answer {
    said(
        StatusCode::BAD_GATEWAY,
        "The job did not answer on its port. It may still be starting, or it may have ended: read its logs.",
    )
}

struct Counted<B> {
    inner: B,
    count: Arc<AtomicU64>,
}

impl<B> Body for Counted<B>
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: Into<Error>,
{
    type Data = Bytes;
    type Error = Error;

    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, Error>>> {
        let polled = Pin::new(&mut self.inner).poll_frame(cx);
        match polled {
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    self.count.fetch_add(data.len() as u64, Ordering::Relaxed);
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e.into()))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_is_read_from_either_header() {
        let mut headers = HeaderMap::new();
        headers.insert(API_KEY, HeaderValue::from_static("one"));
        assert_eq!(key_of(&headers).as_deref(), Some("one"));
        let mut headers = HeaderMap::new();
        headers.insert(header::AUTHORIZATION, HeaderValue::from_static("Bearer two"));
        assert_eq!(key_of(&headers).as_deref(), Some("two"));
        let mut headers = HeaderMap::new();
        headers.insert(header::AUTHORIZATION, HeaderValue::from_static("Basic three"));
        assert_eq!(key_of(&headers), None);
    }

    #[test]
    fn a_cookie_naming_a_domain_is_recognised_however_it_is_written() {
        assert!(names_a_domain(b"a=1; Path=/; Domain=.synion.io"));
        assert!(names_a_domain(b"a=1;domain=synion.io"));
        assert!(!names_a_domain(b"domain=1; Path=/"));
    }
}
