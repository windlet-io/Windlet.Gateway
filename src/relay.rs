use std::collections::HashMap;
use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body::{Body, Frame};
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::{self, HeaderMap, HeaderName, HeaderValue};
use hyper::service::service_fn;
use hyper::upgrade::OnUpgrade;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpListener;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};

use crate::address::{addressed, Addressed};
use crate::platform::{hash_of, Caller, Platform, Route};
use crate::routes::Routes;
use crate::settings::Settings;
use crate::tunnels::Tunnels;

type Error = Box<dyn std::error::Error + Send + Sync>;
type Answer = Response<UnsyncBoxBody<Bytes, Error>>;

const TUNNEL_PROTOCOLS: [&str; 2] = ["windlet-tunnel", "windlet-node-member-tunnel"];
const API_KEY: &str = "x-api-key";
const FORWARDING_PREFIX: &str = "x-forwarded-";
const NEVER_PASSED: [&str; 14] = [
    API_KEY,
    "authorization",
    "proxy-authorization",
    "proxy-authenticate",
    "forwarded",
    "via",
    "x-real-ip",
    "x-client-ip",
    "x-cluster-client-ip",
    "x-original-forwarded-for",
    "true-client-ip",
    "cf-connecting-ip",
    "keep-alive",
    "te",
];
const ACCEPT_AGAIN: Duration = Duration::from_millis(100);
const SWEEP_EVERY: Duration = Duration::from_secs(3600);
const CARRIED_KEPT: Duration = Duration::from_secs(8 * 24 * 3600);
const TELL_EVERY: Duration = Duration::from_secs(300);

struct Carried {
    bytes: AtomicU64,
    told: AtomicU64,
    streams: Arc<Semaphore>,
    last: Mutex<Instant>,
}

struct Lease {
    carried: Arc<Carried>,
    limit: Arc<AtomicU64>,
    moved: Arc<AtomicU64>,
    cut: CancellationToken,
    _stream: OwnedSemaphorePermit,
}

impl Lease {
    fn add(&self, bytes: u64) {
        self.moved.fetch_add(bytes, Ordering::Relaxed);
        if self.carried.bytes.fetch_add(bytes, Ordering::Relaxed) + bytes > self.limit.load(Ordering::Relaxed) {
            self.cut.cancel();
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        *self.carried.last.lock().unwrap() = Instant::now();
        self.cut.cancel();
    }
}

pub struct Gateway {
    settings: Settings,
    platform: Arc<dyn Platform>,
    routes: Routes,
    tunnels: Tunnels,
    connections: Arc<Semaphore>,
    relayed: Mutex<HashMap<String, Arc<Carried>>>,
}

impl Gateway {
    pub fn new(settings: Settings, platform: Arc<dyn Platform>) -> Self {
        Self {
            routes: Routes::new(settings.key_bound, settings.platform_asks),
            connections: Arc::new(Semaphore::new(settings.connections)),
            settings,
            platform,
            tunnels: Tunnels::default(),
            relayed: Mutex::new(HashMap::new()),
        }
    }

    pub async fn serve(self: Arc<Self>, listener: TcpListener) {
        let sweeper = Arc::downgrade(&self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(SWEEP_EVERY).await;
                let Some(gateway) = sweeper.upgrade() else {
                    return;
                };
                gateway.forget_carried_before(CARRIED_KEPT);
            }
        });
        let teller = Arc::downgrade(&self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(TELL_EVERY).await;
                let Some(gateway) = teller.upgrade() else {
                    return;
                };
                gateway.tell_carried();
            }
        });
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                tokio::time::sleep(ACCEPT_AGAIN).await;
                continue;
            };
            let Ok(connection) = self.connections.clone().acquire_owned().await else {
                return;
            };
            let gateway = self.clone();
            tokio::spawn(async move {
                let _connection = connection;
                let header_bound = gateway.settings.header_bound;
                let service = service_fn(move |request| {
                    let gateway = gateway.clone();
                    async move { Ok::<_, Infallible>(gateway.answer(request).await) }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .timer(TokioTimer::new())
                    .header_read_timeout(header_bound)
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
            .map_or(0, |carried| carried.bytes.load(Ordering::Relaxed))
    }

    pub fn tell_carried(&self) {
        for (order, bytes) in self.carried_since_told() {
            tracing::info!(order = %order, bytes, "an order's traffic");
        }
    }

    pub fn carried_since_told(&self) -> Vec<(String, u64)> {
        self.relayed
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(order, carried)| {
                let bytes = carried.bytes.load(Ordering::Relaxed);
                (carried.told.swap(bytes, Ordering::Relaxed) != bytes).then(|| (order.clone(), bytes))
            })
            .collect()
    }

    pub fn orders_remembered(&self) -> usize {
        self.relayed.lock().unwrap().len()
    }

    pub fn forget_carried_before(&self, kept: Duration) {
        self.relayed
            .lock()
            .unwrap()
            .retain(|_, carried| Arc::strong_count(carried) > 1 || carried.last.lock().unwrap().elapsed() < kept);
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
            return no_key("Send the node's key, as X-Api-Key or as Authorization: Bearer.");
        };
        let protocol = request.headers().get(header::UPGRADE).and_then(|u| {
            TUNNEL_PROTOCOLS
                .into_iter()
                .find(|p| u.as_bytes().eq_ignore_ascii_case(p.as_bytes()))
        });
        let Some(protocol) = protocol else {
            return said(
                StatusCode::UPGRADE_REQUIRED,
                "This address carries a node's tunnel and nothing else.",
            );
        };
        let key_hash = hash_of(&key);
        let node = match self.routes.node_of(self.platform.as_ref(), &key_hash).await {
            Ok(Some(node)) => node,
            Ok(None) => return said(StatusCode::UNAUTHORIZED, "This key is no node's."),
            Err(_) => {
                return said(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "The platform did not answer. Connect again.",
                )
            }
        };
        let Ok(seat) = self.connections.clone().try_acquire_owned() else {
            return full();
        };
        let upgrade = hyper::upgrade::on(&mut request);
        let gateway = self.clone();
        tokio::spawn(async move {
            let _seat = seat;
            if let Ok(upgraded) = upgrade.await {
                let ended = gateway.clone().until_no_longer_the_nodes(key_hash, node.clone());
                gateway.tunnels.hold(&node, TokioIo::new(upgraded), ended).await;
            }
        });
        let mut answer = Response::new(empty());
        *answer.status_mut() = StatusCode::SWITCHING_PROTOCOLS;
        answer
            .headers_mut()
            .insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
        answer
            .headers_mut()
            .insert(header::UPGRADE, HeaderValue::from_static(protocol));
        answer
    }

    async fn until_no_longer_the_nodes(self: Arc<Self>, key_hash: String, node: String) {
        loop {
            tokio::time::sleep(self.settings.key_bound).await;
            match self
                .routes
                .node_of_what_is_open(self.platform.as_ref(), &key_hash)
                .await
            {
                Ok(Some(answered)) if answered == node => {}
                Ok(_) => return,
                Err(_) => {}
            }
        }
    }

    async fn carry(self: Arc<Self>, order: &str, mut request: Request<Incoming>) -> Answer {
        let Some(key) = key_of(request.headers()) else {
            return no_key(
                "Send the account's key, or a token from issue-order-token, as X-Api-Key or as Authorization: Bearer.",
            );
        };
        let caller = Caller::of(&key);
        let route = match self.routes.route(self.platform.as_ref(), order, &caller).await {
            Ok(Some(route)) => route,
            Ok(None) => {
                return said(
                    StatusCode::NOT_FOUND,
                    match caller {
                        Caller::Key(_) => "No running job that this key may reach listens at this address. Read the order's endpoint with get-orders.",
                        Caller::Token(_) => "No running job that this token may reach listens at this address: the order has not started listening yet, or the token has expired, is another order's, or its order has ended. Wait for the order's endpoint in get-orders, then ask issue-order-token for a new one.",
                    },
                )
            }
            Err(_) => return said(StatusCode::SERVICE_UNAVAILABLE, "The platform did not answer. Try again."),
        };
        let carried = self.carried_of(&route);
        let limit = self.limit_of(&route);
        if carried.bytes.load(Ordering::Relaxed) >= limit {
            return said(
                StatusCode::TOO_MANY_REQUESTS,
                "This order has carried all the traffic an order may. Order again to carry more.",
            );
        }
        let Ok(stream_permit) = carried.streams.clone().try_acquire_owned() else {
            return said(
                StatusCode::TOO_MANY_REQUESTS,
                "This order is carrying as many requests at once as an order may. Try again when one ends.",
            );
        };
        let seat = if wants_upgrade(request.headers()) {
            let Ok(seat) = self.connections.clone().try_acquire_owned() else {
                return full();
            };
            Some(seat)
        } else {
            None
        };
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

        let limit = Arc::new(AtomicU64::new(limit));
        let lease = Arc::new(Lease {
            carried: carried.clone(),
            limit: limit.clone(),
            moved: Arc::new(AtomicU64::new(0)),
            cut: CancellationToken::new(),
            _stream: stream_permit,
        });
        tokio::spawn(self.clone().cut_when_no_longer_allowed(
            route.clone(),
            caller,
            carried,
            limit,
            lease.moved.clone(),
            lease.cut.clone(),
        ));

        let from_caller: Option<OnUpgrade> = wants_upgrade(request.headers()).then(|| hyper::upgrade::on(&mut request));
        let (mut parts, body) = request.into_parts();
        cleaned_for_job(&mut parts.headers, from_caller.is_some());
        let request_ended = CancellationToken::new();
        let body = Counted::new(body, lease.clone())
            .telling(request_ended.clone())
            .boxed_unsync();
        let sent = sender.send_request(Request::from_parts(parts, body));
        let answer_bound = self.settings.answer_bound;
        let too_long = async move {
            request_ended.cancelled().await;
            tokio::time::sleep(answer_bound).await;
        };
        let mut answer = tokio::select! {
            answered = sent => match answered {
                Ok(answer) => answer,
                Err(_) => return unreachable_job(),
            },
            () = too_long => {
                return said(
                    StatusCode::GATEWAY_TIMEOUT,
                    "The job did not begin to answer in time. Read its logs.",
                )
            }
            () = lease.cut.cancelled() => {
                return said(
                    StatusCode::BAD_GATEWAY,
                    "This request was cut: its key may no longer reach this order, the order has carried all it may, or nothing moved for too long.",
                )
            }
        };

        if answer.status() == StatusCode::SWITCHING_PROTOCOLS {
            let Some(from_caller) = from_caller else {
                return unreachable_job();
            };
            let from_job = hyper::upgrade::on(&mut answer);
            tokio::spawn(async move {
                let _seat = seat;
                if let (Ok(caller), Ok(job)) = (from_caller.await, from_job.await) {
                    let cut = lease.cut.clone();
                    let mut caller = CountedIo {
                        inner: TokioIo::new(caller),
                        lease,
                    };
                    let mut job = TokioIo::new(job);
                    tokio::select! {
                        _ = tokio::io::copy_bidirectional(&mut caller, &mut job) => {}
                        () = cut.cancelled() => {}
                    }
                }
            });
            let (mut parts, _) = answer.into_parts();
            cleaned_for_caller(&mut parts.headers, true);
            return Response::from_parts(parts, empty());
        }

        let (mut parts, body) = answer.into_parts();
        cleaned_for_caller(&mut parts.headers, false);
        let body = Counted::new(body, lease).boxed_unsync();
        Response::from_parts(parts, body)
    }

    async fn cut_when_no_longer_allowed(
        self: Arc<Self>,
        opened: Route,
        caller: Caller,
        carried: Arc<Carried>,
        limit: Arc<AtomicU64>,
        moved: Arc<AtomicU64>,
        cut: CancellationToken,
    ) {
        let every = self.settings.key_bound.min(self.settings.idle_bound);
        let expiry_of = |left: Option<u64>| left.and_then(|s| Instant::now().checked_add(Duration::from_secs(s)));
        let mut expires = expiry_of(opened.token_seconds_left);
        let mut seen = 0;
        let mut still_since = Instant::now();
        loop {
            let wait = expires.map_or(every, |at| {
                every.min(at.saturating_duration_since(Instant::now()).max(Duration::from_secs(1)))
            });
            tokio::select! {
                () = cut.cancelled() => return,
                () = tokio::time::sleep(wait) => {}
            }
            let now = moved.load(Ordering::Relaxed);
            if now != seen {
                seen = now;
                still_since = Instant::now();
            }
            let asked = self
                .routes
                .route_of_what_is_open(self.platform.as_ref(), &opened.order, &caller)
                .await;
            match &asked {
                Ok(Some(route)) => {
                    limit.store(self.limit_of(route), Ordering::Relaxed);
                    expires = expiry_of(route.token_seconds_left);
                }
                Err(_) => expires = expires.filter(|at| *at > Instant::now()),
                Ok(None) => {}
            }
            let refused = matches!(asked, Ok(None));
            let past = carried.bytes.load(Ordering::Relaxed) > limit.load(Ordering::Relaxed);
            if refused || past || still_since.elapsed() >= self.settings.idle_bound {
                cut.cancel();
                return;
            }
        }
    }

    fn limit_of(&self, route: &Route) -> u64 {
        route
            .relay_gib
            .and_then(|gib| gib.checked_mul(1 << 30))
            .unwrap_or(self.settings.relay_bytes_per_order)
    }

    fn carried_of(&self, route: &Route) -> Arc<Carried> {
        let streams = self.settings.streams_per_order;
        self.relayed
            .lock()
            .unwrap()
            .entry(route.order.clone())
            .or_insert_with(|| {
                Arc::new(Carried {
                    bytes: AtomicU64::new(0),
                    told: AtomicU64::new(0),
                    streams: Arc::new(Semaphore::new(streams)),
                    last: Mutex::new(Instant::now()),
                })
            })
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
    let forwarding: Vec<HeaderName> = headers
        .keys()
        .filter(|name| name.as_str().starts_with(FORWARDING_PREFIX))
        .cloned()
        .collect();
    for name in forwarding {
        headers.remove(name);
    }
    if upgrading {
        headers.insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
    } else {
        headers.remove(header::CONNECTION);
        headers.remove(header::UPGRADE);
    }
}

fn cleaned_for_caller(headers: &mut HeaderMap, upgrading: bool) {
    for name in named_by_connection(headers) {
        if !(upgrading && name == header::UPGRADE) {
            headers.remove(name);
        }
    }
    headers.remove(header::CONNECTION);
    if upgrading {
        headers.insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
    }
    headers.remove("keep-alive");
    headers.remove("clear-site-data");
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

fn empty() -> UnsyncBoxBody<Bytes, Error> {
    Full::new(Bytes::new()).map_err(|never| match never {}).boxed_unsync()
}

fn said(status: StatusCode, words: &'static str) -> Answer {
    let mut answer = Response::new(
        Full::new(Bytes::from_static(words.as_bytes()))
            .map_err(|never| match never {})
            .boxed_unsync(),
    );
    *answer.status_mut() = status;
    answer.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    answer
        .headers_mut()
        .insert(header::CONNECTION, HeaderValue::from_static("close"));
    answer
}

fn full() -> Answer {
    said(
        StatusCode::SERVICE_UNAVAILABLE,
        "The gateway is holding as many connections as it may. Try again.",
    )
}

fn no_key(how: &'static str) -> Answer {
    let mut answer = said(StatusCode::UNAUTHORIZED, how);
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
    lease: Arc<Lease>,
    cut: Pin<Box<WaitForCancellationFutureOwned>>,
    ended: Option<CancellationToken>,
}

impl<B> Counted<B> {
    fn new(inner: B, lease: Arc<Lease>) -> Self {
        let cut = Box::pin(lease.cut.clone().cancelled_owned());
        Self {
            inner,
            lease,
            cut,
            ended: None,
        }
    }

    fn tell_ended(&self) {
        if let Some(ended) = &self.ended {
            ended.cancel();
        }
    }
}

impl<B: Body> Counted<B> {
    fn telling(mut self, ended: CancellationToken) -> Self {
        self.ended = Some(ended);
        if self.inner.is_end_stream() {
            self.tell_ended();
        }
        self
    }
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
        if let Poll::Ready(None) = polled {
            self.tell_ended();
            return Poll::Ready(None);
        }
        if self.cut.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Some(Err("this order may carry no more".into())));
        }
        match polled {
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    self.lease.add(data.len() as u64);
                }
                if self.inner.is_end_stream() {
                    self.tell_ended();
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e.into()))),
            Poll::Ready(None) | Poll::Pending => Poll::Pending,
        }
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

struct CountedIo<T> {
    inner: T,
    lease: Arc<Lease>,
}

impl<T: AsyncRead + Unpin> AsyncRead for CountedIo<T> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let polled = Pin::new(&mut self.inner).poll_read(cx, buf);
        self.lease.add((buf.filled().len() - before) as u64);
        polled
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for CountedIo<T> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        let polled = Pin::new(&mut self.inner).poll_write(cx, buf);
        if let Poll::Ready(Ok(written)) = polled {
            self.lease.add(written as u64);
        }
        polled
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn already_cut_lease() -> Arc<Lease> {
        let streams = Arc::new(Semaphore::new(1));
        let lease = Lease {
            carried: Arc::new(Carried {
                bytes: AtomicU64::new(0),
                told: AtomicU64::new(0),
                streams: streams.clone(),
                last: Mutex::new(Instant::now()),
            }),
            limit: Arc::new(AtomicU64::new(1)),
            moved: Arc::new(AtomicU64::new(0)),
            cut: CancellationToken::new(),
            _stream: streams.acquire_owned().await.unwrap(),
        };
        lease.cut.cancel();
        Arc::new(lease)
    }

    #[tokio::test]
    async fn a_cut_after_a_body_has_ended_leaves_it_ended() {
        let mut body = Counted::new(Full::new(Bytes::new()), already_cut_lease().await);
        assert!(body.frame().await.is_none());
    }

    #[tokio::test]
    async fn a_cut_with_more_to_read_ends_the_body_in_error() {
        let mut body = Counted::new(Full::new(Bytes::from_static(b"more")), already_cut_lease().await);
        assert!(body.frame().await.unwrap().is_err());
    }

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
