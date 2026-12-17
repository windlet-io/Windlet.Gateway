use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::extract::Request;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get};
use axum::Router;
use futures::StreamExt;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio_yamux::{Config, Session};
use windlet_gateway::platform::{hash_of, Caller, Platform, Route, Unanswered};
use windlet_gateway::relay::Gateway;
use windlet_gateway::settings::Settings;

const ORDER: &str = "order-1";
const NODE: &str = "node-1";
const RENTER_KEY: &str = "renter-key";
const OTHER_KEY: &str = "other-key";
const NODE_KEY: &str = "node-key";
const ORDER_TOKEN: &str = "wot_eyJ0IjoiYSJ9.c2lnbmF0dXJl";

#[derive(Default)]
struct FakePlatform {
    down: Mutex<bool>,
    slow: Mutex<Option<Duration>>,
    strangers_wait: Mutex<Option<Duration>>,
    revoked: Mutex<HashSet<String>>,
    asked: Mutex<Vec<String>>,
    relay_gib: Mutex<Option<u64>>,
    token_seconds_left: Mutex<Option<u64>>,
}

#[async_trait]
impl Platform for FakePlatform {
    async fn route(&self, order: &str, caller: &Caller) -> Result<Option<Route>, Unanswered> {
        let (heard, may_reach) = match caller {
            Caller::Key(key_hash) => (key_hash.clone(), *key_hash == hash_of(RENTER_KEY)),
            Caller::Token(token) => (token.clone(), token == ORDER_TOKEN),
        };
        let key_hash = caller.remembered_as();
        self.asked.lock().unwrap().push(heard);
        let strangers_wait = *self.strangers_wait.lock().unwrap();
        if let Some(wait) = strangers_wait.filter(|_| key_hash != hash_of(RENTER_KEY)) {
            tokio::time::sleep(wait).await;
        }
        let slow = *self.slow.lock().unwrap();
        if let Some(slow) = slow {
            tokio::time::sleep(slow).await;
        }
        if *self.down.lock().unwrap() {
            return Err(Unanswered);
        }
        let may = may_reach && order == ORDER && !self.revoked.lock().unwrap().contains(&key_hash);
        let relay_gib = *self.relay_gib.lock().unwrap();
        let token_seconds_left = match caller {
            Caller::Token(_) => *self.token_seconds_left.lock().unwrap(),
            Caller::Key(_) => None,
        };
        Ok(may.then(|| Route {
            order: order.to_string(),
            node: NODE.to_string(),
            relay_gib,
            token_seconds_left,
        }))
    }

    async fn node_of(&self, key_hash: &str) -> Result<Option<String>, Unanswered> {
        let slow = *self.slow.lock().unwrap();
        if let Some(slow) = slow {
            tokio::time::sleep(slow).await;
        }
        let may = key_hash == hash_of(NODE_KEY) && !self.revoked.lock().unwrap().contains(key_hash);
        Ok(may.then(|| NODE.to_string()))
    }
}

struct Rig {
    gateway: Arc<Gateway>,
    address: SocketAddr,
    platform: Arc<FakePlatform>,
    client: reqwest::Client,
}

impl Rig {
    async fn new(key_bound: Duration, relay_bytes_per_order: u64) -> Self {
        Self::with(key_bound, relay_bytes_per_order, |_| {}).await
    }

    async fn with(key_bound: Duration, relay_bytes_per_order: u64, change: impl FnOnce(&mut Settings)) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let platform = Arc::new(FakePlatform::default());
        let mut settings = Settings {
            listen: address,
            domain: "run.test".to_string(),
            platform_url: "http://unused".to_string(),
            key_bound,
            relay_bytes_per_order,
            header_bound: Duration::from_secs(30),
            answer_bound: Duration::from_secs(30),
            idle_bound: Duration::from_secs(3600),
            connections: 1000,
            streams_per_order: 64,
            platform_asks: 64,
        };
        change(&mut settings);
        let gateway = Arc::new(Gateway::new(settings, platform.clone()));
        tokio::spawn(gateway.clone().serve(listener));
        Self {
            gateway,
            address,
            platform,
            client: reqwest::Client::builder().no_proxy().build().unwrap(),
        }
    }

    fn to_order(&self, path: &str) -> reqwest::RequestBuilder {
        self.client
            .get(format!("http://{}{path}", self.address))
            .header(header::HOST, format!("{ORDER}.run.test"))
    }

    async fn node_holding_a_tunnel(&self, job: SocketAddr) -> tokio::task::JoinHandle<()> {
        self.node_holding_a_tunnel_named(job, "windlet-tunnel").await
    }

    async fn node_holding_a_tunnel_named(&self, job: SocketAddr, protocol: &str) -> tokio::task::JoinHandle<()> {
        let mut socket = TcpStream::connect(self.address).await.unwrap();
        socket
            .write_all(
                format!(
                    "GET / HTTP/1.1\r\nHost: tunnel.run.test\r\nX-Api-Key: {NODE_KEY}\r\nConnection: upgrade\r\nUpgrade: {protocol}\r\n\r\n"
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let mut seen = Vec::new();
        while !seen.ends_with(b"\r\n\r\n") {
            let mut byte = [0u8; 1];
            socket.read_exact(&mut byte).await.unwrap();
            seen.push(byte[0]);
        }
        let head = String::from_utf8_lossy(&seen).to_lowercase();
        assert!(head.starts_with("http/1.1 101"), "{head:?}");
        assert!(
            head.contains(&format!("upgrade: {protocol}\r\n")),
            "answered with the protocol the node asked for: {head:?}"
        );
        tokio::spawn(async move {
            let mut session = Session::new_server(socket, Config::default());
            while let Some(Ok(stream)) = session.next().await {
                tokio::spawn(async move {
                    let mut stream = BufReader::new(stream);
                    let mut order = String::new();
                    stream.read_line(&mut order).await.unwrap();
                    assert_eq!(order.trim(), ORDER);
                    let mut to_job = TcpStream::connect(job).await.unwrap();
                    let _ = tokio::io::copy_bidirectional(&mut stream, &mut to_job).await;
                });
            }
        })
    }
}

async fn echo_headers(headers: HeaderMap) -> String {
    let seen: HashMap<String, String> = headers
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_str().unwrap_or_default().to_string()))
        .collect();
    serde_json::to_string(&seen).unwrap()
}

async fn endless() -> Response {
    let chunks = futures::stream::repeat_with(|| Ok::<_, std::io::Error>(bytes::Bytes::from(vec![b'x'; 1024]))).then(
        |chunk| async move {
            tokio::time::sleep(Duration::from_millis(5)).await;
            chunk
        },
    );
    axum::body::Body::from_stream(chunks).into_response()
}

async fn exactly_two_chunks() -> Response {
    let chunks = futures::stream::iter([
        Ok::<_, std::io::Error>(bytes::Bytes::from(vec![b'x'; 1024])),
        Ok(bytes::Bytes::from(vec![b'x'; 1024])),
    ]);
    axum::body::Body::from_stream(chunks).into_response()
}

async fn never_answers() -> &'static str {
    tokio::time::sleep(Duration::from_secs(600)).await;
    "late"
}

async fn upgrade_without_being_asked() -> Response {
    Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header(header::CONNECTION, "upgrade")
        .header(header::UPGRADE, "echo")
        .body(axum::body::Body::empty())
        .unwrap()
}

async fn upgrade_endless(mut request: Request) -> Response {
    let on = hyper::upgrade::on(&mut request);
    tokio::spawn(async move {
        let mut upgraded = hyper_util::rt::TokioIo::new(on.await.unwrap());
        while upgraded.write_all(&[b'x'; 1024]).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header(header::CONNECTION, "upgrade")
        .header(header::UPGRADE, "echo")
        .header(header::SET_COOKIE, "tossed=1; Domain=.synion.io")
        .header("Clear-Site-Data", "\"cookies\"")
        .body(axum::body::Body::empty())
        .unwrap()
}

async fn cookies() -> Response {
    let mut response = "ok".into_response();
    let headers = response.headers_mut();
    headers.append(header::SET_COOKIE, "own=1; Path=/".parse().unwrap());
    headers.append(header::SET_COOKIE, "tossed=1; Domain=.synion.io".parse().unwrap());
    headers.append("Clear-Site-Data", "\"cookies\"".parse().unwrap());
    response
}

async fn dribble() -> Response {
    let chunks = futures::stream::unfold(0, |n| async move {
        match n {
            0 => Some((Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"first")), 1)),
            1 => {
                tokio::time::sleep(Duration::from_secs(5)).await;
                Some((Ok(bytes::Bytes::from_static(b"second")), 2))
            }
            _ => None,
        }
    });
    axum::body::Body::from_stream(chunks).into_response()
}

async fn upgrade_echo(mut request: Request) -> Response {
    let on = hyper::upgrade::on(&mut request);
    tokio::spawn(async move {
        let mut upgraded = hyper_util::rt::TokioIo::new(on.await.unwrap());
        let mut buffer = [0u8; 5];
        upgraded.read_exact(&mut buffer).await.unwrap();
        upgraded.write_all(&buffer).await.unwrap();
    });
    Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header(header::CONNECTION, "upgrade")
        .header(header::UPGRADE, "echo")
        .body(axum::body::Body::empty())
        .unwrap()
}

async fn job() -> SocketAddr {
    let app = Router::new()
        .route("/headers", any(echo_headers))
        .route("/cookies", get(cookies))
        .route("/dribble", get(dribble))
        .route("/upgrade", get(upgrade_echo))
        .route("/upgrade-endless", get(upgrade_endless))
        .route("/upgrade-unasked", get(upgrade_without_being_asked))
        .route("/endless", get(endless))
        .route("/never", get(never_answers))
        .route("/two-chunks", get(exactly_two_chunks))
        .route(
            "/length",
            any(|body: axum::body::Bytes| async move { body.len().to_string() }),
        )
        .route("/big", get(|| async { "x".repeat(4096) }));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    address
}

const LONG: Duration = Duration::from_secs(600);
const PLENTY: u64 = 1 << 30;

#[tokio::test]
async fn a_windlet_node_member_holds_a_tunnel_by_its_own_name_and_a_request_reaches_its_job() {
    let rig = Rig::new(LONG, PLENTY).await;
    rig.node_holding_a_tunnel_named(job().await, "windlet-node-member-tunnel")
        .await;
    let answer = rig
        .to_order("/headers")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(answer.status(), 200);
}

#[tokio::test]
async fn a_request_with_the_key_reaches_the_job_and_its_answer_comes_back() {
    let rig = Rig::new(LONG, PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    let answer = rig
        .to_order("/headers")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(answer.status(), 200);
}

#[tokio::test]
async fn a_bearer_key_is_taken_as_the_common_clients_send_it() {
    let rig = Rig::new(LONG, PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    let answer = rig.to_order("/headers").bearer_auth(RENTER_KEY).send().await.unwrap();
    assert_eq!(answer.status(), 200);
}

#[tokio::test]
async fn the_key_and_the_callers_address_never_reach_the_job() {
    let rig = Rig::new(LONG, PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    let seen: HashMap<String, String> = rig
        .to_order("/headers")
        .bearer_auth(RENTER_KEY)
        .header("X-Api-Key", RENTER_KEY)
        .header("X-Forwarded-For", "203.0.113.9")
        .header("X-Real-IP", "203.0.113.9")
        .header("Forwarded", "for=203.0.113.9")
        .header("X-Own", "kept")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    for gone in [
        "authorization",
        "x-api-key",
        "x-forwarded-for",
        "x-real-ip",
        "forwarded",
    ] {
        assert!(!seen.contains_key(gone), "{gone} reached the job: {seen:?}");
    }
    assert_eq!(seen.get("x-own").map(String::as_str), Some("kept"));
    assert!(!format!("{seen:?}").contains(RENTER_KEY));
}

#[tokio::test]
async fn no_key_is_told_how_to_send_one() {
    let rig = Rig::new(LONG, PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    let answer = rig.to_order("/headers").send().await.unwrap();
    assert_eq!(answer.status(), 401);
    let said = answer.text().await.unwrap();
    assert!(said.contains("X-Api-Key"));
    assert!(said.contains("issue-order-token"));
}

#[tokio::test]
async fn another_accounts_key_and_an_order_that_does_not_exist_read_the_same() {
    let rig = Rig::new(LONG, PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    let other = rig
        .to_order("/headers")
        .header("X-Api-Key", OTHER_KEY)
        .send()
        .await
        .unwrap();
    let none = rig
        .client
        .get(format!("http://{}/headers", rig.address))
        .header(header::HOST, "no-such-order.run.test")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(other.status(), 404);
    assert_eq!(none.status(), 404);
    assert_eq!(other.text().await.unwrap(), none.text().await.unwrap());
}

#[tokio::test]
async fn the_platform_only_ever_hears_a_keys_hash() {
    let rig = Rig::new(LONG, PLENTY).await;
    rig.to_order("/headers")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(*rig.platform.asked.lock().unwrap(), vec![hash_of(RENTER_KEY)]);
}

#[tokio::test]
async fn an_order_token_reaches_the_job_as_a_bearer_or_a_key_and_is_sent_whole() {
    let rig = Rig::new(LONG, PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    let bearer = rig.to_order("/headers").bearer_auth(ORDER_TOKEN).send().await.unwrap();
    assert_eq!(bearer.status(), 200);
    let keyed = rig
        .client
        .get(format!("http://{}/headers", rig.address))
        .header(header::HOST, format!("{ORDER}.run.test"))
        .header("X-Api-Key", ORDER_TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(keyed.status(), 200);
    assert_eq!(
        *rig.platform.asked.lock().unwrap(),
        vec![ORDER_TOKEN.to_string()],
        "the second is remembered by the token's hash"
    );
}

#[tokio::test]
async fn an_order_token_never_reaches_the_job() {
    let rig = Rig::new(LONG, PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    let seen: HashMap<String, String> = rig
        .to_order("/headers")
        .bearer_auth(ORDER_TOKEN)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!seen.contains_key("authorization"), "{seen:?}");
    assert!(!format!("{seen:?}").contains(ORDER_TOKEN));
}

#[tokio::test]
async fn a_refused_order_token_is_told_to_ask_for_a_new_one() {
    let rig = Rig::new(LONG, PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    rig.platform.revoked.lock().unwrap().insert(hash_of(ORDER_TOKEN));
    let answer = rig.to_order("/headers").bearer_auth(ORDER_TOKEN).send().await.unwrap();
    assert_eq!(answer.status(), 404);
    let said = answer.text().await.unwrap();
    assert!(said.contains("issue-order-token"));
    assert!(said.contains("not started listening"));
    assert!(!said.contains("this key"));
}

#[tokio::test]
async fn what_only_looks_like_an_order_token_is_hashed_as_a_key() {
    let rig = Rig::new(LONG, PLENTY).await;
    let near = "wot_no-dot";
    let answer = rig.to_order("/headers").bearer_auth(near).send().await.unwrap();
    assert_eq!(answer.status(), 404);
    assert_eq!(*rig.platform.asked.lock().unwrap(), vec![hash_of(near)]);
}

#[tokio::test]
async fn a_refused_order_token_stops_once_the_bound_has_passed_and_cuts_what_is_open() {
    let rig = Rig::new(Duration::from_millis(200), PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    let call = || rig.to_order("/headers").bearer_auth(ORDER_TOKEN).send();
    assert_eq!(call().await.unwrap().status(), 200);
    let mut open = rig.to_order("/endless").bearer_auth(ORDER_TOKEN).send().await.unwrap();
    rig.platform.revoked.lock().unwrap().insert(hash_of(ORDER_TOKEN));
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(call().await.unwrap().status(), 404);
    let ended = tokio::time::timeout(Duration::from_secs(5), async {
        while let Ok(Some(_)) = open.chunk().await {}
    })
    .await;
    assert!(ended.is_ok(), "what is open is cut");
}

#[tokio::test]
async fn an_order_token_is_remembered_no_longer_than_it_lasts_however_long_the_bound() {
    let rig = Rig::new(LONG, PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    *rig.platform.token_seconds_left.lock().unwrap() = Some(1);
    let call = || rig.to_order("/headers").bearer_auth(ORDER_TOKEN).send();
    assert_eq!(call().await.unwrap().status(), 200);
    rig.platform.revoked.lock().unwrap().insert(hash_of(ORDER_TOKEN));
    assert_eq!(call().await.unwrap().status(), 200, "remembered while it lasts");
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert_eq!(call().await.unwrap().status(), 404, "asked again once it has expired");
}

#[tokio::test]
async fn what_an_order_token_opened_is_cut_once_the_token_has_expired_however_long_the_bound() {
    let rig = Rig::new(LONG, PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    *rig.platform.token_seconds_left.lock().unwrap() = Some(1);
    let mut open = rig.to_order("/endless").bearer_auth(ORDER_TOKEN).send().await.unwrap();
    rig.platform.revoked.lock().unwrap().insert(hash_of(ORDER_TOKEN));
    let ended = tokio::time::timeout(Duration::from_secs(4), async {
        while let Ok(Some(_)) = open.chunk().await {}
    })
    .await;
    assert!(ended.is_ok(), "what is open is cut once the token has expired");
}

#[tokio::test]
async fn a_stream_opened_on_a_remembered_token_counts_its_seconds_from_when_the_platform_said_them() {
    let rig = Rig::new(LONG, PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    *rig.platform.token_seconds_left.lock().unwrap() = Some(2);
    let call = || rig.to_order("/headers").bearer_auth(ORDER_TOKEN).send();
    assert_eq!(call().await.unwrap().status(), 200);
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let mut open = rig.to_order("/endless").bearer_auth(ORDER_TOKEN).send().await.unwrap();
    rig.platform.revoked.lock().unwrap().insert(hash_of(ORDER_TOKEN));
    let ended = tokio::time::timeout(Duration::from_millis(1600), async {
        while let Ok(Some(_)) = open.chunk().await {}
    })
    .await;
    assert!(
        ended.is_ok(),
        "cut once the token said first has expired, not two seconds after the stream opened"
    );
}

#[tokio::test]
async fn a_platform_that_does_not_answer_past_a_tokens_expiry_is_asked_no_more_often_than_the_bound() {
    let rig = Rig::new(Duration::from_secs(3), PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    *rig.platform.token_seconds_left.lock().unwrap() = Some(1);
    let mut open = rig.to_order("/endless").bearer_auth(ORDER_TOKEN).send().await.unwrap();
    let before = rig.platform.asked.lock().unwrap().len();
    *rig.platform.down.lock().unwrap() = true;
    tokio::time::sleep(Duration::from_millis(2600)).await;
    let asked = rig.platform.asked.lock().unwrap().len() - before;
    assert_eq!(asked, 1, "asked at the expiry, then not again before the bound");
    assert!(
        open.chunk().await.unwrap().is_some(),
        "what is open carries on while the platform does not answer"
    );
}

#[tokio::test]
async fn a_platform_that_does_not_answer_before_a_tokens_expiry_leaves_the_expiry_to_be_asked_at() {
    let rig = Rig::new(Duration::from_secs(2), PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    *rig.platform.token_seconds_left.lock().unwrap() = Some(3);
    let mut open = rig.to_order("/endless").bearer_auth(ORDER_TOKEN).send().await.unwrap();
    *rig.platform.down.lock().unwrap() = true;
    tokio::time::sleep(Duration::from_millis(2500)).await;
    *rig.platform.down.lock().unwrap() = false;
    rig.platform.revoked.lock().unwrap().insert(hash_of(ORDER_TOKEN));
    let ended = tokio::time::timeout(Duration::from_millis(1100), async {
        while let Ok(Some(_)) = open.chunk().await {}
    })
    .await;
    assert!(
        ended.is_ok(),
        "asked at the token's expiry, not a whole bound after the unanswered ask"
    );
}

#[tokio::test]
async fn a_revoked_key_stops_once_the_bound_has_passed() {
    let rig = Rig::new(Duration::from_millis(200), PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    let call = || rig.to_order("/headers").header("X-Api-Key", RENTER_KEY).send();
    assert_eq!(call().await.unwrap().status(), 200);
    rig.platform.revoked.lock().unwrap().insert(hash_of(RENTER_KEY));
    assert_eq!(call().await.unwrap().status(), 200, "remembered within the bound");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(call().await.unwrap().status(), 404);
}

#[tokio::test]
async fn a_platform_that_does_not_answer_refuses_and_lets_nothing_through() {
    let rig = Rig::new(LONG, PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    *rig.platform.down.lock().unwrap() = true;
    let answer = rig
        .to_order("/headers")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(answer.status(), 503);
}

#[tokio::test]
async fn a_job_cannot_set_a_cookie_for_any_other_name() {
    let rig = Rig::new(LONG, PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    let answer = rig
        .to_order("/cookies")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    let cookies: Vec<_> = answer.headers().get_all(header::SET_COOKIE).iter().collect();
    assert_eq!(cookies.len(), 1, "{cookies:?}");
    assert_eq!(cookies[0], "own=1; Path=/");
}

#[tokio::test]
async fn an_answer_arrives_as_it_is_written_not_when_it_ends() {
    let rig = Rig::new(LONG, PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    let mut answer = rig
        .to_order("/dribble")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    let first = tokio::time::timeout(Duration::from_secs(3), answer.chunk()).await;
    assert_eq!(first.unwrap().unwrap().unwrap(), "first");
}

#[tokio::test]
async fn an_upgrade_is_carried_both_ways() {
    let rig = Rig::new(LONG, PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    let mut socket = TcpStream::connect(rig.address).await.unwrap();
    socket
        .write_all(
            format!(
                "GET /upgrade HTTP/1.1\r\nHost: {ORDER}.run.test\r\nX-Api-Key: {RENTER_KEY}\r\nConnection: upgrade\r\nUpgrade: echo\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut seen = Vec::new();
    while !seen.ends_with(b"\r\n\r\n") {
        let mut byte = [0u8; 1];
        socket.read_exact(&mut byte).await.unwrap();
        seen.push(byte[0]);
    }
    assert!(String::from_utf8_lossy(&seen).starts_with("HTTP/1.1 101"));
    socket.write_all(b"hello").await.unwrap();
    let mut back = [0u8; 5];
    tokio::time::timeout(Duration::from_secs(5), socket.read_exact(&mut back))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&back, b"hello");
}

#[tokio::test]
async fn an_order_past_its_traffic_is_refused_in_words() {
    let rig = Rig::new(LONG, 1024).await;
    rig.node_holding_a_tunnel(job().await).await;
    let call = || rig.to_order("/big").header("X-Api-Key", RENTER_KEY).send();
    let first = call().await.unwrap();
    assert_eq!(first.status(), 200);
    first.bytes().await.unwrap();
    assert!(rig.gateway.relayed_bytes(ORDER) >= 4096);
    let second = call().await.unwrap();
    assert_eq!(second.status(), 429);
    assert!(second.text().await.unwrap().contains("Order again"));
}

#[tokio::test]
async fn a_machine_with_no_tunnel_is_said_and_no_address_is() {
    let rig = Rig::new(LONG, PLENTY).await;
    let answer = rig
        .to_order("/headers")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(answer.status(), 502);
    assert!(answer.text().await.unwrap().contains("not connected"));
}

#[tokio::test]
async fn a_tunnel_by_a_name_no_node_speaks_is_refused() {
    let rig = Rig::new(LONG, PLENTY).await;
    let answer = rig
        .client
        .get(format!("http://{}/", rig.address))
        .header(header::HOST, "tunnel.run.test")
        .header("X-Api-Key", NODE_KEY)
        .header(header::CONNECTION, "upgrade")
        .header(header::UPGRADE, "some-other-tunnel")
        .send()
        .await
        .unwrap();
    assert_eq!(answer.status(), 426, "a name neither node speaks is no tunnel");
}

#[tokio::test]
async fn a_tunnel_needs_a_nodes_key() {
    let rig = Rig::new(LONG, PLENTY).await;
    let answer = rig
        .client
        .get(format!("http://{}/", rig.address))
        .header(header::HOST, "tunnel.run.test")
        .header("X-Api-Key", RENTER_KEY)
        .header(header::CONNECTION, "upgrade")
        .header(header::UPGRADE, "windlet-tunnel")
        .send()
        .await
        .unwrap();
    assert_eq!(answer.status(), 401);
}

#[tokio::test]
async fn a_tunnel_with_no_key_is_told_to_send_the_nodes() {
    let rig = Rig::new(LONG, PLENTY).await;
    let answer = rig
        .client
        .get(format!("http://{}/", rig.address))
        .header(header::HOST, "tunnel.run.test")
        .header(header::CONNECTION, "upgrade")
        .header(header::UPGRADE, "windlet-tunnel")
        .send()
        .await
        .unwrap();
    assert_eq!(answer.status(), 401);
    let said = answer.text().await.unwrap();
    assert!(said.contains("node's key"));
    assert!(!said.contains("issue-order-token"));
}

async fn read_head(socket: &mut TcpStream) -> String {
    let mut seen = Vec::new();
    while !seen.ends_with(b"\r\n\r\n") {
        let mut byte = [0u8; 1];
        socket.read_exact(&mut byte).await.unwrap();
        seen.push(byte[0]);
    }
    String::from_utf8_lossy(&seen).to_string()
}

async fn upgrade_to(rig: &Rig, path: &str) -> TcpStream {
    let mut socket = TcpStream::connect(rig.address).await.unwrap();
    socket
        .write_all(
            format!(
                "GET {path} HTTP/1.1\r\nHost: {ORDER}.run.test\r\nX-Api-Key: {RENTER_KEY}\r\nConnection: upgrade\r\nUpgrade: echo\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    socket
}

async fn read_until_cut(socket: &mut TcpStream, within: Duration) -> u64 {
    let mut read = 0u64;
    let mut buffer = [0u8; 4096];
    tokio::time::timeout(within, async {
        loop {
            match socket.read(&mut buffer).await {
                Ok(0) | Err(_) => return,
                Ok(n) => read += n as u64,
            }
        }
    })
    .await
    .expect("the connection should have been cut");
    read
}

async fn read_answer_until_cut(mut answer: reqwest::Response, within: Duration) -> u64 {
    let mut read = 0u64;
    tokio::time::timeout(within, async {
        while let Ok(Some(chunk)) = answer.chunk().await {
            read += chunk.len() as u64;
        }
    })
    .await
    .expect("the answer should have been cut");
    read
}

#[tokio::test]
async fn a_node_that_reconnects_replaces_its_tunnel_and_the_old_one_is_closed() {
    let rig = Rig::new(LONG, PLENTY).await;
    let address = job().await;
    let first = rig.node_holding_a_tunnel(address).await;
    rig.node_holding_a_tunnel(address).await;
    tokio::time::timeout(Duration::from_secs(5), first)
        .await
        .expect("the old tunnel should have been closed")
        .unwrap();
    let answer = rig
        .to_order("/headers")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(answer.status(), 200);
}

#[tokio::test]
async fn a_tunnel_ends_once_its_nodes_key_is_revoked() {
    let rig = Rig::new(Duration::from_millis(100), PLENTY).await;
    let tunnel = rig.node_holding_a_tunnel(job().await).await;
    rig.platform.revoked.lock().unwrap().insert(hash_of(NODE_KEY));
    tokio::time::timeout(Duration::from_secs(5), tunnel)
        .await
        .expect("the tunnel should have ended")
        .unwrap();
}

#[tokio::test]
async fn every_header_that_identifies_a_caller_stays_out_of_the_job() {
    let rig = Rig::new(LONG, PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    let names = [
        "x-forwarded-for",
        "x-forwarded-host",
        "x-forwarded-proto",
        "x-forwarded-port",
        "x-forwarded-server",
        "x-forwarded-anything",
        "forwarded",
        "via",
        "x-real-ip",
        "x-client-ip",
        "x-cluster-client-ip",
        "x-original-forwarded-for",
        "true-client-ip",
        "cf-connecting-ip",
    ];
    let mut request = rig.to_order("/headers").header("X-Api-Key", RENTER_KEY);
    for name in names {
        request = request.header(name, "203.0.113.9");
    }
    let seen: HashMap<String, String> = request.send().await.unwrap().json().await.unwrap();
    for name in names {
        assert!(!seen.contains_key(name), "{name} reached the job");
    }
    assert!(!format!("{seen:?}").contains("203.0.113.9"));
}

#[tokio::test]
async fn an_answer_cannot_clear_what_a_browser_holds_for_other_names() {
    let rig = Rig::new(LONG, PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    let answer = rig
        .to_order("/cookies")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    assert!(answer.headers().get("clear-site-data").is_none());
}

#[tokio::test]
async fn the_head_of_an_upgrade_is_cleaned_like_any_answer() {
    let rig = Rig::new(LONG, PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    let mut socket = upgrade_to(&rig, "/upgrade-endless").await;
    let head = read_head(&mut socket).await.to_ascii_lowercase();
    assert!(head.starts_with("http/1.1 101"), "{head}");
    assert!(head.contains("upgrade: echo"), "{head}");
    assert!(!head.contains("set-cookie"), "{head}");
    assert!(!head.contains("clear-site-data"), "{head}");
}

#[tokio::test]
async fn a_job_that_upgrades_unasked_is_refused() {
    let rig = Rig::new(LONG, PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    let answer = rig
        .to_order("/upgrade-unasked")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(answer.status(), 502);
}

#[tokio::test]
async fn an_endless_answer_is_cut_at_the_orders_traffic() {
    let rig = Rig::new(LONG, 64 * 1024).await;
    rig.node_holding_a_tunnel(job().await).await;
    let answer = rig
        .to_order("/endless")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    let read = read_answer_until_cut(answer, Duration::from_secs(20)).await;
    assert!((32 * 1024..=128 * 1024).contains(&read), "{read}");
}

#[tokio::test]
async fn the_platforms_limit_holds_the_order_and_its_traffic_is_told_once_each_time_it_moves() {
    let rig = Rig::new(LONG, 1).await;
    *rig.platform.relay_gib.lock().unwrap() = Some(1);
    rig.node_holding_a_tunnel(job().await).await;
    let answer = rig
        .to_order("/big")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(answer.status().as_u16(), 200, "a GiB, not the gateway's own one byte");
    assert_eq!(answer.bytes().await.unwrap().len(), 4096);
    let told = rig.gateway.carried_since_told();
    assert_eq!(told.len(), 1);
    assert_eq!(told[0].0, ORDER);
    assert!(told[0].1 > 0);
    assert!(rig.gateway.carried_since_told().is_empty(), "nothing moved since");
}

#[tokio::test]
async fn an_endless_upgrade_is_cut_at_the_orders_traffic_and_counted_as_it_goes() {
    let rig = Rig::new(LONG, 64 * 1024).await;
    rig.node_holding_a_tunnel(job().await).await;
    let mut socket = upgrade_to(&rig, "/upgrade-endless").await;
    read_head(&mut socket).await;
    let read = read_until_cut(&mut socket, Duration::from_secs(20)).await;
    assert!(read <= 128 * 1024, "{read}");
    assert!(rig.gateway.relayed_bytes(ORDER) >= 64 * 1024);
}

#[tokio::test]
async fn a_limit_the_platform_lowers_cuts_an_answer_already_streaming() {
    let rig = Rig::new(Duration::from_millis(100), PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    let answer = rig
        .to_order("/endless")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    *rig.platform.relay_gib.lock().unwrap() = Some(0);
    read_answer_until_cut(answer, Duration::from_secs(10)).await;
}

#[tokio::test]
async fn revoking_a_key_cuts_an_answer_already_streaming() {
    let rig = Rig::new(Duration::from_millis(100), PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    let answer = rig
        .to_order("/endless")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    rig.platform.revoked.lock().unwrap().insert(hash_of(RENTER_KEY));
    read_answer_until_cut(answer, Duration::from_secs(5)).await;
}

#[tokio::test]
async fn revoking_a_key_cuts_an_upgrade_already_open() {
    let rig = Rig::new(Duration::from_millis(100), PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    let mut socket = upgrade_to(&rig, "/upgrade-endless").await;
    read_head(&mut socket).await;
    rig.platform.revoked.lock().unwrap().insert(hash_of(RENTER_KEY));
    read_until_cut(&mut socket, Duration::from_secs(5)).await;
}

#[tokio::test]
async fn an_open_stream_survives_a_platform_that_stops_answering_and_nothing_new_gets_through() {
    let rig = Rig::new(Duration::from_millis(50), PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    let mut answer = rig
        .to_order("/endless")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    *rig.platform.down.lock().unwrap() = true;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(answer.chunk().await.unwrap().is_some());
    let new = rig
        .to_order("/headers")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(new.status(), 503);
}

#[tokio::test]
async fn a_job_that_never_answers_is_told_in_words() {
    let rig = Rig::with(LONG, PLENTY, |s| s.answer_bound = Duration::from_millis(200)).await;
    rig.node_holding_a_tunnel(job().await).await;
    let answer = rig
        .to_order("/never")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(answer.status(), 504);
    assert!(answer.text().await.unwrap().contains("logs"));
}

#[tokio::test]
async fn an_order_holds_only_so_many_requests_at_once() {
    let rig = Rig::with(LONG, PLENTY, |s| s.streams_per_order = 1).await;
    rig.node_holding_a_tunnel(job().await).await;
    let first = rig
        .to_order("/endless")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    let second = rig
        .to_order("/headers")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(second.status(), 429);
    drop(first);
    tokio::time::sleep(Duration::from_millis(200)).await;
    let third = rig
        .to_order("/headers")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(third.status(), 200, "the slot comes back when a request ends");
}

#[tokio::test]
async fn a_flood_of_keys_cannot_become_a_flood_of_questions() {
    let rig = Rig::with(LONG, PLENTY, |s| s.platform_asks = 1).await;
    *rig.platform.slow.lock().unwrap() = Some(Duration::from_millis(500));
    let held = tokio::spawn(rig.to_order("/headers").header("X-Api-Key", OTHER_KEY).send());
    tokio::time::sleep(Duration::from_millis(100)).await;
    let refused = rig
        .to_order("/headers")
        .header("X-Api-Key", OTHER_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(refused.status(), 503);
    assert_eq!(held.await.unwrap().unwrap().status(), 404);
    assert_eq!(rig.platform.asked.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn a_connection_that_sends_no_request_is_closed() {
    let rig = Rig::with(LONG, PLENTY, |s| s.header_bound = Duration::from_millis(200)).await;
    let mut socket = TcpStream::connect(rig.address).await.unwrap();
    read_until_cut(&mut socket, Duration::from_secs(5)).await;
}

#[tokio::test]
async fn a_refusal_does_not_keep_the_connection() {
    let rig = Rig::new(LONG, PLENTY).await;
    let answer = rig.to_order("/headers").send().await.unwrap();
    assert_eq!(answer.headers().get(header::CONNECTION).unwrap(), "close");
}

#[tokio::test]
async fn an_ended_orders_count_is_forgotten_only_when_nothing_is_carried() {
    let rig = Rig::new(LONG, PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    let open = rig
        .to_order("/endless")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    rig.gateway.forget_carried_before(Duration::ZERO);
    assert_eq!(rig.gateway.orders_remembered(), 1, "still carrying");
    drop(open);
    tokio::time::sleep(Duration::from_millis(300)).await;
    rig.gateway.forget_carried_before(Duration::from_secs(3600));
    assert_eq!(rig.gateway.orders_remembered(), 1, "kept for as long as asked");
    rig.gateway.forget_carried_before(Duration::ZERO);
    assert_eq!(rig.gateway.orders_remembered(), 0);
}

async fn a_stranger_holding_the_strangers_questions(rig: &Rig) {
    let waiting = rig.to_order("/headers").header("X-Api-Key", OTHER_KEY).send();
    tokio::spawn(waiting);
    tokio::time::sleep(Duration::from_millis(100)).await;
}

#[tokio::test]
async fn a_flood_of_strangers_does_not_stop_a_caller_already_known() {
    let rig = Rig::with(Duration::from_millis(50), PLENTY, |s| s.platform_asks = 1).await;
    rig.node_holding_a_tunnel(job().await).await;
    let first = rig
        .to_order("/headers")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(first.status(), 200);
    *rig.platform.slow.lock().unwrap() = Some(Duration::from_millis(400));
    a_stranger_holding_the_strangers_questions(&rig).await;
    let again = rig
        .to_order("/headers")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(again.status(), 200);
}

#[tokio::test]
async fn strangers_holding_every_question_cannot_keep_any_stream_of_a_revoked_key_open() {
    let rig = Rig::with(Duration::from_millis(100), PLENTY, |s| s.platform_asks = 1).await;
    rig.node_holding_a_tunnel(job().await).await;
    let mut streams = Vec::new();
    for _ in 0..3 {
        streams.push(
            rig.to_order("/endless")
                .header("X-Api-Key", RENTER_KEY)
                .send()
                .await
                .unwrap(),
        );
        tokio::time::sleep(Duration::from_millis(17)).await;
    }
    *rig.platform.strangers_wait.lock().unwrap() = Some(Duration::from_secs(60));
    let stranger = tokio::spawn(rig.to_order("/headers").header("X-Api-Key", OTHER_KEY).send());
    tokio::time::sleep(Duration::from_millis(100)).await;
    let another = rig
        .to_order("/headers")
        .header("X-Api-Key", OTHER_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(another.status(), 503, "the strangers' questions should be held");
    rig.platform.revoked.lock().unwrap().insert(hash_of(RENTER_KEY));
    for stream in streams {
        read_answer_until_cut(stream, Duration::from_secs(5)).await;
    }
    stranger.abort();
}

#[tokio::test]
async fn a_flood_of_strangers_does_not_stop_a_node_already_known_from_reconnecting() {
    let rig = Rig::with(Duration::from_millis(100), PLENTY, |s| s.platform_asks = 1).await;
    let address = job().await;
    rig.node_holding_a_tunnel(address).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    *rig.platform.slow.lock().unwrap() = Some(Duration::from_millis(400));
    a_stranger_holding_the_strangers_questions(&rig).await;
    rig.node_holding_a_tunnel(address).await;
}

#[tokio::test]
async fn many_requests_when_a_yes_runs_out_ask_the_platform_once() {
    let rig = Rig::with(Duration::from_millis(300), PLENTY, |s| s.platform_asks = 1).await;
    rig.node_holding_a_tunnel(job().await).await;
    let first = rig
        .to_order("/headers")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(first.status(), 200);
    tokio::time::sleep(Duration::from_millis(350)).await;
    *rig.platform.slow.lock().unwrap() = Some(Duration::from_millis(100));
    let before = rig.platform.asked.lock().unwrap().len();
    let answers =
        futures::future::join_all((0..8).map(|_| rig.to_order("/headers").header("X-Api-Key", RENTER_KEY).send()))
            .await;
    for answer in answers {
        assert_eq!(answer.unwrap().status(), 200);
    }
    assert_eq!(rig.platform.asked.lock().unwrap().len() - before, 1);
}

#[tokio::test]
async fn a_slow_upload_is_not_a_job_that_does_not_answer() {
    let rig = Rig::with(LONG, PLENTY, |s| s.answer_bound = Duration::from_millis(200)).await;
    rig.node_holding_a_tunnel(job().await).await;
    let mut socket = TcpStream::connect(rig.address).await.unwrap();
    socket
        .write_all(
            format!(
                "POST /length HTTP/1.1\r\nHost: {ORDER}.run.test\r\nX-Api-Key: {RENTER_KEY}\r\nContent-Length: 30\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    for _ in 0..3 {
        tokio::time::sleep(Duration::from_millis(150)).await;
        socket.write_all(&[b'x'; 10]).await.unwrap();
    }
    let head = read_head(&mut socket).await;
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");
}

#[tokio::test]
async fn revoking_a_key_ends_the_wait_for_a_job_that_has_not_answered() {
    let rig = Rig::new(Duration::from_millis(100), PLENTY).await;
    rig.node_holding_a_tunnel(job().await).await;
    let waiting = rig.to_order("/never").header("X-Api-Key", RENTER_KEY).send();
    let revoke = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        rig.platform.revoked.lock().unwrap().insert(hash_of(RENTER_KEY));
    };
    let (answer, ()) = tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(waiting, revoke) })
        .await
        .expect("the wait should have ended");
    assert_eq!(answer.unwrap().status(), 502);
}

#[tokio::test]
async fn an_answer_that_ends_exactly_at_the_orders_traffic_ends_cleanly() {
    let rig = Rig::new(LONG, 2048).await;
    rig.node_holding_a_tunnel(job().await).await;
    let whole = rig
        .to_order("/two-chunks")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(whole.len(), 2048);
    let next = rig
        .to_order("/headers")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(next.status(), 429);
}

#[tokio::test]
async fn an_upgrade_where_nothing_moves_is_cut() {
    let rig = Rig::with(LONG, PLENTY, |s| s.idle_bound = Duration::from_millis(200)).await;
    rig.node_holding_a_tunnel(job().await).await;
    let mut socket = upgrade_to(&rig, "/upgrade").await;
    read_head(&mut socket).await;
    read_until_cut(&mut socket, Duration::from_secs(5)).await;
}

#[tokio::test]
async fn an_answer_that_stops_moving_is_cut_and_one_that_moves_is_not() {
    let rig = Rig::with(LONG, PLENTY, |s| s.idle_bound = Duration::from_millis(200)).await;
    rig.node_holding_a_tunnel(job().await).await;
    let stopped = rig
        .to_order("/dribble")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    read_answer_until_cut(stopped, Duration::from_secs(3)).await;
    let mut moving = rig
        .to_order("/endless")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    let until = std::time::Instant::now() + Duration::from_millis(600);
    while std::time::Instant::now() < until {
        assert!(moving.chunk().await.unwrap().is_some());
    }
}

#[tokio::test]
async fn an_open_upgrade_counts_against_the_connections() {
    let rig = Rig::with(LONG, PLENTY, |s| s.connections = 3).await;
    rig.node_holding_a_tunnel(job().await).await;
    let mut upgraded = upgrade_to(&rig, "/upgrade-endless").await;
    read_head(&mut upgraded).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let _idle = TcpStream::connect(rig.address).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut waiting = TcpStream::connect(rig.address).await.unwrap();
    waiting
        .write_all(
            format!("GET /headers HTTP/1.1\r\nHost: {ORDER}.run.test\r\nX-Api-Key: {RENTER_KEY}\r\n\r\n").as_bytes(),
        )
        .await
        .unwrap();
    let mut byte = [0u8; 1];
    let answered = tokio::time::timeout(Duration::from_millis(300), waiting.read_exact(&mut byte)).await;
    assert!(answered.is_err(), "past the bound, the next waits to be accepted");
    drop(upgraded);
    let head = tokio::time::timeout(Duration::from_secs(5), read_head(&mut waiting))
        .await
        .expect("a place came free");
    assert!(head.contains("200"), "{head}");
}

#[tokio::test]
async fn an_upgrade_with_no_place_left_is_refused_in_words() {
    let rig = Rig::with(LONG, PLENTY, |s| s.connections = 2).await;
    rig.node_holding_a_tunnel(job().await).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut socket = upgrade_to(&rig, "/upgrade-endless").await;
    let head = read_head(&mut socket).await;
    assert!(head.starts_with("HTTP/1.1 503"), "{head}");
}

#[tokio::test]
async fn a_host_outside_the_domain_is_served_nothing() {
    let rig = Rig::new(LONG, PLENTY).await;
    let answer = rig
        .client
        .get(format!("http://{}/", rig.address))
        .header(header::HOST, "windlet.io")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(answer.status(), 404);
    assert!(rig.platform.asked.lock().unwrap().is_empty());
}
