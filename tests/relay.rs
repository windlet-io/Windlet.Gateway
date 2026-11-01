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
use windlet_gateway::platform::{hash_of, Platform, Route, Unanswered};
use windlet_gateway::relay::Gateway;
use windlet_gateway::settings::Settings;

const ORDER: &str = "order-1";
const NODE: &str = "node-1";
const RENTER_KEY: &str = "renter-key";
const OTHER_KEY: &str = "other-key";
const NODE_KEY: &str = "node-key";

#[derive(Default)]
struct FakePlatform {
    down: Mutex<bool>,
    revoked: Mutex<HashSet<String>>,
    asked: Mutex<Vec<String>>,
}

#[async_trait]
impl Platform for FakePlatform {
    async fn route(&self, order: &str, key_hash: &str) -> Result<Option<Route>, Unanswered> {
        self.asked.lock().unwrap().push(key_hash.to_string());
        if *self.down.lock().unwrap() {
            return Err(Unanswered);
        }
        let may = key_hash == hash_of(RENTER_KEY) && order == ORDER && !self.revoked.lock().unwrap().contains(key_hash);
        Ok(may.then(|| Route {
            order: order.to_string(),
            node: NODE.to_string(),
        }))
    }

    async fn node_of(&self, key_hash: &str) -> Result<Option<String>, Unanswered> {
        Ok((key_hash == hash_of(NODE_KEY)).then(|| NODE.to_string()))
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
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let platform = Arc::new(FakePlatform::default());
        let settings = Settings {
            listen: address,
            domain: "run.test".to_string(),
            platform_url: "http://unused".to_string(),
            key_bound,
            relay_bytes_per_order,
        };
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
        let mut socket = TcpStream::connect(self.address).await.unwrap();
        socket
            .write_all(
                format!(
                    "GET / HTTP/1.1\r\nHost: tunnel.run.test\r\nX-Api-Key: {NODE_KEY}\r\nConnection: upgrade\r\nUpgrade: windlet-tunnel\r\n\r\n"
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
        assert!(String::from_utf8_lossy(&seen).starts_with("HTTP/1.1 101"), "{seen:?}");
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

async fn cookies() -> Response {
    let mut response = "ok".into_response();
    let headers = response.headers_mut();
    headers.append(header::SET_COOKIE, "own=1; Path=/".parse().unwrap());
    headers.append(header::SET_COOKIE, "tossed=1; Domain=.synion.io".parse().unwrap());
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
        .route("/big", get(|| async { "x".repeat(4096) }));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    address
}

const LONG: Duration = Duration::from_secs(600);
const PLENTY: u64 = 1 << 30;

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
    assert!(answer.text().await.unwrap().contains("X-Api-Key"));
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
async fn a_node_that_reconnects_replaces_its_tunnel() {
    let rig = Rig::new(LONG, PLENTY).await;
    let address = job().await;
    let first = rig.node_holding_a_tunnel(address).await;
    rig.node_holding_a_tunnel(address).await;
    first.abort();
    let _ = first.await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let answer = rig
        .to_order("/headers")
        .header("X-Api-Key", RENTER_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(answer.status(), 200);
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
