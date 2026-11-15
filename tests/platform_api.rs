use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::get;
use axum::Router;
use tokio::net::TcpListener;
use windlet_gateway::platform::{Caller, Platform, PlatformApi, Route, Unanswered};

const CREDENTIAL: &str = "platform-credential";

type Seen = Vec<(Option<String>, HashMap<String, String>, Option<String>)>;

#[derive(Clone, Default)]
struct Wire {
    seen: Arc<Mutex<Seen>>,
}

async fn route(State(wire): State<Wire>, headers: HeaderMap, Query(args): Query<HashMap<String, String>>) -> Response {
    let credential = headers.get("x-api-key").map(|k| k.to_str().unwrap().to_string());
    let order = args.get("order").cloned().unwrap_or_default();
    let order_token = headers.get("x-order-token").map(|t| t.to_str().unwrap().to_string());
    let by_token = order_token.is_some();
    wire.seen.lock().unwrap().push((credential, args, order_token));
    match order.as_str() {
        "known" if by_token => {
            r#"{"order":"known","node":"node-1","relay_gib":7,"token_seconds_left":42}"#.into_response()
        }
        "known" => r#"{"order":"known","node":"node-1","relay_gib":7}"#.into_response(),
        "unbounded" => r#"{"order":"unbounded","node":"node-1"}"#.into_response(),
        "unknown" => StatusCode::NOT_FOUND.into_response(),
        "damaged" => "not json".into_response(),
        "moved" => Redirect::temporary("/elsewhere").into_response(),
        "forbidden" => StatusCode::FORBIDDEN.into_response(),
        _ => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

async fn node(Query(args): Query<HashMap<String, String>>) -> Response {
    match args.get("key_hash").map(String::as_str) {
        Some("known") => r#"{"node":"node-1"}"#.into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn api() -> (PlatformApi, Wire) {
    let wire = Wire::default();
    let app = Router::new()
        .route("/api/best/tenants/platform-001/queries/get-gateway-route", get(route))
        .route("/api/best/tenants/platform-001/queries/get-gateway-node", get(node))
        .with_state(wire.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let api = PlatformApi::new(&format!("http://{address}"), CREDENTIAL.to_string()).unwrap();
    (api, wire)
}

#[tokio::test]
async fn a_route_is_read_with_the_platforms_credential_and_the_keys_hash() {
    let (api, wire) = api().await;
    let route = api.route("known", &Caller::Key("the-hash".to_string())).await.unwrap();
    assert_eq!(
        route,
        Some(Route {
            order: "known".to_string(),
            node: "node-1".to_string(),
            relay_gib: Some(7),
            token_seconds_left: None
        })
    );
    let seen = wire.seen.lock().unwrap();
    assert_eq!(seen[0].0.as_deref(), Some(CREDENTIAL));
    assert_eq!(seen[0].1.get("key_hash").map(String::as_str), Some("the-hash"));
}

#[tokio::test]
async fn a_route_that_names_no_limit_leaves_the_gateways_own() {
    let (api, _) = api().await;
    let route = api
        .route("unbounded", &Caller::Key("the-hash".to_string()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(route.relay_gib, None);
}

#[tokio::test]
async fn a_404_is_a_no_and_anything_else_unexpected_is_no_answer_at_all() {
    let (api, _) = api().await;
    assert_eq!(api.route("unknown", &Caller::Key("h".to_string())).await, Ok(None));
    for order in ["damaged", "moved", "forbidden", "broken"] {
        assert_eq!(
            api.route(order, &Caller::Key("h".to_string())).await,
            Err(Unanswered),
            "{order}"
        );
    }
}

#[tokio::test]
async fn a_platform_that_cannot_be_reached_is_no_answer_at_all() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let api = PlatformApi::new(&format!("http://{address}"), CREDENTIAL.to_string()).unwrap();
    assert_eq!(api.route("known", &Caller::Key("h".to_string())).await, Err(Unanswered));
}

#[tokio::test]
async fn a_nodes_key_reads_its_node() {
    let (api, _) = api().await;
    assert_eq!(api.node_of("known").await, Ok(Some("node-1".to_string())));
    assert_eq!(api.node_of("unknown").await, Ok(None));
}

#[tokio::test]
async fn an_order_token_is_sent_whole_in_its_header_and_never_in_the_address_nor_as_a_hash() {
    let (api, wire) = api().await;
    let token = "wot_eyJ0IjoiYSJ9.c2lnbmF0dXJl";
    let route = api
        .route("known", &Caller::Token(token.to_string()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(route.node, "node-1");
    assert_eq!(route.token_seconds_left, Some(42));
    let seen = wire.seen.lock().unwrap();
    assert_eq!(seen[0].0.as_deref(), Some(CREDENTIAL));
    assert_eq!(seen[0].2.as_deref(), Some(token));
    assert_eq!(seen[0].1.keys().collect::<Vec<_>>(), vec!["order"]);
    assert!(seen[0].1.values().all(|sent| !sent.contains("wot_")));
}

#[tokio::test]
async fn a_key_is_sent_as_its_hash_and_never_as_a_token() {
    let (api, wire) = api().await;
    api.route("known", &Caller::Key("the-hash".to_string())).await.unwrap();
    let seen = wire.seen.lock().unwrap();
    assert!(!seen[0].1.contains_key("token"));
    assert_eq!(seen[0].2, None);
}
