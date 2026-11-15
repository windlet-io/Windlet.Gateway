use async_trait::async_trait;
use serde::Deserialize;
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct Route {
    pub order: String,
    pub node: String,
    #[serde(default)]
    pub relay_gib: Option<u64>,
    #[serde(default)]
    pub token_seconds_left: Option<u64>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Unanswered;

#[derive(Clone, PartialEq, Eq)]
pub enum Caller {
    Key(String),
    Token(String),
}

pub const ORDER_TOKEN_PREFIX: &str = "wot_";
pub const ORDER_TOKEN_HEADER: &str = "X-Order-Token";
const ORDER_TOKEN_LONGEST: usize = 1024;

impl Caller {
    pub fn of(sent: &str) -> Self {
        if is_order_token(sent) {
            Caller::Token(sent.to_string())
        } else {
            Caller::Key(hash_of(sent))
        }
    }

    pub fn remembered_as(&self) -> String {
        match self {
            Caller::Key(key_hash) => key_hash.clone(),
            Caller::Token(token) => hash_of(token),
        }
    }
}

pub fn is_order_token(sent: &str) -> bool {
    let Some(rest) = sent.strip_prefix(ORDER_TOKEN_PREFIX) else {
        return false;
    };
    let plain = |part: &str| {
        !part.is_empty()
            && part
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    };
    sent.len() <= ORDER_TOKEN_LONGEST
        && rest
            .split_once('.')
            .is_some_and(|(payload, signature)| plain(payload) && plain(signature))
}

#[async_trait]
pub trait Platform: Send + Sync + 'static {
    async fn route(&self, order: &str, caller: &Caller) -> Result<Option<Route>, Unanswered>;
    async fn node_of(&self, key_hash: &str) -> Result<Option<String>, Unanswered>;
}

pub fn hash_of(key: &str) -> String {
    Sha256::digest(key.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

pub struct PlatformApi {
    client: reqwest::Client,
    surface: String,
    credential: String,
}

#[derive(Deserialize)]
struct NodeAnswer {
    node: String,
}

impl PlatformApi {
    pub fn new(url: &str, credential: String) -> Result<Self, String> {
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(10))
            .build()
            .map_err(|_| "the platform's client could not be built".to_string())?;
        Ok(Self {
            client,
            surface: format!("{url}/api/best/tenants/platform-001/queries"),
            credential,
        })
    }

    async fn read<T: for<'a> Deserialize<'a>>(
        &self,
        query: &str,
        args: &[(&str, &str)],
        order_token: Option<&str>,
    ) -> Result<Option<T>, Unanswered> {
        let mut asked = self
            .client
            .get(format!("{}/{query}", self.surface))
            .header("X-Api-Key", &self.credential)
            .query(args);
        if let Some(token) = order_token {
            asked = asked.header(ORDER_TOKEN_HEADER, token);
        }
        let answer = asked.send().await.map_err(|_| Unanswered)?;
        match answer.status().as_u16() {
            200 => answer.json().await.map(Some).map_err(|_| Unanswered),
            404 => Ok(None),
            _ => Err(Unanswered),
        }
    }
}

#[async_trait]
impl Platform for PlatformApi {
    async fn route(&self, order: &str, caller: &Caller) -> Result<Option<Route>, Unanswered> {
        match caller {
            Caller::Key(key_hash) => {
                self.read(
                    "get-gateway-route",
                    &[("order", order), ("key_hash", key_hash.as_str())],
                    None,
                )
                .await
            }
            Caller::Token(token) => {
                self.read("get-gateway-route", &[("order", order)], Some(token.as_str()))
                    .await
            }
        }
    }

    async fn node_of(&self, key_hash: &str) -> Result<Option<String>, Unanswered> {
        let answer: Option<NodeAnswer> = self.read("get-gateway-node", &[("key_hash", key_hash)], None).await?;
        Ok(answer.map(|a| a.node))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_is_only_ever_its_hash() {
        assert_eq!(
            hash_of("abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn an_order_token_is_sent_whole_and_anything_else_as_its_hash() {
        let token = "wot_eyJ0IjoiYSJ9.c2lnbmF0dXJl";
        assert!(Caller::of(token) == Caller::Token(token.to_string()));
        assert!(Caller::of("abc") == Caller::Key(hash_of("abc")));
    }

    #[test]
    fn only_the_shape_of_an_order_token_reads_as_one() {
        for not_one in [
            "wot_",
            "wot_abc",
            "wot_.abc",
            "wot_abc.",
            "wot_a.b.c",
            "wot_a b.c",
            "WOT_abc.def",
            "xwot_abc.def",
        ] {
            assert!(Caller::of(not_one) == Caller::Key(hash_of(not_one)), "{not_one}");
        }
        let long = format!("wot_{}.b", "a".repeat(ORDER_TOKEN_LONGEST));
        assert!(Caller::of(&long) == Caller::Key(hash_of(&long)));
    }

    #[test]
    fn what_a_caller_is_remembered_by_is_the_hash_of_what_it_sent() {
        let token = "wot_abc.def";
        assert_eq!(Caller::of(token).remembered_as(), hash_of(token));
        assert_eq!(Caller::of("key").remembered_as(), hash_of("key"));
    }
}
