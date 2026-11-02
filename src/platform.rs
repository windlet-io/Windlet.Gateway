use async_trait::async_trait;
use serde::Deserialize;
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct Route {
    pub order: String,
    pub node: String,
    #[serde(default)]
    pub relay_gib: Option<u64>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Unanswered;

#[async_trait]
pub trait Platform: Send + Sync + 'static {
    async fn route(&self, order: &str, key_hash: &str) -> Result<Option<Route>, Unanswered>;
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
    ) -> Result<Option<T>, Unanswered> {
        let answer = self
            .client
            .get(format!("{}/{query}", self.surface))
            .header("X-Api-Key", &self.credential)
            .query(args)
            .send()
            .await
            .map_err(|_| Unanswered)?;
        match answer.status().as_u16() {
            200 => answer.json().await.map(Some).map_err(|_| Unanswered),
            404 => Ok(None),
            _ => Err(Unanswered),
        }
    }
}

#[async_trait]
impl Platform for PlatformApi {
    async fn route(&self, order: &str, key_hash: &str) -> Result<Option<Route>, Unanswered> {
        self.read("get-gateway-route", &[("order", order), ("key_hash", key_hash)])
            .await
    }

    async fn node_of(&self, key_hash: &str) -> Result<Option<String>, Unanswered> {
        let answer: Option<NodeAnswer> = self.read("get-gateway-node", &[("key_hash", key_hash)]).await?;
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
}
