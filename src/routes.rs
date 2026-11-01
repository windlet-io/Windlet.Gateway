use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::platform::{Platform, Route, Unanswered};

const MOST_REMEMBERED: usize = 10_000;

pub struct Routes {
    bound: Duration,
    remembered: Mutex<HashMap<(String, String), (Route, Instant)>>,
}

impl Routes {
    pub fn new(bound: Duration) -> Self {
        Self {
            bound,
            remembered: Mutex::new(HashMap::new()),
        }
    }

    pub async fn route(
        &self,
        platform: &dyn Platform,
        order: &str,
        key_hash: &str,
    ) -> Result<Option<Route>, Unanswered> {
        let asked = (order.to_string(), key_hash.to_string());
        if let Some((route, at)) = self.remembered.lock().unwrap().get(&asked) {
            if at.elapsed() < self.bound {
                return Ok(Some(route.clone()));
            }
        }
        let answer = platform.route(order, key_hash).await?;
        let mut remembered = self.remembered.lock().unwrap();
        match &answer {
            Some(route) => {
                if remembered.len() >= MOST_REMEMBERED {
                    let bound = self.bound;
                    remembered.retain(|_, (_, at)| at.elapsed() < bound);
                }
                if remembered.len() < MOST_REMEMBERED {
                    remembered.insert(asked, (route.clone(), Instant::now()));
                }
            }
            None => {
                remembered.remove(&asked);
            }
        }
        Ok(answer)
    }
}
