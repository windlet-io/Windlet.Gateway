use std::collections::HashMap;
use std::future::Future;
use std::hash::Hash;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use tokio::sync::Semaphore;

use crate::platform::{Caller, Platform, Route, Unanswered};

const MOST_REMEMBERED: usize = 10_000;
const KNOWN_WAIT: Duration = Duration::from_secs(10);

enum Lane {
    ByMemory,
    Known,
}

enum Recalled<V> {
    Fresh(V),
    Stale,
    Unknown,
}

struct Remembered<K, V> {
    bound: Duration,
    answers: Mutex<HashMap<K, (V, Instant)>>,
}

impl<K: Eq + Hash, V: Clone> Remembered<K, V> {
    fn new(bound: Duration) -> Self {
        Self {
            bound,
            answers: Mutex::new(HashMap::new()),
        }
    }

    fn recall(&self, asked: &K) -> Recalled<V> {
        match self.answers.lock().unwrap().get(asked) {
            Some((answer, until)) if Instant::now() < *until => Recalled::Fresh(answer.clone()),
            Some(_) => Recalled::Stale,
            None => Recalled::Unknown,
        }
    }

    fn learn(&self, asked: K, answer: &Option<V>, lasts: impl Fn(&V) -> Option<Duration>) {
        let mut answers = self.answers.lock().unwrap();
        match answer {
            Some(answer) => {
                let now = Instant::now();
                let kept = lasts(answer).map_or(self.bound, |left| left.min(self.bound));
                if answers.len() >= MOST_REMEMBERED {
                    answers.retain(|_, (_, until)| now < *until);
                }
                if answers.len() < MOST_REMEMBERED {
                    answers.insert(asked, (answer.clone(), now + kept));
                }
            }
            None => {
                answers.remove(&asked);
            }
        }
    }
}

fn token_lasts(route: &Route) -> Option<Duration> {
    route.token_seconds_left.map(Duration::from_secs)
}

pub struct Routes {
    strangers: Semaphore,
    known: Semaphore,
    routes: Remembered<(String, String), Route>,
    nodes: Remembered<String, String>,
}

impl Routes {
    pub fn new(bound: Duration, asks: usize) -> Self {
        Self {
            strangers: Semaphore::new(asks),
            known: Semaphore::new(asks),
            routes: Remembered::new(bound),
            nodes: Remembered::new(bound),
        }
    }

    pub async fn route(
        &self,
        platform: &dyn Platform,
        order: &str,
        caller: &Caller,
    ) -> Result<Option<Route>, Unanswered> {
        let asked = (order.to_string(), caller.remembered_as());
        self.ask(
            &self.routes,
            asked,
            Lane::ByMemory,
            platform.route(order, caller),
            token_lasts,
        )
        .await
    }

    pub async fn route_of_what_is_open(
        &self,
        platform: &dyn Platform,
        order: &str,
        caller: &Caller,
    ) -> Result<Option<Route>, Unanswered> {
        let asked = (order.to_string(), caller.remembered_as());
        self.ask(
            &self.routes,
            asked,
            Lane::Known,
            platform.route(order, caller),
            token_lasts,
        )
        .await
    }

    pub async fn node_of(&self, platform: &dyn Platform, key_hash: &str) -> Result<Option<String>, Unanswered> {
        self.ask(
            &self.nodes,
            key_hash.to_string(),
            Lane::ByMemory,
            platform.node_of(key_hash),
            |_| None,
        )
        .await
    }

    pub async fn node_of_what_is_open(
        &self,
        platform: &dyn Platform,
        key_hash: &str,
    ) -> Result<Option<String>, Unanswered> {
        self.ask(
            &self.nodes,
            key_hash.to_string(),
            Lane::Known,
            platform.node_of(key_hash),
            |_| None,
        )
        .await
    }

    async fn ask<K: Eq + Hash, V: Clone>(
        &self,
        remembered: &Remembered<K, V>,
        asked: K,
        lane: Lane,
        question: impl Future<Output = Result<Option<V>, Unanswered>>,
        lasts: impl Fn(&V) -> Option<Duration>,
    ) -> Result<Option<V>, Unanswered> {
        let _ask = match (remembered.recall(&asked), lane) {
            (Recalled::Fresh(answer), _) => return Ok(Some(answer)),
            (Recalled::Unknown, Lane::ByMemory) => self.strangers.try_acquire().map_err(|_| Unanswered)?,
            (Recalled::Unknown | Recalled::Stale, _) => {
                let turn = tokio::time::timeout(KNOWN_WAIT, self.known.acquire())
                    .await
                    .map_err(|_| Unanswered)?
                    .map_err(|_| Unanswered)?;
                if let Recalled::Fresh(answer) = remembered.recall(&asked) {
                    return Ok(Some(answer));
                }
                turn
            }
        };
        let answer = question.await?;
        remembered.learn(asked, &answer, lasts);
        Ok(answer)
    }
}
