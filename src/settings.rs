use std::net::SocketAddr;
use std::time::Duration;

use tokio::sync::Semaphore;

const DEFAULT_LISTEN: &str = "0.0.0.0:8080";
const DEFAULT_KEY_BOUND_S: u64 = 30;
const DEFAULT_RELAY_GIB: u64 = 100;
const DEFAULT_HEADER_S: u64 = 30;
const DEFAULT_ANSWER_S: u64 = 300;
const DEFAULT_IDLE_S: u64 = 3600;
const DEFAULT_CONNECTIONS: u64 = 10_000;
const DEFAULT_STREAMS_PER_ORDER: u64 = 256;
const DEFAULT_PLATFORM_ASKS: u64 = 64;
const MOST_SECONDS: u64 = 365 * 24 * 3600;
const FEWEST_CONNECTIONS: usize = 2;

#[derive(Clone, Debug)]
pub struct Settings {
    pub listen: SocketAddr,
    pub domain: String,
    pub platform_url: String,
    pub key_bound: Duration,
    pub relay_bytes_per_order: u64,
    pub header_bound: Duration,
    pub answer_bound: Duration,
    pub idle_bound: Duration,
    pub connections: usize,
    pub streams_per_order: usize,
    pub platform_asks: usize,
}

impl Settings {
    pub fn from_env(get: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let listen = get("WINDLET_GATEWAY_LISTEN").unwrap_or_else(|| DEFAULT_LISTEN.to_string());
        let listen = listen.parse().map_err(|_| {
            format!("WINDLET_GATEWAY_LISTEN={listen:?} is not an address and port: write it as 0.0.0.0:8080")
        })?;
        let domain = get("WINDLET_GATEWAY_DOMAIN")
            .filter(|d| !d.is_empty())
            .ok_or("WINDLET_GATEWAY_DOMAIN is not set: name the domain orders are addressed under, as run.synion.io")?;
        let platform_url = get("WINDLET_URL")
            .filter(|u| !u.is_empty())
            .ok_or("WINDLET_URL is not set: name the platform's API, as https://windlet.io")?;
        let answer_bound = seconds(&get, "WINDLET_GATEWAY_ANSWER_S", DEFAULT_ANSWER_S)?;
        let idle_bound = seconds(&get, "WINDLET_GATEWAY_IDLE_S", DEFAULT_IDLE_S)?;
        if idle_bound < answer_bound {
            return Err(
                "WINDLET_GATEWAY_IDLE_S is shorter than WINDLET_GATEWAY_ANSWER_S: a job could not take the time it is allowed"
                    .to_string(),
            );
        }
        let connections = places(&get, "WINDLET_GATEWAY_CONNECTIONS", DEFAULT_CONNECTIONS)?;
        if connections < FEWEST_CONNECTIONS {
            return Err(format!(
                "WINDLET_GATEWAY_CONNECTIONS={connections} leaves a tunnel no place: an upgrade holds two as it opens"
            ));
        }
        Ok(Self {
            listen,
            domain,
            platform_url: platform_url.trim_end_matches('/').to_string(),
            key_bound: seconds(&get, "WINDLET_GATEWAY_KEY_BOUND_S", DEFAULT_KEY_BOUND_S)?,
            relay_bytes_per_order: number(&get, "WINDLET_GATEWAY_RELAY_GIB", DEFAULT_RELAY_GIB)?
                .checked_mul(1 << 30)
                .ok_or("WINDLET_GATEWAY_RELAY_GIB is too large to count in bytes")?,
            header_bound: seconds(&get, "WINDLET_GATEWAY_HEADER_S", DEFAULT_HEADER_S)?,
            answer_bound,
            idle_bound,
            connections,
            streams_per_order: places(&get, "WINDLET_GATEWAY_STREAMS_PER_ORDER", DEFAULT_STREAMS_PER_ORDER)?,
            platform_asks: places(&get, "WINDLET_GATEWAY_PLATFORM_ASKS", DEFAULT_PLATFORM_ASKS)?,
        })
    }
}

fn number(get: &impl Fn(&str) -> Option<String>, name: &str, default: u64) -> Result<u64, String> {
    match get(name) {
        None => Ok(default),
        Some(v) => match v.parse() {
            Ok(0) | Err(_) => Err(format!("{name}={v:?} is not a whole number of at least 1")),
            Ok(n) => Ok(n),
        },
    }
}

fn seconds(get: &impl Fn(&str) -> Option<String>, name: &str, default: u64) -> Result<Duration, String> {
    let seconds = number(get, name, default)?;
    if seconds > MOST_SECONDS {
        return Err(format!("{name}={seconds} is longer than a year"));
    }
    Ok(Duration::from_secs(seconds))
}

fn places(get: &impl Fn(&str) -> Option<String>, name: &str, default: u64) -> Result<usize, String> {
    usize::try_from(number(get, name, default)?)
        .ok()
        .filter(|n| *n <= Semaphore::MAX_PERMITS)
        .ok_or(format!("{name} is too large to count"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with<'a>(pairs: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
        |name| pairs.iter().find(|(k, _)| *k == name).map(|(_, v)| v.to_string())
    }

    const NEEDED: [(&str, &str); 2] = [
        ("WINDLET_GATEWAY_DOMAIN", "run.synion.io"),
        ("WINDLET_URL", "https://windlet.io/"),
    ];

    #[test]
    fn it_starts_on_the_two_it_cannot_guess_and_defaults_the_rest() {
        let s = Settings::from_env(with(&NEEDED)).unwrap();
        assert_eq!(s.listen.to_string(), DEFAULT_LISTEN);
        assert_eq!(s.platform_url, "https://windlet.io");
        assert_eq!(s.key_bound, Duration::from_secs(30));
        assert_eq!(s.relay_bytes_per_order, 100 << 30);
    }

    #[test]
    fn a_missing_or_wrong_setting_is_refused_by_its_name() {
        let refused = Settings::from_env(with(&[("WINDLET_URL", "https://windlet.io")])).unwrap_err();
        assert!(refused.contains("WINDLET_GATEWAY_DOMAIN"), "{refused}");
        let refused = Settings::from_env(with(&[NEEDED[0]])).unwrap_err();
        assert!(refused.contains("WINDLET_URL"), "{refused}");
        let mut wrong = NEEDED.to_vec();
        wrong.push(("WINDLET_GATEWAY_RELAY_GIB", "a lot"));
        let refused = Settings::from_env(with(&wrong)).unwrap_err();
        assert!(refused.contains("WINDLET_GATEWAY_RELAY_GIB"), "{refused}");
    }

    #[test]
    fn a_value_that_would_stop_the_gateway_is_refused_by_its_name() {
        let names = [
            "WINDLET_GATEWAY_KEY_BOUND_S",
            "WINDLET_GATEWAY_RELAY_GIB",
            "WINDLET_GATEWAY_HEADER_S",
            "WINDLET_GATEWAY_ANSWER_S",
            "WINDLET_GATEWAY_IDLE_S",
            "WINDLET_GATEWAY_CONNECTIONS",
            "WINDLET_GATEWAY_STREAMS_PER_ORDER",
            "WINDLET_GATEWAY_PLATFORM_ASKS",
        ];
        for name in names {
            let mut wrong = NEEDED.to_vec();
            wrong.push((name, "0"));
            let refused = Settings::from_env(with(&wrong)).unwrap_err();
            assert!(refused.contains(name), "{refused}");
        }
        for name in names {
            let mut wrong = NEEDED.to_vec();
            wrong.push((name, "18446744073709551615"));
            let refused = Settings::from_env(with(&wrong)).unwrap_err();
            assert!(refused.contains(name), "{refused}");
        }
    }

    #[test]
    fn an_idle_bound_shorter_than_a_jobs_first_answer_is_refused() {
        let mut wrong = NEEDED.to_vec();
        wrong.push(("WINDLET_GATEWAY_ANSWER_S", "300"));
        wrong.push(("WINDLET_GATEWAY_IDLE_S", "60"));
        let refused = Settings::from_env(with(&wrong)).unwrap_err();
        assert!(refused.contains("WINDLET_GATEWAY_IDLE_S"), "{refused}");
    }

    #[test]
    fn one_connection_is_refused_since_a_tunnel_could_never_open() {
        let mut wrong = NEEDED.to_vec();
        wrong.push(("WINDLET_GATEWAY_CONNECTIONS", "1"));
        let refused = Settings::from_env(with(&wrong)).unwrap_err();
        assert!(refused.contains("WINDLET_GATEWAY_CONNECTIONS"), "{refused}");
    }
}
