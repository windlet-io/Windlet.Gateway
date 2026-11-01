const LONGEST_ORDER: usize = 63;

#[derive(Debug, PartialEq, Eq)]
pub enum Addressed {
    Tunnel,
    Order(String),
    Nothing,
}

pub fn addressed(host: &str, domain: &str) -> Addressed {
    let host = host.split(':').next().unwrap_or_default().to_ascii_lowercase();
    let domain = domain.to_ascii_lowercase();
    let Some(label) = host.strip_suffix(&domain).and_then(|h| h.strip_suffix('.')) else {
        return Addressed::Nothing;
    };
    match label {
        "tunnel" => Addressed::Tunnel,
        order if is_order(order) => Addressed::Order(order.to_string()),
        _ => Addressed::Nothing,
    }
}

fn is_order(label: &str) -> bool {
    !label.is_empty()
        && label.len() <= LONGEST_ORDER
        && !label.starts_with('-')
        && !label.ends_with('-')
        && label
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

#[cfg(test)]
mod tests {
    use super::*;

    const DOMAIN: &str = "run.synion.io";

    #[test]
    fn an_order_is_the_one_label_under_the_domain() {
        assert_eq!(
            addressed("abc-123.run.synion.io", DOMAIN),
            Addressed::Order("abc-123".to_string())
        );
        assert_eq!(
            addressed("ABC-123.run.synion.io:443", DOMAIN),
            Addressed::Order("abc-123".to_string())
        );
    }

    #[test]
    fn the_tunnel_has_its_own_name() {
        assert_eq!(addressed("tunnel.run.synion.io", DOMAIN), Addressed::Tunnel);
    }

    #[test]
    fn anything_else_addresses_nothing() {
        for host in [
            "run.synion.io",
            "synion.io",
            "a.b.run.synion.io",
            "abc.run.synion.io.example.com",
            "xrun.synion.io",
            "-abc.run.synion.io",
            "abc-.run.synion.io",
            "a_b.run.synion.io",
            "",
        ] {
            assert_eq!(addressed(host, DOMAIN), Addressed::Nothing, "{host}");
        }
        let long = format!("{}.run.synion.io", "a".repeat(64));
        assert_eq!(addressed(&long, DOMAIN), Addressed::Nothing);
    }
}
