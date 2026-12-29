//! Values every peer derives on its own from the network name and password.

use std::net::Ipv4Addr;

use sha2::Digest;

// Bumped whenever peers of an older version could no longer exchange traffic
// with this one, so that incompatible versions never end up in one network.
// v2: per network subnet instead of a fixed 172.22.0.0/24
// v3: ip assignments name their peer in the key
const PROTOCOL_VERSION: &str = "v3";

pub(crate) fn network_secret(name: &str, password: &str) -> Vec<u8> {
    format!("lanparty-{name}-{password}-secret").into_bytes()
}

fn derive(label: &str, name: &str, password: &str) -> [u8; 32] {
    let mut hasher = sha2::Sha512::new();
    hasher.update(label);
    hasher.update(PROTOCOL_VERSION);
    hasher.update(network_secret(name, password));
    let mut out = [0u8; 32];
    out.copy_from_slice(&hasher.finalize()[..32]);
    out
}

pub(crate) fn topic_hash(name: &str, password: &str) -> [u8; 32] {
    derive("iroh-lan-topic", name, password)
}

/// Stable local identifier of a network. Same name and password, same id.
pub fn network_id(name: &str, password: &str) -> String {
    derive("iroh-lan-id", name, password)[..8]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// The /24 a network lives in.
///
/// Being connected to several networks at once only works if their subnets
/// differ, otherwise the OS can't tell which adapter a packet belongs to.
/// Stays within 10.64.0.0 - 10.254.255.0 to keep clear of common home routers.
pub fn network_subnet(name: &str, password: &str) -> Ipv4Addr {
    let hash = derive("iroh-lan-subnet", name, password);
    Ipv4Addr::new(10, 64 + hash[0] % 191, hash[1], 0)
}

pub(crate) fn same_subnet(a: Ipv4Addr, b: Ipv4Addr) -> bool {
    a.octets()[..3] == b.octets()[..3]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derived_values_are_stable_and_distinct() {
        assert_eq!(network_id("a", "x"), network_id("a", "x"));
        assert_ne!(network_id("a", "x"), network_id("a", "y"));
        assert_ne!(network_id("a", "x"), network_id("b", "x"));
        assert_eq!(network_id("a", "x").len(), 16);
        assert_ne!(network_subnet("a", "x"), network_subnet("b", "x"));
    }

    #[test]
    fn subnets_stay_in_range() {
        for i in 0..2000 {
            let o = network_subnet(&format!("net-{i}"), "pw").octets();
            assert_eq!((o[0], o[3]), (10, 0));
            assert!((64..=254).contains(&o[1]));
        }
    }
}
