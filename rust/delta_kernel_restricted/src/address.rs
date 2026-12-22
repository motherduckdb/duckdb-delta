use std::net::{AddrParseError, IpAddr, Ipv4Addr};
use std::sync::Arc;

use ipnet::IpNet;

/// Refuses the blocked networks, except where they overlap with the allowed ones.
#[derive(Clone)]
pub(crate) struct AddressFilter {
    blocked: Arc<[IpNet]>,
    allowed: Arc<[IpNet]>,
}

impl AddressFilter {
    /// Both are comma-separated CIDRs or single addresses.
    pub(crate) fn new(blocked: &str, allowed: &str) -> Result<Self, AddrParseError> {
        Ok(Self {
            blocked: parse_networks(blocked)?,
            allowed: parse_networks(allowed)?,
        })
    }

    pub(crate) fn allows(&self, ip: IpAddr) -> bool {
        let ip = embedded_ipv4(ip.to_canonical());
        // An allowed IPv6 network such as ::/0 covers the IPv4 addresses as IPv4-mapped ones
        let mapped = match ip {
            IpAddr::V4(ip) => ip.to_ipv6_mapped().into(),
            IpAddr::V6(_) => ip,
        };
        self.allowed
            .iter()
            .any(|network| network.contains(&ip) || network.contains(&mapped))
            || !self.blocked.iter().any(|network| network.contains(&ip))
    }
}

fn parse_networks(networks: &str) -> Result<Arc<[IpNet]>, AddrParseError> {
    let networks = networks.split(',').map(str::trim);
    networks
        .filter(|network| !network.is_empty())
        .map(|network| {
            network
                .parse()
                .or_else(|_| network.parse::<IpAddr>().map(IpNet::from))
        })
        .collect()
}

/// NAT64 (64:ff9b::/96) and 6to4 (2002::/16) addresses stand for the IPv4 address inside them.
fn embedded_ipv4(ip: IpAddr) -> IpAddr {
    let IpAddr::V6(v6) = ip else { return ip };
    let ipv4 = |high: u16, low: u16| Ipv4Addr::from((u32::from(high) << 16) | u32::from(low));
    match v6.segments() {
        [0x64, 0xff9b, 0, 0, 0, 0, high, low] | [0x2002, high, low, ..] => ipv4(high, low).into(),
        _ => ip,
    }
}
