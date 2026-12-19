//! Opt-in DNS-SD discovery for a FIPS pubsub service. Advertising and
//! browsing are independent. Discovery returns learned UDP hints, never
//! authorizes a peer or changes the application's configured neighbors.
use super::{FIPS_NOSTR_PUBSUB_CAPABILITY, Result, invalid_option, storage_error};
use fips_core::{
    FipsEndpoint, PeerIdentity,
    config::{PeerAddress, PeerConfig},
    discovery::{lan::TXT_KEY_NPUB, lan::TXT_KEY_SCOPE},
};
use mdns_sd::{IfKind, ServiceDaemon, ServiceEvent, ServiceInfo};
use std::net::{Ipv4Addr, SocketAddrV4};
use std::time::Duration;
use tokio::time::{Instant, timeout_at};

const SERVICE: &str = "_nostr-fips._udp.local.";
const MAX_PROVIDERS: usize = 64;
const MAX_ADDRESSES: usize = 8;

struct Daemon(ServiceDaemon);

impl Daemon {
    fn open() -> Result<Self> {
        let daemon = Self(ServiceDaemon::new().map_err(|e| storage_error("start mDNS", e))?);
        daemon
            .0
            .disable_interface(IfKind::IPv6)
            .map_err(|e| storage_error("select IPv4", e))?;
        daemon
            .0
            .set_ip_check_interval(30)
            .map_err(|e| storage_error("watch interfaces", e))?;
        Ok(daemon)
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.0.shutdown();
    }
}

/// A persistent IPv4 service advertisement for one FIPS endpoint. Drop to
/// withdraw it. The public scope is a discovery filter, never a credential.
pub struct Advertisement {
    daemon: Daemon,
    fullname: String,
}

impl Advertisement {
    /// Advertise a public pubsub provider to browsers in this scope.
    pub async fn start(endpoint: &FipsEndpoint, scope: &str) -> Result<Self> {
        Self::register(endpoint, scope, FIPS_NOSTR_PUBSUB_CAPABILITY).await
    }

    /// Announce only a return address for targeted lookups. The identity
    /// and address are still public on the LAN. General queries skip it.
    pub async fn address_only(endpoint: &FipsEndpoint, scope: &str) -> Result<Self> {
        Self::register(endpoint, scope, "address").await
    }

    async fn register(endpoint: &FipsEndpoint, scope: &str, capability: &str) -> Result<Self> {
        let listener = endpoint
            .bound_udp_listen_addrs()
            .await
            .map_err(|e| storage_error("inspect FIPS listener", e))?
            .into_iter()
            .find(std::net::SocketAddr::is_ipv4)
            .ok_or_else(|| invalid_option("LAN publication requires an IPv4 UDP listener"))?;
        let npub = endpoint.npub();
        let instance = format!("pubsub-{}", &npub[..20]);
        let properties = [
            (TXT_KEY_NPUB, npub),
            (TXT_KEY_SCOPE, scope),
            ("cap", capability),
        ];
        let wildcard = listener.ip().is_unspecified();
        let ip = if wildcard {
            Ipv4Addr::LOCALHOST.to_string()
        } else {
            listener.ip().to_string()
        };
        let mut service = ServiceInfo::new(
            SERVICE,
            &instance,
            &format!("{instance}.local."),
            ip.as_str(),
            listener.port(),
            &properties[..],
        )
        .map_err(|e| invalid_option(format!("invalid LAN service: {e}")))?;
        if wildcard {
            service = service.enable_addr_auto();
        }
        let fullname = service.get_fullname().to_owned();
        let daemon = Daemon::open()?;
        daemon
            .0
            .register(service)
            .map_err(|e| storage_error("publish LAN service", e))?;
        Ok(Self { daemon, fullname })
    }
}

impl Drop for Advertisement {
    fn drop(&mut self) {
        let _ = self.daemon.0.unregister(&self.fullname);
    }
}

fn candidate(
    npub: &str,
    port: u16,
    addresses: impl Iterator<Item = Ipv4Addr>,
    target: Option<PeerIdentity>,
) -> Option<PeerConfig> {
    let identity = PeerIdentity::from_npub(npub).ok()?;
    if port == 0 || target.is_some_and(|peer| peer.pubkey_bytes() != identity.pubkey_bytes()) {
        return None;
    }
    let mut peer = PeerConfig::for_peer(identity);
    for ip in addresses {
        if ip.is_multicast() || ip.is_unspecified() || ip.is_broadcast() {
            continue;
        }
        // FIPS races a bounded number of paths. Prefer a reported same-host
        // route even when several other interfaces answered first.
        let addr = SocketAddrV4::new(ip, port).to_string();
        let mut hint = PeerAddress::new("udp", addr).learned();
        if ip.is_loopback() {
            hint.priority = hint.priority.saturating_sub(1);
        }
        add_hint(&mut peer, hint);
    }
    (!peer.addresses.is_empty()).then_some(peer)
}

fn add_hint(peer: &mut PeerConfig, address: PeerAddress) {
    if !peer.addresses.contains(&address) {
        let i = peer
            .addresses
            .partition_point(|a| a.priority <= address.priority);
        if i < MAX_ADDRESSES {
            peer.addresses.insert(i, address);
            peer.addresses.truncate(MAX_ADDRESSES);
        }
    }
}

// A multihomed service can resolve once per interface, in any order.
// Keep collecting addresses even when we already have the requested peer.
fn collect(peers: &mut Vec<PeerConfig>, peer: PeerConfig, limit: usize) {
    if let Some(known) = peers.iter_mut().find(|p| p.npub == peer.npub) {
        for address in peer.addresses {
            add_hint(known, address);
        }
    } else if peers.len() < limit {
        peers.push(peer);
    }
}

/// Browse without advertising or initiating handshakes. Supply a target
/// identity to look up one known provider. Otherwise up to 64 distinct
/// providers are returned, bounded by the requested limit and time budget.
/// Pass the selected hints through normal FIPS peer admission and authentication.
pub async fn discover(
    scope: &str,
    target: Option<PeerIdentity>,
    limit: usize,
    budget: Duration,
) -> Result<Vec<PeerConfig>> {
    let limit = if target.is_some() {
        limit.min(1)
    } else {
        limit.min(MAX_PROVIDERS)
    };
    if limit == 0 || budget.is_zero() {
        return Ok(Vec::new());
    }
    let daemon = Daemon::open()?;
    let events = daemon
        .0
        .browse(SERVICE)
        .map_err(|e| storage_error("browse LAN services", e))?;
    let mut peers = Vec::<PeerConfig>::with_capacity(limit);
    let mut until = Instant::now()
        .checked_add(budget)
        .ok_or_else(|| invalid_option("discovery deadline overflow"))?;
    while Instant::now() < until {
        let Ok(Ok(event)) = timeout_at(until, events.recv_async()).await else {
            break;
        };
        let ServiceEvent::ServiceResolved(info) = event else {
            continue;
        };
        if info.get_property_val_str(TXT_KEY_SCOPE) != Some(scope)
            || (target.is_none()
                && info.get_property_val_str("cap") != Some(FIPS_NOSTR_PUBSUB_CAPABILITY))
        {
            continue;
        }
        let Some(npub) = info.get_property_val_str(TXT_KEY_NPUB) else {
            continue;
        };
        if let Some(peer) = candidate(
            npub,
            info.get_port(),
            info.get_addresses_v4().into_iter(),
            target,
        ) {
            if peers.is_empty() {
                until = until.min(Instant::now() + Duration::from_millis(350));
            }
            collect(&mut peers, peer, limit);
        }
    }
    Ok(peers)
}

#[cfg(test)]
mod tests {
    use super::*;
    use fips_core::Identity;

    #[test]
    fn directed_lookup_ignores_99_other_providers() {
        let providers: Vec<_> = (0..100).map(|_| Identity::generate().npub()).collect();
        let wanted = PeerIdentity::from_npub(&providers[99]).unwrap();
        let selected: Vec<_> = providers
            .iter()
            .filter_map(|npub| {
                candidate(
                    npub,
                    12000,
                    (1..=100).map(|n| Ipv4Addr::new(192, 168, 0, n)),
                    Some(wanted),
                )
            })
            .collect();
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].npub, wanted.pubkey_hex());
        assert_eq!(selected[0].addresses.len(), MAX_ADDRESSES);
        assert!(selected[0].addresses.iter().all(|a| !a.is_configured()));
    }

    #[test]
    fn keeps_additional_interfaces_after_reaching_the_provider_limit() {
        let id = Identity::generate().npub();
        let other = Identity::generate().npub();
        let mut found = Vec::new();
        let mut add = |npub: &str, octet| {
            let ips = [Ipv4Addr::new(192, 168, 0, octet)];
            collect(
                &mut found,
                candidate(npub, 9000, ips.into_iter(), None).unwrap(),
                1,
            );
        };
        add(&id, 1);
        add(&other, 2);
        for n in 1..=12 {
            add(&id, n);
        }
        assert_eq!(found.len(), 1);
        let addresses = &found[0].addresses;
        assert_eq!(addresses.len(), MAX_ADDRESSES);
        assert_eq!(addresses[1].addr, "192.168.0.2:9000");
        assert_eq!(addresses.last().unwrap().addr, "192.168.0.8:9000");
    }

    #[test]
    fn loopback_is_not_crowded_out_by_other_interfaces() {
        let id = Identity::generate().npub();
        let mut found = Vec::new();
        let ips = (1..=8).map(|i| Ipv4Addr::new(192, 168, 0, i));
        collect(&mut found, candidate(&id, 9000, ips, None).unwrap(), 1);
        let local = [Ipv4Addr::LOCALHOST].into_iter();
        collect(&mut found, candidate(&id, 9000, local, None).unwrap(), 1);
        assert_eq!(found[0].addresses.len(), MAX_ADDRESSES);
        assert_eq!(found[0].addresses[0].addr, "127.0.0.1:9000");
        assert!(found[0].addresses.iter().all(|a| !a.is_configured()));
    }

    #[test]
    fn rejects_bad_lan_hints() {
        let npub = Identity::generate().npub();
        let local = Ipv4Addr::LOCALHOST;
        assert!(candidate("bad", 10, [local].into_iter(), None).is_none());
        assert!(candidate(&npub, 0, [local].into_iter(), None).is_none());
        let invalid = [
            Ipv4Addr::UNSPECIFIED,
            Ipv4Addr::BROADCAST,
            Ipv4Addr::new(224, 0, 0, 1),
        ];
        assert!(candidate(&npub, 10, invalid.into_iter(), None).is_none());
    }
}
