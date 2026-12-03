use super::{Duration, HashMap, HashSet, Instant, PeerIdentity, ServiceRetry, WireTcpOptions};
use fips_tcp::wire::{FIPS_VERSION, Flags, Segment};

// Silent or abandoned public clients release their bounded slot. Expiry
// aborts every TCP tuple for that identity before the slot can be reused.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);
const MIN_NPUB_CACHE_CAPACITY: usize = 256;

#[derive(Clone, Copy)]
struct InboundLease {
    last_progress: Instant,
    established: bool,
}

#[derive(Default)]
pub(super) struct InboundPeers {
    leases: HashMap<String, InboundLease>,
    npub_cache: HashMap<[u8; 32], String>,
}

impl InboundPeers {
    pub fn contains(&self, peer: &str) -> bool {
        self.leases.contains_key(peer)
    }
    pub fn is_empty(&self) -> bool {
        self.leases.is_empty()
    }
    pub fn len(&self) -> usize {
        self.leases.len()
    }
    pub fn remove(&mut self, peer: &str) {
        self.leases.remove(peer);
    }

    pub fn peers(&self) -> impl Iterator<Item = &String> {
        self.leases.keys()
    }

    pub fn resolve_npub(&mut self, peer: &PeerIdentity) -> &str {
        let key = peer.pubkey().serialize();
        if self.npub_cache.len() >= 4096 && !self.npub_cache.contains_key(&key) {
            self.npub_cache.clear();
        }
        self.npub_cache.entry(key).or_insert_with(|| peer.npub())
    }

    pub fn mark_established(&mut self, peer: &str, now: Instant) {
        if let Some(lease) = self.leases.get_mut(peer) {
            lease.established = true;
            lease.last_progress = now;
        }
    }

    pub fn mark_progress(&mut self, peer: &str, now: Instant) {
        if let Some(lease) = self.leases.get_mut(peer) {
            lease.last_progress = now;
        }
    }

    #[cfg(test)]
    pub fn admit(
        &mut self,
        peer: &PeerIdentity,
        bytes: &[u8],
        selected: &HashMap<String, ServiceRetry>,
        options: &WireTcpOptions,
        now: Instant,
    ) -> bool {
        self.admit_checked(peer, bytes, selected, options, now, &mut |_| false)
    }

    #[cfg(test)]
    pub fn admit_checked(
        &mut self,
        peer: &PeerIdentity,
        bytes: &[u8],
        selected: &HashMap<String, ServiceRetry>,
        options: &WireTcpOptions,
        now: Instant,
        reject_peer: &mut impl FnMut(&str) -> bool,
    ) -> bool {
        self.admit_checked_with_npub(peer, bytes, selected, options, now, reject_peer, &mut |_| {})
    }

    #[allow(clippy::too_many_arguments)]
    pub fn admit_checked_with_npub(
        &mut self,
        peer: &PeerIdentity,
        bytes: &[u8],
        selected: &HashMap<String, ServiceRetry>,
        options: &WireTcpOptions,
        now: Instant,
        reject_peer: &mut impl FnMut(&str) -> bool,
        on_admitted: &mut impl FnMut(&str),
    ) -> bool {
        let pubkey = peer.pubkey().serialize();
        if let Some(identity) = self.npub_cache.get(&pubkey) {
            if selected.contains_key(identity) {
                on_admitted(identity);
                return true;
            }
            if reject_peer(identity) {
                return false;
            }
            if self.leases.contains_key(identity) {
                on_admitted(identity);
                return true;
            }
        }
        let identity = peer.npub();
        let cache_limit = options
            .peer_capacity
            .saturating_mul(4)
            .max(MIN_NPUB_CACHE_CAPACITY);
        if selected.contains_key(&identity) {
            on_admitted(&identity);
            self.cache_npub(pubkey, identity, cache_limit);
            return true;
        }
        if reject_peer(&identity) {
            return false;
        }
        if self.leases.contains_key(&identity) {
            on_admitted(&identity);
            self.cache_npub(pubkey, identity, cache_limit);
            return true;
        }
        if self.len() >= options.inbound_peer_capacity
            || self.len() + selected.len() >= options.peer_capacity
            || !initial_syn(bytes)
        {
            return false;
        }
        on_admitted(&identity);
        self.cache_npub(pubkey, identity.clone(), cache_limit);
        self.leases.insert(
            identity,
            InboundLease {
                last_progress: now,
                established: false,
            },
        );
        true
    }

    fn cache_npub(&mut self, pubkey: [u8; 32], identity: String, limit: usize) {
        if self.npub_cache.len() >= limit && !self.npub_cache.contains_key(&pubkey) {
            self.npub_cache.clear();
        }
        self.npub_cache.insert(pubkey, identity);
    }

    pub fn retire(&mut self, selected: &HashSet<String>, now: Instant) -> Vec<PeerIdentity> {
        if self.leases.is_empty() {
            return Vec::new();
        }
        // Release the inbound lease on promotion. The driver keeps its stream
        // and pending replies; the transport loop adds local subscriptions.
        let retired = self
            .leases
            .iter()
            .filter(|(peer, lease)| {
                let timeout = if lease.established {
                    IDLE_TIMEOUT
                } else {
                    HANDSHAKE_TIMEOUT
                };
                selected.contains(*peer) || now.duration_since(lease.last_progress) >= timeout
            })
            .map(|(peer, _)| peer.clone())
            .collect::<Vec<_>>();
        let identities = retired
            .into_iter()
            .filter_map(|peer| {
                self.leases.remove(&peer);
                PeerIdentity::from_npub(&peer).ok()
            })
            .collect();
        if self.npub_cache.len() > self.leases.len() + selected.len() + MIN_NPUB_CACHE_CAPACITY {
            self.npub_cache
                .retain(|_, npub| self.leases.contains_key(npub) || selected.contains(npub));
        }
        identities
    }
}

fn initial_syn(bytes: &[u8]) -> bool {
    // Header-only SYN, bounded before decoding (which owns a payload Vec).
    if !(20..=60).contains(&bytes.len()) {
        return false;
    }
    Segment::decode(bytes).is_ok_and(|segment| {
        segment.dst_port == crate::FIPS_NOSTR_PUBSUB_SERVICE_PORT
            && segment.flags == Flags::SYN
            && segment.ack.is_none()
            && segment.payload.is_empty()
            && segment.supports_fips_version(FIPS_VERSION)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use fips_tcp::wire::TcpOption;

    fn peer(byte: u8) -> PeerIdentity {
        PeerIdentity::from_npub(
            &fips_core::Identity::from_secret_bytes(&[byte; 32])
                .unwrap()
                .npub(),
        )
        .unwrap()
    }
    fn syn() -> Segment {
        let mut segment = Segment::new(50_001, crate::FIPS_NOSTR_PUBSUB_SERVICE_PORT, 7);
        segment.flags = Flags::SYN;
        segment.options.push(TcpOption::FipsVersion {
            version: FIPS_VERSION,
            reserved: 0,
        });
        segment
    }
    fn options() -> WireTcpOptions {
        WireTcpOptions {
            frame_capacity: 1024,
            peer_capacity: 2,
            inbound_peer_capacity: 1,
            queue_records_per_peer: 4,
            queue_bytes_per_peer: 4096,
            drive_io_bytes: 4096,
            drive_frames: 4,
        }
    }
    #[test]
    fn only_initial_service_syn_can_reserve_a_slot() {
        let mut invalid = vec![vec![], vec![0; 61]];
        for flags in [
            Flags::ACK,
            Flags::RST,
            Flags::SYN | Flags::ACK,
            Flags::SYN | Flags::FIN,
        ] {
            let mut segment = syn();
            segment.flags = flags;
            if flags.contains(Flags::ACK) {
                segment.ack = Some(1);
            }
            if let Ok(bytes) = segment.encode() {
                invalid.push(bytes);
            }
        }
        let mut wrong_port = syn();
        wrong_port.dst_port += 1;
        invalid.push(wrong_port.encode().unwrap());
        let mut payload = syn();
        payload.payload.push(1);
        invalid.push(payload.encode().unwrap());
        let mut version = syn();
        version.options.clear();
        invalid.push(version.encode().unwrap());
        let mut peers = InboundPeers::default();
        let now = Instant::now();
        for bytes in invalid {
            assert!(!peers.admit(&peer(101), &bytes, &HashMap::new(), &options(), now));
        }
        assert_eq!(peers.len(), 0);
        assert!(peers.admit(
            &peer(101),
            &syn().encode().unwrap(),
            &HashMap::new(),
            &options(),
            now
        ));
    }
    #[test]
    fn bounds_defaults_selected_priority_and_idle_expiry() {
        let (a, b, c) = (peer(101), peer(102), peer(103));
        let now = Instant::now();
        let bytes = syn().encode().unwrap();
        let mut peers = InboundPeers::default();
        let mut opts = options();
        opts.inbound_peer_capacity = 0;
        assert!(!peers.admit(&a, &bytes, &HashMap::new(), &opts, now));
        opts.inbound_peer_capacity = 1;
        let selected = HashMap::from([(b.npub(), ServiceRetry::default())]);
        assert!(peers.admit(&a, &bytes, &selected, &opts, now));
        assert!(!peers.admit(&c, &bytes, &selected, &opts, now));
        assert!(peers.admit(&b, &[], &selected, &opts, now));
        assert_eq!(
            peers
                .retire(&HashSet::from([b.npub()]), now + IDLE_TIMEOUT)
                .len(),
            1
        );
        assert!(peers.admit(&c, &bytes, &selected, &opts, now + IDLE_TIMEOUT));
        assert_eq!(
            peers
                .retire(&HashSet::from([c.npub(), b.npub()]), now + IDLE_TIMEOUT)
                .len(),
            1
        );
        assert_eq!(peers.len(), 0);
    }
}
