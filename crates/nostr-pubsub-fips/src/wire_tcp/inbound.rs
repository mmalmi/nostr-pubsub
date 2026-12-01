use super::{BTreeMap, BTreeSet, Duration, Instant, PeerIdentity, ServiceRetry, WireTcpOptions};
use fips_tcp::wire::{FIPS_VERSION, Flags, Segment};

// Silent or abandoned public clients release their bounded slot. Expiry
// aborts every TCP tuple for that identity before the slot can be reused.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy)]
struct InboundLease {
    last_progress: Instant,
    established: bool,
}

#[derive(Default)]
pub(super) struct InboundPeers(BTreeMap<String, InboundLease>);

impl InboundPeers {
    pub fn contains(&self, peer: &str) -> bool {
        self.0.contains_key(peer)
    }
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn remove(&mut self, peer: &str) {
        self.0.remove(peer);
    }

    pub fn peers(&self) -> impl Iterator<Item = &String> {
        self.0.keys()
    }

    pub fn mark_established(&mut self, peer: &str, now: Instant) {
        if let Some(lease) = self.0.get_mut(peer) {
            lease.established = true;
            lease.last_progress = now;
        }
    }

    pub fn mark_progress(&mut self, peer: &str, now: Instant) {
        if let Some(lease) = self.0.get_mut(peer) {
            lease.last_progress = now;
        }
    }

    #[cfg(test)]
    pub fn admit(
        &mut self,
        peer: &PeerIdentity,
        bytes: &[u8],
        selected: &BTreeMap<String, ServiceRetry>,
        options: &WireTcpOptions,
        now: Instant,
    ) -> bool {
        self.admit_checked(peer, bytes, selected, options, now, &mut |_| false)
    }

    pub fn admit_checked(
        &mut self,
        peer: &PeerIdentity,
        bytes: &[u8],
        selected: &BTreeMap<String, ServiceRetry>,
        options: &WireTcpOptions,
        now: Instant,
        reject_peer: &mut impl FnMut(&str) -> bool,
    ) -> bool {
        let identity = peer.npub();
        if selected.contains_key(&identity) {
            return true;
        }
        if reject_peer(&identity) {
            return false;
        }
        if self.0.contains_key(&identity) {
            return true;
        }
        if self.len() >= options.inbound_peer_capacity
            || self.len() + selected.len() >= options.peer_capacity
            || !initial_syn(bytes)
        {
            return false;
        }
        self.0.insert(
            identity,
            InboundLease {
                last_progress: now,
                established: false,
            },
        );
        true
    }

    pub fn retire(&mut self, selected: &BTreeSet<String>, now: Instant) -> Vec<PeerIdentity> {
        // Release the inbound lease on promotion. The driver keeps its stream
        // and pending replies; the transport loop adds local subscriptions.
        let retired = self
            .0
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
        retired
            .into_iter()
            .filter_map(|peer| {
                self.0.remove(&peer);
                PeerIdentity::from_npub(&peer).ok()
            })
            .collect()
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
            assert!(!peers.admit(&peer(101), &bytes, &BTreeMap::new(), &options(), now));
        }
        assert_eq!(peers.len(), 0);
        assert!(peers.admit(
            &peer(101),
            &syn().encode().unwrap(),
            &BTreeMap::new(),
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
        assert!(!peers.admit(&a, &bytes, &BTreeMap::new(), &opts, now));
        opts.inbound_peer_capacity = 1;
        let selected = BTreeMap::from([(b.npub(), ServiceRetry::default())]);
        assert!(peers.admit(&a, &bytes, &selected, &opts, now));
        assert!(!peers.admit(&c, &bytes, &selected, &opts, now));
        assert!(peers.admit(&b, &[], &selected, &opts, now));
        assert_eq!(
            peers
                .retire(&BTreeSet::from([b.npub()]), now + IDLE_TIMEOUT)
                .len(),
            1
        );
        assert!(peers.admit(&c, &bytes, &selected, &opts, now + IDLE_TIMEOUT));
        assert_eq!(
            peers
                .retire(&BTreeSet::from([c.npub(), b.npub()]), now + IDLE_TIMEOUT)
                .len(),
            1
        );
        assert_eq!(peers.len(), 0);
    }
}
