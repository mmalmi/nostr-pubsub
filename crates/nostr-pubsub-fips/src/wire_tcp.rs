use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use fips_core::discovery::local::LocalInstanceCapability;
use fips_core::{FipsEndpoint, PeerIdentity};
use fips_tcp::{Config as TcpConfig, ConnectionId, State};
use fips_tcp_endpoint::FipsTcpEndpoint;
use nostr_pubsub::{PubsubError, Result};

use crate::{FIPS_NOSTR_PUBSUB_CAPABILITY, FIPS_NOSTR_PUBSUB_SERVICE_PORT};

const IO_CHUNK_BYTES: usize = 16 * 1024;
const MAX_READY_INPUT_TURNS: usize = 16;
const SERVICE_RETRY_INTERVAL: Duration = Duration::from_secs(3);

mod inbound;
use inbound::InboundPeers;
mod retry;
use retry::ServiceRetry;

type ReceivedFrames = Vec<(PeerIdentity, Vec<u8>)>;

pub(crate) struct WireTcpOptions {
    pub frame_capacity: usize,
    pub peer_capacity: usize,
    pub inbound_peer_capacity: usize,
    pub queue_records_per_peer: usize,
    pub queue_bytes_per_peer: usize,
    pub drive_io_bytes: usize,
    pub drive_frames: usize,
}

pub(crate) struct WireTcpReport {
    pub frames: Vec<(PeerIdentity, Vec<u8>)>,
    pub newly_connected: Vec<PeerIdentity>,
    pub disconnected: Vec<PeerIdentity>,
    pub connected_peers: usize,
    pub tcp_datagrams: usize,
    pub rejected_tcp_datagrams: usize,
    pub rejected_frames: usize,
    pub written_bytes: usize,
}

pub(crate) struct WireTcpDriver {
    // Cached once at bind solely for simultaneous-open stream deduplication
    // interop with deployed Rust/TS peers (only evaluated when streams.len() > 1).
    local_npub: String,
    // Next outbound attempt per selected peer; failed/short-lived services must
    // not turn the polling timer or application sends into a handshake loop.
    selected_peers: HashMap<[u8; 32], (PeerIdentity, ServiceRetry)>,
    inbound: InboundPeers,
    tcp: FipsTcpEndpoint,
    options: WireTcpOptions,
    connections: HashMap<ConnectionId, TrackedConnection>,
    peer_connections: HashMap<[u8; 32], Vec<ConnectionId>>,
    active: HashMap<[u8; 32], ConnectionId>,
    queues: HashMap<[u8; 32], PeerQueue>,
    inputs: HashMap<[u8; 32], RecordDecoder>,
    pending_read_peers: HashSet<[u8; 32]>,
    pending_active_retries: HashSet<[u8; 32]>,
    active_state_synced: bool,
    synced_active_len: usize,
    has_close_wait: bool,
    write_scratch: Vec<u8>,
    // Bounded application IO can leave ready bytes after a received batch.
    continue_ready: bool,
    read_cursor: usize,
    write_cursor: usize,
}

impl WireTcpDriver {
    #[cfg(test)]
    pub async fn bind(
        endpoint: Arc<FipsEndpoint>,
        options: WireTcpOptions,
        isn_seed: u64,
    ) -> Result<Self> {
        Self::bind_for_role(endpoint, options, isn_seed, true).await
    }

    pub async fn bind_for_role(
        endpoint: Arc<FipsEndpoint>,
        options: WireTcpOptions,
        isn_seed: u64,
        advertise: bool,
    ) -> Result<Self> {
        let max_connections = options
            .peer_capacity
            .checked_mul(2)
            .ok_or_else(|| storage("TCP connection limit overflows"))?;
        let tcp_config = TcpConfig {
            receive_buffer: u16::MAX as usize,
            send_buffer: options.queue_bytes_per_peer,
            max_connections,
            max_connections_per_peer: 2,
            ..TcpConfig::default()
        };
        let capability = LocalInstanceCapability::service(
            FIPS_NOSTR_PUBSUB_CAPABILITY,
            FIPS_NOSTR_PUBSUB_SERVICE_PORT,
        );
        let local_npub = endpoint.npub().to_string();
        let tcp = if advertise {
            FipsTcpEndpoint::bind_with_capability(endpoint, capability, tcp_config, isn_seed)
                .await
                .map_err(|error| storage_error("bind TCP/FIPS Nostr pubsub service", error))?
        } else {
            FipsTcpEndpoint::bind(
                endpoint,
                FIPS_NOSTR_PUBSUB_SERVICE_PORT,
                tcp_config,
                isn_seed,
            )
            .await
            .map_err(|error| storage_error("bind anonymous TCP/FIPS Nostr pubsub service", error))?
        };
        Ok(Self {
            local_npub,
            selected_peers: HashMap::new(),
            inbound: InboundPeers::default(),
            tcp,
            options,
            connections: HashMap::new(),
            peer_connections: HashMap::new(),
            active: HashMap::new(),
            queues: HashMap::new(),
            inputs: HashMap::new(),
            pending_read_peers: HashSet::new(),
            pending_active_retries: HashSet::new(),
            active_state_synced: false,
            synced_active_len: 0,
            has_close_wait: false,
            write_scratch: Vec::new(),
            continue_ready: false,
            read_cursor: 0,
            write_cursor: 0,
        })
    }

    fn track_connection(
        &mut self,
        id: ConnectionId,
        identity: PeerIdentity,
        direction: Direction,
    ) {
        if self.connections.contains_key(&id) {
            return;
        }
        let peer = identity.pubkey_bytes();
        self.peer_connections.entry(peer).or_default().push(id);
        self.connections.insert(
            id,
            TrackedConnection {
                peer,
                identity: identity.canonical(),
                direction,
                is_active: false,
                is_close_wait: false,
            },
        );
        self.active_state_synced = false;
    }

    fn untrack_connection(&mut self, id: ConnectionId) {
        if let Some(connection) = self.connections.remove(&id)
            && let Some(ids) = self.peer_connections.get_mut(&connection.peer)
        {
            ids.retain(|tracked| *tracked != id);
            if ids.is_empty() {
                self.peer_connections.remove(&connection.peer);
            }
        }
    }

    fn untrack_peer_connections(&mut self, peer: &[u8; 32]) -> bool {
        let Some(ids) = self.peer_connections.remove(peer) else {
            return false;
        };
        let mut had_any = false;
        for id in ids {
            had_any |= self.connections.remove(&id).is_some();
        }
        had_any
    }

    fn has_peer_connection(&self, peer: &[u8; 32]) -> bool {
        self.peer_connections.get(peer).is_some_and(|ids| {
            ids.iter().any(|id| {
                matches!(
                    self.tcp.state(*id),
                    Some(
                        State::SynSent | State::SynReceived | State::Established | State::CloseWait
                    )
                )
            })
        })
    }

    pub async fn select_peers(
        &mut self,
        peers: HashMap<[u8; 32], PeerIdentity>,
    ) -> Vec<PeerIdentity> {
        let retired = self.inbound.retire(&peers, Instant::now());
        for peer in &retired {
            if !peers.contains_key(&peer.pubkey_bytes()) {
                let _ = self.forget_peer(*peer).await;
            }
        }
        let removed = self
            .selected_peers
            .iter()
            .filter(|(key, _)| !peers.contains_key(*key))
            .map(|(_, (identity, _))| *identity)
            .collect::<Vec<_>>();
        self.selected_peers.retain(|key, _| peers.contains_key(key));
        self.pending_active_retries
            .retain(|key| peers.contains_key(key));
        for (key, identity) in peers {
            if !self.selected_peers.contains_key(&key) {
                if self.active.contains_key(&key) {
                    self.pending_active_retries.insert(key);
                }
                self.selected_peers
                    .insert(key, (identity.canonical(), ServiceRetry::default()));
            }
        }
        for identity in removed {
            let _ = self.forget_peer(identity).await;
        }
        retired
    }

    pub fn is_inbound(&self, peer: &[u8; 32]) -> bool {
        self.inbound.contains(peer)
    }

    pub async fn connect_peer(&mut self, peer: PeerIdentity, now_ms: u64) -> Result<()> {
        let peer = peer.canonical();
        let peer_key = peer.pubkey_bytes();
        self.ensure_peer_selected(&peer_key)?;
        if self.has_peer_connection(&peer_key) {
            let established = self
                .active
                .get(&peer_key)
                .is_some_and(|id| self.tcp.state(*id) == Some(State::Established));
            if let Some((_, retry)) = self.selected_peers.get_mut(&peer_key) {
                let now = Instant::now();
                if established {
                    retry.connected(now);
                    if retry.is_settled_connected(now) {
                        self.pending_active_retries.remove(&peer_key);
                    } else {
                        self.pending_active_retries.insert(peer_key);
                    }
                } else {
                    retry.in_flight();
                    if self.active.contains_key(&peer_key) {
                        self.pending_active_retries.insert(peer_key);
                    }
                }
            }
            return Ok(());
        }
        if self.is_inbound(&peer_key) {
            return Err(storage("Inbound client has no live TCP connection"));
        }
        if self.selected_peers[&peer_key].1.is_waiting(Instant::now()) {
            return Ok(());
        }
        if let Err(error) = self.ensure_peer_capacity(&peer_key) {
            self.note_service_failure(&peer_key);
            return Err(error);
        }
        // Retain retry history across failures and link refreshes. Deselection
        // releases it along with the peer's queue; a real connection resets it.
        // Wall-clock adjustments must not bypass or prolong this retry delay.
        self.selected_peers
            .get_mut(&peer_key)
            .expect("selected peer")
            .1
            .started(Instant::now());
        let id = match self.tcp.connect(peer, now_ms).await {
            Ok(id) => id,
            Err(error) => {
                self.note_service_failure(&peer_key);
                return Err(storage_error("connect TCP/FIPS Nostr pubsub peer", error));
            }
        };
        self.track_connection(id, peer, Direction::Outbound);
        Ok(())
    }

    fn note_service_failure(&mut self, peer: &[u8; 32]) {
        if let Some((_, retry)) = self.selected_peers.get_mut(peer) {
            retry.failed(Instant::now());
            if self.active.contains_key(peer) {
                self.pending_active_retries.insert(*peer);
            }
        }
    }

    pub(crate) fn next_service_retry_at(&self) -> Option<Instant> {
        self.selected_peers
            .values()
            .filter_map(|(_, retry)| retry.next_retry_at())
            .min()
    }

    pub(crate) fn due_service_peers(&self) -> Vec<PeerIdentity> {
        let now = Instant::now();
        self.selected_peers
            .values()
            .filter_map(|(identity, retry)| {
                retry
                    .next_retry_at()
                    .filter(|at| *at <= now)
                    .map(|_| *identity)
            })
            .collect()
    }

    pub(crate) fn service_discovered(&mut self, peer: &[u8; 32]) {
        if !self.has_peer_connection(peer)
            && let Some((_, retry)) = self.selected_peers.get_mut(peer)
        {
            retry.service_discovered(Instant::now());
        }
    }

    pub fn queue_frame(&mut self, peer: PeerIdentity, frame: &[u8]) -> Result<()> {
        let peer_key = peer.pubkey_bytes();
        self.ensure_peer_selected(&peer_key)?;
        if frame.len() > self.options.frame_capacity {
            return Err(storage(format!(
                "Nostr pubsub frame is {} bytes, maximum is {}",
                frame.len(),
                self.options.frame_capacity
            )));
        }
        let record = encode_record(frame)?;
        let is_new = !self.queues.contains_key(&peer_key);
        if is_new && self.queues.len() >= self.options.peer_capacity {
            return Err(storage("TCP/FIPS Nostr pubsub queue peer limit reached"));
        }
        let queue = self.queues.entry(peer_key).or_default();
        if queue.records.len() >= self.options.queue_records_per_peer {
            return Err(storage(format!(
                "TCP/FIPS Nostr pubsub record queue is full for {}",
                peer.pubkey_hex()
            )));
        }
        if queue.bytes.saturating_add(record.len()) > self.options.queue_bytes_per_peer {
            return Err(storage(format!(
                "TCP/FIPS Nostr pubsub byte queue is full for {}",
                peer.pubkey_hex()
            )));
        }
        queue.bytes = queue.bytes.saturating_add(record.len());
        queue.records.push_back(QueuedRecord {
            bytes: record,
            offset: 0,
        });
        Ok(())
    }

    pub async fn wait_for_input(&mut self) -> Result<()> {
        self.tcp
            .wait_for_input()
            .await
            .map_err(|error| storage_error("wait for TCP/FIPS Nostr pubsub input", error))
    }

    #[cfg(test)]
    pub async fn receive(&mut self) -> Result<WireTcpReport> {
        self.receive_with_filter(|_| false).await
    }

    pub async fn receive_with_filter(
        &mut self,
        mut reject_peer: impl FnMut([u8; 32]) -> bool,
    ) -> Result<WireTcpReport> {
        let selected_peers = &self.selected_peers;
        let inbound = &mut self.inbound;
        let pending_read_peers = &mut self.pending_read_peers;
        let options = &self.options;
        let mut touched_peers = Vec::new();
        let received = self
            .tcp
            .receive_report_filtered_datagrams_with_clock(crate::now_ms, |peer, bytes| {
                inbound.admit_checked_peer(
                    peer,
                    bytes,
                    selected_peers,
                    options,
                    Instant::now(),
                    &mut reject_peer,
                    &mut |admitted_peer| {
                        pending_read_peers.insert(admitted_peer);
                        if !touched_peers.contains(&admitted_peer) {
                            touched_peers.push(admitted_peer);
                        }
                    },
                )
            })
            .await
            .map_err(|error| storage_error("receive TCP/FIPS Nostr pubsub batch", error))?;
        let mut report = self
            .drive_ready_with_reads(crate::now_ms(), false, Some(&touched_peers))
            .await?;
        report.tcp_datagrams = received.datagrams;
        report.rejected_tcp_datagrams = received.rejected();
        Ok(report)
    }

    pub async fn poll(&mut self, now_ms: u64) -> Result<WireTcpReport> {
        self.tcp
            .poll(now_ms)
            .await
            .map_err(|error| storage_error("poll TCP/FIPS Nostr pubsub transport", error))?;
        self.drive_ready_with_reads(now_ms, false, None).await
    }

    pub async fn abort_peer(&mut self, peer: PeerIdentity) -> Result<()> {
        let peer_key = peer.pubkey_bytes();
        // Includes SYN-RECEIVED tuples not yet returned by accept(). Otherwise
        // releasing an inbound lease could hide TCP state from our peer cap.
        let result = self
            .tcp
            .abort_peer(peer)
            .await
            .map_err(|error| storage_error("abort TCP/FIPS Nostr pubsub peer", error));
        let had_connection = self.untrack_peer_connections(&peer_key);
        self.active.remove(&peer_key);
        self.inputs.remove(&peer_key);
        self.pending_read_peers.remove(&peer_key);
        self.pending_active_retries.remove(&peer_key);
        self.active_state_synced = false;
        if had_connection {
            self.note_service_failure(&peer_key);
        }
        if let Some(queue) = self.queues.get_mut(&peer_key) {
            queue.restart();
        }
        result.map(|_| ())
    }

    pub async fn forget_peer(&mut self, peer: PeerIdentity) -> Result<()> {
        let peer_key = peer.pubkey_bytes();
        self.selected_peers.remove(&peer_key);
        self.inbound.remove(&peer_key);
        self.queues.remove(&peer_key);
        self.abort_peer(peer).await
    }

    pub async fn shutdown(&mut self) -> u64 {
        let peers = self
            .selected_peers
            .values()
            .map(|(identity, _)| *identity)
            .chain(self.inbound.identities())
            .chain(self.connections.values().map(|connection| connection.identity))
            .map(|identity| (identity.pubkey_bytes(), identity))
            .collect::<HashMap<_, _>>();
        let mut errors = 0;
        for peer in peers.into_values() {
            if self.forget_peer(peer).await.is_err() {
                errors += 1;
            }
        }
        errors
    }

    pub(crate) fn next_poll_at(&self, now_ms: u64) -> Option<u64> {
        if self.continue_ready {
            Some(now_ms)
        } else {
            self.tcp.next_poll_at(now_ms)
        }
    }

    #[cfg(test)]
    async fn drive_ready(&mut self, now_ms: u64) -> Result<WireTcpReport> {
        self.drive_ready_with_reads(now_ms, true, None).await
    }

    async fn drive_ready_with_reads(
        &mut self,
        now_ms: u64,
        scan_all_active_reads: bool,
        touched_peers: Option<&[[u8; 32]]>,
    ) -> Result<WireTcpReport> {
        self.continue_ready = false;
        self.accept_connections().await?;
        let (mut newly_connected, mut removed_peers) =
            self.refresh_active_scoped(touched_peers).await?;
        let (frames, rejected_frames, aborted_peers) = self
            .read_active_scoped(now_ms, scan_all_active_reads)
            .await?;
        removed_peers.extend(aborted_peers);
        let written_bytes = self.flush_queues(now_ms, 0).await?;
        let closed_any = self.finish_remote_closes(now_ms).await?;
        if closed_any || rejected_frames > 0 {
            self.active_state_synced = false;
            let (more_connected, more_removed) = self.refresh_active_scoped(None).await?;
            newly_connected.extend(more_connected);
            removed_peers.extend(more_removed);
        }
        if newly_connected.len() > 1 {
            newly_connected.sort_unstable_by_key(PeerIdentity::pubkey_bytes);
            newly_connected.dedup_by_key(|peer| peer.pubkey_bytes());
        }
        let mut disconnected = Vec::new();
        if !self.inbound.is_empty() && (!removed_peers.is_empty() || !newly_connected.is_empty()) {
            let mut seen = HashSet::new();
            for (peer_key, known_identity) in removed_peers
                .into_iter()
                .map(|peer| (peer, None))
                .chain(
                    newly_connected
                        .iter()
                        .map(|peer| (peer.pubkey_bytes(), Some(*peer))),
                )
            {
                if self.is_inbound(&peer_key)
                    && !self.active.contains_key(&peer_key)
                    && seen.insert(peer_key)
                    && let Some(identity) = known_identity
                        .or_else(|| self.inbound.identity(&peer_key))
                        .or_else(|| PeerIdentity::from_bytes(&peer_key).ok())
                {
                    disconnected.push(identity);
                }
            }
            for identity in &disconnected {
                // abort_peer removes all TCP state before sending resets. A failed
                // reset must not prevent the application from retiring this peer.
                let _ = self.forget_peer(*identity).await;
            }
        }
        Ok(WireTcpReport {
            frames,
            newly_connected,
            disconnected,
            connected_peers: self.active.len(),
            tcp_datagrams: 0,
            rejected_tcp_datagrams: 0,
            rejected_frames,
            written_bytes,
        })
    }

    async fn accept_connections(&mut self) -> Result<()> {
        while let Some(id) = self.tcp.accept() {
            let peer_identity = self
                .tcp
                .peer(id)
                .ok_or_else(|| storage("accepted TCP/FIPS stream has no authenticated peer"))?;
            let peer = peer_identity.pubkey_bytes();
            if self.ensure_peer_capacity(&peer).is_err() {
                self.tcp
                    .abort(id)
                    .await
                    .map_err(|error| storage_error("reject excess TCP/FIPS peer", error))?;
                continue;
            }
            self.pending_read_peers.insert(peer);
            self.track_connection(id, peer_identity, Direction::Inbound);
        }
        Ok(())
    }

    fn prune_closed_connections(&mut self) -> HashSet<[u8; 32]> {
        let mut closed = HashSet::new();
        let closed_ids = self
            .connections
            .keys()
            .copied()
            .filter(|id| self.tcp.state(*id).is_none())
            .collect::<Vec<_>>();
        for id in closed_ids {
            if let Some(connection) = self.connections.remove(&id) {
                if let Some(ids) = self.peer_connections.get_mut(&connection.peer) {
                    ids.retain(|tracked| *tracked != id);
                    if ids.is_empty() {
                        self.peer_connections.remove(&connection.peer);
                    }
                }
                closed.insert(connection.peer);
            }
        }
        closed
    }

    fn refresh_pending_active_retries(&mut self) {
        if self.pending_active_retries.is_empty() {
            return;
        }
        let now = Instant::now();
        let active = &self.active;
        let selected_peers = &mut self.selected_peers;
        let tcp = &self.tcp;
        self.pending_active_retries.retain(|peer| {
            let (Some(id), Some((_, retry))) = (active.get(peer), selected_peers.get_mut(peer))
            else {
                return false;
            };
            if tcp.state(*id) == Some(State::Established) {
                retry.connected(now);
                !retry.is_settled_connected(now)
            } else {
                retry.in_flight();
                true
            }
        });
    }

    fn try_refresh_touched_active(&mut self, touched_peers: &[[u8; 32]]) -> bool {
        if !self.active_state_synced || self.active.len() != self.synced_active_len {
            return false;
        }
        for peer in touched_peers {
            let Some(ids) = self.peer_connections.get(peer) else {
                continue;
            };
            for id in ids {
                let Some(connection) = self.connections.get(id) else {
                    return false;
                };
                match self.tcp.state(*id) {
                    Some(State::Established) => {
                        if !connection.is_active || connection.is_close_wait {
                            return false;
                        }
                    }
                    Some(State::CloseWait) => {
                        if !connection.is_active || !connection.is_close_wait {
                            return false;
                        }
                    }
                    Some(_) => {
                        if connection.is_active {
                            return false;
                        }
                    }
                    None => return false,
                }
            }
        }
        self.refresh_pending_active_retries();
        true
    }

    fn try_refresh_active_fast_path(&mut self) -> bool {
        // Most TCP timer and receive turns keep the exact same active streams,
        // even when other peers have half-open or closing connections in flight.
        let mut active_matches = 0usize;
        let mut saw_close_wait = false;
        for (id, connection) in &mut self.connections {
            match self.tcp.state(*id) {
                Some(State::Established) => {
                    if !connection.is_active {
                        return false;
                    }
                    connection.is_close_wait = false;
                    active_matches += 1;
                }
                Some(State::CloseWait) => {
                    if !connection.is_active {
                        return false;
                    }
                    connection.is_close_wait = true;
                    active_matches += 1;
                    saw_close_wait = true;
                }
                Some(_) => {
                    if connection.is_active {
                        return false;
                    }
                    connection.is_close_wait = false;
                }
                None => return false,
            }
        }
        if active_matches != self.active.len() {
            return false;
        }
        self.has_close_wait = saw_close_wait;
        self.active_state_synced = true;
        self.synced_active_len = self.active.len();
        self.refresh_pending_active_retries();
        true
    }

    async fn refresh_active_scoped(
        &mut self,
        touched_peers: Option<&[[u8; 32]]>,
    ) -> Result<(Vec<PeerIdentity>, Vec<[u8; 32]>)> {
        if let Some(touched_peers) = touched_peers
            && self.try_refresh_touched_active(touched_peers)
        {
            return Ok((Vec::new(), Vec::new()));
        }
        if self.try_refresh_active_fast_path() {
            return Ok((Vec::new(), Vec::new()));
        }
        let closed = self.prune_closed_connections();
        for peer in closed {
            if !self.has_peer_connection(&peer) {
                self.note_service_failure(&peer);
            }
        }
        let mut candidates = HashMap::<[u8; 32], (PeerIdentity, Vec<(ConnectionId, Direction)>)>::new();
        for (id, connection) in &self.connections {
            if matches!(
                self.tcp.state(*id),
                Some(State::Established | State::CloseWait)
            ) {
                candidates
                    .entry(connection.peer)
                    .or_insert_with(|| (connection.identity, Vec::new()))
                    .1
                    .push((*id, connection.direction));
            }
        }
        let now = Instant::now();
        let mut next_active = HashMap::with_capacity(candidates.len());
        let mut extras = Vec::new();
        let mut next_has_close_wait = false;
        let mut next_pending_retries = HashSet::new();
        for (peer, (identity, mut streams)) in candidates {
            let selected = if streams.len() == 1 {
                streams[0].0
            } else {
                // Preserve simultaneous-open npub ordering with deployed Rust/TS peers.
                let prefer_outbound = self.local_npub < identity.npub();
                streams.sort_by_key(|(id, direction)| {
                    let preferred = matches!(direction, Direction::Outbound) == prefer_outbound;
                    (!preferred, id.get())
                });
                let (selected, _) = streams.remove(0);
                extras.extend(streams.into_iter().map(|(id, _)| id));
                selected
            };
            let state = self.tcp.state(selected);
            if state == Some(State::CloseWait) {
                next_has_close_wait = true;
            }
            if let Some((_, retry)) = self.selected_peers.get_mut(&peer) {
                if state == Some(State::Established) {
                    retry.connected(now);
                    if !retry.is_settled_connected(now) {
                        next_pending_retries.insert(peer);
                    }
                } else {
                    retry.in_flight();
                    next_pending_retries.insert(peer);
                }
            } else if state == Some(State::Established) {
                self.inbound.mark_established(&peer, now);
            }
            next_active.insert(peer, selected);
        }
        self.has_close_wait = next_has_close_wait;
        self.pending_active_retries = next_pending_retries;
        for id in extras {
            self.tcp
                .abort(id)
                .await
                .map_err(|error| storage_error("deduplicate TCP/FIPS pubsub stream", error))?;
            self.untrack_connection(id);
        }
        Ok(self.apply_active_connections(next_active))
    }

    fn apply_active_connections(
        &mut self,
        next_active: HashMap<[u8; 32], ConnectionId>,
    ) -> (Vec<PeerIdentity>, Vec<[u8; 32]>) {
        for connection in self.connections.values_mut() {
            connection.is_active = false;
            connection.is_close_wait = false;
        }
        for id in next_active.values() {
            let is_close_wait = self.tcp.state(*id) == Some(State::CloseWait);
            if let Some(connection) = self.connections.get_mut(id) {
                connection.is_active = true;
                connection.is_close_wait = is_close_wait;
            }
        }
        self.active_state_synced = true;
        self.synced_active_len = next_active.len();
        let mut changed = Vec::new();
        let mut removed = Vec::new();
        let mut newly_connected = Vec::new();
        for (peer, old_id) in &self.active {
            match next_active.get(peer) {
                Some(new_id) if new_id == old_id => {}
                Some(new_id) => {
                    changed.push(*peer);
                    self.pending_read_peers.insert(*peer);
                    if let Some(identity) = self
                        .connections
                        .get(new_id)
                        .map(|connection| connection.identity)
                        .or_else(|| PeerIdentity::from_bytes(peer).ok())
                    {
                        newly_connected.push(identity);
                    }
                }
                None => {
                    changed.push(*peer);
                    removed.push(*peer);
                }
            }
        }
        for (peer, new_id) in &next_active {
            if !self.active.contains_key(peer) {
                changed.push(*peer);
                self.pending_read_peers.insert(*peer);
                if let Some(identity) = self
                    .connections
                    .get(new_id)
                    .map(|connection| connection.identity)
                    .or_else(|| PeerIdentity::from_bytes(peer).ok())
                {
                    newly_connected.push(identity);
                }
            }
        }
        self.active = next_active;
        for peer in changed {
            self.inputs.remove(&peer);
            if let Some(queue) = self.queues.get_mut(&peer) {
                queue.restart();
            }
        }
        (newly_connected, removed)
    }

    #[cfg(test)]
    async fn read_active(&mut self, now_ms: u64) -> Result<(ReceivedFrames, usize)> {
        let (frames, rejected, _) = self.read_active_scoped(now_ms, true).await?;
        Ok((frames, rejected))
    }

    fn collect_read_streams(&mut self, scan_all_active: bool) -> Vec<([u8; 32], ConnectionId)> {
        let mut streams = if scan_all_active {
            self.pending_read_peers.clear();
            self.active
                .iter()
                .map(|(peer, id)| (*peer, *id))
                .collect::<Vec<_>>()
        } else {
            let mut candidates = std::mem::take(&mut self.pending_read_peers);
            for peer in self.inputs.keys() {
                candidates.insert(*peer);
            }
            candidates
                .into_iter()
                .filter_map(|peer| self.active.get(&peer).copied().map(|id| (peer, id)))
                .collect::<Vec<_>>()
        };
        if streams.len() > 1 {
            streams.sort_unstable_by_key(|(left, _)| *left);
            let offset = self.read_cursor % streams.len();
            streams.rotate_left(offset);
            self.read_cursor = self.read_cursor.wrapping_add(1);
        }
        streams
    }

    fn take_complete_records(&mut self, peer: &[u8; 32], max_frames: usize) -> Result<Vec<Vec<u8>>> {
        let decoded = self
            .inputs
            .get_mut(peer)
            .expect("decoder exists")
            .take(max_frames);
        if self.inputs.get(peer).is_some_and(RecordDecoder::is_empty) {
            self.inputs.remove(peer);
        }
        decoded
    }

    async fn read_active_scoped(
        &mut self,
        now_ms: u64,
        scan_all_active: bool,
    ) -> Result<(ReceivedFrames, usize, Vec<[u8; 32]>)> {
        let streams = self.collect_read_streams(scan_all_active);
        let stream_count = streams.len();
        if stream_count == 0 {
            return Ok((Vec::new(), 0, Vec::new()));
        }
        let per_peer_frames = if stream_count > 1 {
            (self.options.drive_frames / stream_count).max(1)
        } else {
            self.options.drive_frames
        };
        let mut budget = self.options.drive_io_bytes;
        let mut frames = Vec::new();
        let mut rejected = 0;
        let mut aborted_peers = Vec::new();
        let mut stream_iter = streams.into_iter();
        'streams: while let Some((peer, id)) = stream_iter.next() {
            let mut turns = 0;
            let mut peer_frames = 0;
            while turns < MAX_READY_INPUT_TURNS
                && peer_frames < per_peer_frames
                && frames.len() < self.options.drive_frames
            {
                if self
                    .inputs
                    .get(&peer)
                    .is_some_and(RecordDecoder::has_complete_record)
                {
                    let remaining_frames =
                        (self.options.drive_frames - frames.len()).min(per_peer_frames - peer_frames);
                    let decoded = self.take_complete_records(&peer, remaining_frames);
                    let identity = self.tcp.peer(id).ok_or_else(|| {
                        storage("active TCP/FIPS stream has no authenticated peer")
                    })?;
                    let Ok(decoded) = decoded else {
                        self.abort_peer(identity).await?;
                        aborted_peers.push(peer);
                        rejected += 1;
                        continue 'streams;
                    };
                    if !decoded.is_empty() {
                        self.inbound.mark_progress(&peer, Instant::now());
                    }
                    peer_frames += decoded.len();
                    frames.extend(decoded.into_iter().map(|frame| (identity, frame)));
                    turns += 1;
                    continue;
                }
                if budget == 0 {
                    break;
                }
                let read_max = self
                    .inputs
                    .get(&peer)
                    .map_or(
                        self.options.frame_capacity.saturating_add(4),
                        RecordDecoder::remaining_capacity,
                    )
                    .min(IO_CHUNK_BYTES)
                    .min(budget);
                if read_max == 0 {
                    break;
                }
                let bytes = self
                    .tcp
                    .read(id, read_max, now_ms)
                    .await
                    .map_err(|error| storage_error("read TCP/FIPS pubsub stream", error))?;
                if bytes.is_empty() {
                    break;
                }
                self.inbound.mark_progress(&peer, Instant::now());
                budget -= bytes.len();
                let decoder = self
                    .inputs
                    .entry(peer)
                    .or_insert_with(|| RecordDecoder::new(self.options.frame_capacity));
                decoder.push(&bytes)?;
                turns += 1;
            }
            let hit_bound = budget == 0
                || turns == MAX_READY_INPUT_TURNS
                || peer_frames == per_peer_frames
                || frames.len() == self.options.drive_frames;
            if hit_bound {
                self.continue_ready = true;
                self.pending_read_peers.insert(peer);
                if frames.len() == self.options.drive_frames {
                    for (remaining_peer, _) in stream_iter {
                        self.pending_read_peers.insert(remaining_peer);
                    }
                    break 'streams;
                }
            }
        }
        Ok((frames, rejected, aborted_peers))
    }

    pub(crate) async fn flush_queues(
        &mut self,
        now_ms: u64,
        already_written: usize,
    ) -> Result<usize> {
        let initial_budget = self.options.drive_io_bytes.saturating_sub(already_written);
        if self.queues.is_empty() || self.active.is_empty() {
            return Ok(0);
        }
        let mut streams = if self.queues.len() <= self.active.len() {
            self.queues
                .keys()
                .filter_map(|peer| self.active.get(peer).copied().map(|id| (*peer, id)))
                .collect::<Vec<_>>()
        } else {
            self.active
                .iter()
                .filter(|(peer, _)| self.queues.contains_key(*peer))
                .map(|(peer, id)| (*peer, *id))
                .collect::<Vec<_>>()
        };
        let stream_count = streams.len();
        if stream_count == 0 {
            return Ok(0);
        }
        if stream_count > 1 {
            streams.sort_unstable_by_key(|(left, _)| *left);
            let offset = self.write_cursor % stream_count;
            streams.rotate_left(offset);
            self.write_cursor = self.write_cursor.wrapping_add(1);
        }
        let per_peer_budget = if stream_count > 1 {
            (initial_budget / stream_count).max(IO_CHUNK_BYTES)
        } else {
            initial_budget
        };
        let mut budget = initial_budget;
        let mut scratch = std::mem::take(&mut self.write_scratch);
        let result = async {
            for (peer, id) in streams {
                let mut peer_budget = per_peer_budget.min(budget);
                while peer_budget > 0 && budget > 0 {
                    let limit = IO_CHUNK_BYTES.min(peer_budget).min(budget);
                    scratch.clear();
                    if let Some(queue) = self.queues.get(&peer) {
                        for record in &queue.records {
                            let available = &record.bytes[record.offset..];
                            let take = available.len().min(limit - scratch.len());
                            scratch.extend_from_slice(&available[..take]);
                            if scratch.len() == limit {
                                break;
                            }
                        }
                    }
                    if scratch.is_empty() {
                        break;
                    }
                    let accepted = self
                        .tcp
                        .write(id, &scratch, now_ms)
                        .await
                        .map_err(|error| storage_error("write TCP/FIPS pubsub stream", error))?;
                    if accepted == 0 {
                        break;
                    }
                    budget -= accepted;
                    peer_budget = peer_budget.saturating_sub(accepted);
                    let queue = self.queues.get_mut(&peer).expect("queue exists");
                    queue.bytes = queue.bytes.saturating_sub(accepted);
                    let mut remaining = accepted;
                    while remaining > 0 {
                        let record = queue.records.front_mut().expect("accepted record exists");
                        let consumed = remaining.min(record.bytes.len() - record.offset);
                        record.offset += consumed;
                        remaining -= consumed;
                        if record.offset == record.bytes.len() {
                            queue.records.pop_front();
                        }
                    }
                }
                if self
                    .queues
                    .get(&peer)
                    .is_some_and(|queue| queue.records.is_empty())
                {
                    self.queues.remove(&peer);
                }
            }
            Ok(initial_budget - budget)
        }
        .await;
        scratch.clear();
        self.write_scratch = scratch;
        let written = result?;
        self.continue_ready |= budget == 0
            && self
                .queues
                .keys()
                .any(|peer| self.active.contains_key(peer));
        Ok(written)
    }

    async fn finish_remote_closes(&mut self, now_ms: u64) -> Result<bool> {
        if !self.has_close_wait {
            return Ok(false);
        }
        let ids = self
            .active
            .iter()
            .filter_map(|(peer, id)| {
                (self.tcp.is_read_closed(*id) && !self.queues.contains_key(peer)).then_some(*id)
            })
            .collect::<Vec<_>>();
        let closed_any = !ids.is_empty();
        for id in ids {
            self.tcp
                .close(id, now_ms)
                .await
                .map_err(|error| storage_error("close TCP/FIPS pubsub stream", error))?;
        }
        Ok(closed_any)
    }

    fn ensure_peer_capacity(&self, peer: &[u8; 32]) -> Result<()> {
        self.ensure_peer_selected(peer)?;
        if !self.peer_connections.contains_key(peer)
            && self.peer_connections.len() >= self.options.peer_capacity
        {
            return Err(storage(format!(
                "TCP/FIPS pubsub peer limit is {}",
                self.options.peer_capacity
            )));
        }
        Ok(())
    }

    fn ensure_peer_selected(&self, peer: &[u8; 32]) -> Result<()> {
        if !self.selected_peers.contains_key(peer) && !self.is_inbound(peer) {
            return Err(storage("TCP/FIPS Nostr pubsub peer is no longer selected"));
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum Direction {
    Inbound,
    Outbound,
}

struct TrackedConnection {
    peer: [u8; 32],
    identity: PeerIdentity,
    direction: Direction,
    is_active: bool,
    is_close_wait: bool,
}

#[derive(Default)]
struct PeerQueue {
    records: VecDeque<QueuedRecord>,
    bytes: usize,
}

impl PeerQueue {
    fn restart(&mut self) {
        for record in &mut self.records {
            record.offset = 0;
        }
        self.bytes = self.records.iter().map(|record| record.bytes.len()).sum();
    }
}

struct QueuedRecord {
    bytes: Vec<u8>,
    offset: usize,
}

struct RecordDecoder {
    max_frame_bytes: usize,
    buffer: Vec<u8>,
}

impl RecordDecoder {
    fn new(max_frame_bytes: usize) -> Self {
        Self {
            max_frame_bytes,
            buffer: Vec::new(),
        }
    }

    fn push(&mut self, bytes: &[u8]) -> Result<()> {
        if self.buffer.len().saturating_add(bytes.len()) > self.max_frame_bytes + 4 {
            self.buffer.clear();
            return Err(storage("TCP/FIPS pubsub input exceeds frame bound"));
        }
        self.buffer.extend_from_slice(bytes);
        Ok(())
    }

    fn take(&mut self, max_frames: usize) -> Result<Vec<Vec<u8>>> {
        let mut frames = Vec::new();
        let mut consumed = 0;
        while frames.len() < max_frames && self.buffer.len().saturating_sub(consumed) >= 4 {
            let declared = u32::from_be_bytes(
                self.buffer[consumed..consumed + 4]
                    .try_into()
                    .expect("record prefix is complete"),
            ) as usize;
            if declared > self.max_frame_bytes {
                self.buffer.clear();
                return Err(storage("TCP/FIPS pubsub frame exceeds configured bound"));
            }
            let record_bytes = 4 + declared;
            if self.buffer.len() - consumed < record_bytes {
                break;
            }
            frames.push(self.buffer[consumed + 4..consumed + record_bytes].to_vec());
            consumed += record_bytes;
        }
        if consumed == self.buffer.len() {
            self.buffer.clear();
        } else if consumed > 0 {
            self.buffer.drain(..consumed);
        }
        Ok(frames)
    }

    fn has_complete_record(&self) -> bool {
        if self.buffer.len() < 4 {
            return false;
        }
        let declared = u32::from_be_bytes(
            self.buffer[..4]
                .try_into()
                .expect("record prefix is complete"),
        ) as usize;
        // An invalid prefix is also ready: take() must reject it immediately
        // instead of waiting for a payload that cannot fit in this decoder.
        declared > self.max_frame_bytes || self.buffer.len() >= 4 + declared
    }

    fn is_empty(&self) -> bool {
        self.buffer.is_empty()
    }

    fn remaining_capacity(&self) -> usize {
        self.max_frame_bytes
            .saturating_add(4)
            .saturating_sub(self.buffer.len())
    }
}

fn encode_record(frame: &[u8]) -> Result<Vec<u8>> {
    let length = u32::try_from(frame.len()).map_err(|_| storage("pubsub frame is too large"))?;
    let mut record = Vec::with_capacity(frame.len() + 4);
    record.extend_from_slice(&length.to_be_bytes());
    record.extend_from_slice(frame);
    Ok(record)
}

fn storage(message: impl Into<String>) -> PubsubError {
    PubsubError::Storage(message.into())
}

fn storage_error(context: &str, error: impl std::fmt::Display) -> PubsubError {
    storage(format!("{context}: {error}"))
}

#[cfg(test)]
mod ready_output;

#[cfg(test)]
mod tests;
