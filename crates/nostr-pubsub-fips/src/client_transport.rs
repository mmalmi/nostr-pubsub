use std::{sync::Weak, time::Duration};

use super::{
    ClientInner, HashMap, HashSet, Ordering, PeerIdentity, PeerLinkEpoch, SourceId,
    TransportCommand, WireTcpDriver, mpsc, now_ms,
};
use crate::wire_tcp::WireTcpReport;

// Peer discovery and policy snapshots are slower-changing than TCP timers.
// Keep the initial sync eager and inbound/application traffic event-driven.
const PEER_SYNC_INTERVAL: Duration = Duration::from_secs(1);

pub(super) async fn transport_loop(
    inner: Weak<ClientInner>,
    mut driver: WireTcpDriver,
    mut commands: mpsc::Receiver<TransportCommand>,
    mut stopped: tokio::sync::oneshot::Receiver<()>,
) {
    let start = tokio::time::Instant::now();
    let mut peer_tick = tokio::time::interval_at(start + PEER_SYNC_INTERVAL, PEER_SYNC_INTERVAL);
    peer_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut known_links: HashMap<[u8; 32], (PeerIdentity, PeerLinkEpoch)> = HashMap::new();
    // Startup subscriptions enqueue their REQs before the transport task starts.
    if let Some(inner) = inner.upgrade() {
        sync_transport_peers(&inner, &mut driver, &mut known_links).await;
    }
    loop {
        let Some(inner) = inner.upgrade() else {
            break;
        };
        let service_retry_at = driver
            .next_service_retry_at()
            .map(tokio::time::Instant::from_std);
        let now = now_ms();
        let poll_delay = driver
            .next_poll_at(now)
            .map(|due| Duration::from_millis(due.saturating_sub(now)));
        let (first, already_written) = tokio::select! {
            _ = &mut stopped => break,
            command = commands.recv() => {
                let Some(command) = command else {
                    break;
                };
                (Some(command), 0)
            }
            ready = driver.wait_for_input() => {
                // Once input wins selection, finish its TCP writes and bounded
                // application reads without cancellation by another ready branch.
                let report = match ready {
                    Ok(()) => {
                        let now = now_ms();
                        driver
                            .receive_with_filter(|peer| inner.peer_is_in_cooldown(peer, now))
                            .await
                    }
                    Err(error) => Err(error),
                };
                if let Ok(report) = report {
                    inner.tcp_receive_batches.fetch_add(1, Ordering::Relaxed);
                    let written = report.written_bytes;
                    process_wire_report(&inner, &mut driver, report).await;
                    (None, written)
                } else {
                    inner.transport_errors.fetch_add(1, Ordering::Relaxed);
                    // A failed drive may already have written before a later
                    // read/close error. Do not spend its unknown budget twice.
                    (None, usize::MAX)
                }
            }
            _ = peer_tick.tick() => {
                inner.expire_feed_syncs(now_ms());
                sync_transport_peers(&inner, &mut driver, &mut known_links).await;
                (None, 0)
            }
            () = tokio::time::sleep_until(service_retry_at.unwrap_or(start)), if service_retry_at.is_some() => {
                retry_due_services(&inner, &mut driver, &mut known_links).await;
                (None, 0)
            }
            () = tokio::time::sleep(poll_delay.unwrap_or(Duration::ZERO)), if poll_delay.is_some() => {
                inner.tcp_poll_turns.fetch_add(1, Ordering::Relaxed);
                let written = if let Ok(report) = driver.poll(now_ms()).await {
                    let written = report.written_bytes;
                    process_wire_report(&inner, &mut driver, report).await;
                    written
                } else {
                    inner.transport_errors.fetch_add(1, Ordering::Relaxed);
                    usize::MAX
                };
                (None, written)
            }
        };
        finish_ready_turn(
            &inner,
            &mut driver,
            &mut commands,
            &mut known_links,
            first,
            already_written,
        )
        .await;
    }
    // Release the remote TCP tuples before dropping our service receiver.
    // Otherwise a replacement client can collide with a still-live stream on
    // the same FIPS link, without any physical reconnect to reset it.
    let errors = driver.shutdown().await;
    if let Some(inner) = inner.upgrade() {
        inner.transport_errors.fetch_add(errors, Ordering::Relaxed);
        inner.connected_transport_peers.store(0, Ordering::Relaxed);
    }
}

// One bounded batch includes the command selected above. Responses queued by
// report handling share this batch, so an already-writable stream does not wait
// for the retransmission timer. A full TCP window never self-schedules a retry.
pub(super) async fn finish_ready_turn(
    inner: &ClientInner,
    driver: &mut WireTcpDriver,
    commands: &mut mpsc::Receiver<TransportCommand>,
    known_links: &mut HashMap<[u8; 32], (PeerIdentity, PeerLinkEpoch)>,
    mut first: Option<TransportCommand>,
    already_written: usize,
) {
    for _ in 0..inner.options.receive_batch_size {
        let Some(command) = first.take().or_else(|| commands.try_recv().ok()) else {
            break;
        };
        match command {
            TransportCommand::Send { peer, frame } => {
                if inner.peer_is_in_cooldown(peer.pubkey_bytes(), now_ms()) {
                    continue;
                }
                if driver.queue_frame(peer, &frame).is_err()
                    || driver.connect_peer(peer, now_ms()).await.is_err()
                {
                    inner.transport_errors.fetch_add(1, Ordering::Relaxed);
                }
            }
            TransportCommand::Cooldown { peer } => {
                forget_cooled_peer(inner, driver, known_links, peer).await;
            }
        }
    }
    if driver
        .flush_queues(now_ms(), already_written)
        .await
        .is_err()
    {
        inner.transport_errors.fetch_add(1, Ordering::Relaxed);
    }
}

pub(super) async fn retry_due_services(
    inner: &ClientInner,
    driver: &mut WireTcpDriver,
    known_links: &mut HashMap<[u8; 32], (PeerIdentity, PeerLinkEpoch)>,
) {
    for peer in driver.due_service_peers() {
        if inner.peer_is_in_cooldown(peer.pubkey_bytes(), now_ms()) {
            forget_cooled_peer(inner, driver, known_links, peer).await;
            continue;
        }
        if driver.connect_peer(peer, now_ms()).await.is_err() {
            inner.transport_errors.fetch_add(1, Ordering::Relaxed);
        }
    }
}

async fn forget_cooled_peer(
    inner: &ClientInner,
    driver: &mut WireTcpDriver,
    known_links: &mut HashMap<[u8; 32], (PeerIdentity, PeerLinkEpoch)>,
    peer: PeerIdentity,
) {
    known_links.remove(&peer.pubkey_bytes());
    forget_peer_state(inner, peer);
    let _ = driver.forget_peer(peer).await;
}

async fn sync_transport_peers(
    inner: &ClientInner,
    driver: &mut WireTcpDriver,
    known_links: &mut HashMap<[u8; 32], (PeerIdentity, PeerLinkEpoch)>,
) {
    let Ok(peers) = inner.connected_peer_links().await else {
        return;
    };
    let next_links = peers
        .iter()
        .filter(|peer| !inner.peer_is_in_cooldown(peer.identity.pubkey_bytes(), now_ms()))
        .map(|peer| (peer.identity.pubkey_bytes(), (peer.identity, peer.link_id)))
        .collect::<HashMap<_, _>>();
    let changed = known_links
        .iter()
        .filter(|(peer_key, (_, link_id))| {
            next_links
                .get(*peer_key)
                .is_none_or(|(_, next)| next.requires_reset(*link_id))
        })
        .map(|(_, (peer, _))| *peer)
        .collect::<Vec<_>>();
    let selected_peers = next_links
        .iter()
        .map(|(peer_key, (peer, _))| (*peer_key, *peer))
        .collect::<HashMap<_, _>>();
    for peer in driver.select_peers(selected_peers).await {
        if next_links.contains_key(&peer.pubkey_bytes()) {
            // An inbound stream became a discovered outgoing peer. Add our
            // subscriptions on that stream without clearing its pending history.
            for frame in inner.replay_frames_for_peer(peer) {
                let _ = driver.queue_frame(peer, &frame);
            }
        } else {
            forget_peer_state(inner, peer);
        }
    }
    for peer in changed {
        if next_links.contains_key(&peer.pubkey_bytes()) {
            let _ = driver.abort_peer(peer).await;
        } else {
            forget_peer_state(inner, peer);
        }
    }
    for peer in peers {
        let peer_key = peer.identity.pubkey_bytes();
        if inner.peer_is_in_cooldown(peer_key, now_ms()) {
            continue;
        }
        if matches!(peer.link_id, PeerLinkEpoch::LocalService(_))
            && known_links.get(&peer_key).map(|(_, epoch)| *epoch) != Some(peer.link_id)
        {
            driver.service_discovered(&peer_key);
        }
        if driver.connect_peer(peer.identity, now_ms()).await.is_err() {
            inner.transport_errors.fetch_add(1, Ordering::Relaxed);
        }
    }
    *known_links = next_links;
}

fn forget_peer_state(inner: &ClientInner, peer: PeerIdentity) {
    let peer_key = peer.pubkey_bytes();
    let peer_hex = peer.pubkey_hex();
    inner.reset_peer_epoch(peer_key, &peer_hex);
    if let Ok(mut subscriptions) = inner.peer_subscriptions.lock() {
        subscriptions.remove_peer(&SourceId::new(peer_hex));
    }
    if let Ok(mut subscriptions) = inner.lock_subscriptions() {
        for subscription in subscriptions.values_mut() {
            subscription.peers.remove(&peer_key);
            if let Some(feed) = subscription.feed.as_mut() {
                feed.forget_peer(peer_key);
            }
        }
    }
}

pub(super) async fn process_wire_report(
    inner: &ClientInner,
    driver: &mut WireTcpDriver,
    report: WireTcpReport,
) {
    inner
        .transport_errors
        .fetch_add(report.rejected_frames as u64, Ordering::Relaxed);
    inner
        .tcp_datagrams_received
        .fetch_add(report.tcp_datagrams as u64, Ordering::Relaxed);
    inner
        .tcp_datagrams_rejected
        .fetch_add(report.rejected_tcp_datagrams as u64, Ordering::Relaxed);
    inner
        .connected_transport_peers
        .store(report.connected_peers, Ordering::Relaxed);
    let mut disconnected = HashSet::new();
    for peer in report.disconnected {
        forget_peer_state(inner, peer);
        disconnected.insert(peer.pubkey_bytes());
    }
    let mut cooled_peers = HashSet::new();
    for peer in report.newly_connected {
        let peer_key = peer.pubkey_bytes();
        if disconnected.contains(&peer_key) {
            continue;
        }
        if inner.peer_is_in_cooldown(peer_key, now_ms()) {
            cooled_peers.insert(peer_key);
            forget_peer_state(inner, peer);
            let _ = driver.forget_peer(peer).await;
            continue;
        }
        inner.reset_peer_epoch(peer_key, &peer.pubkey_hex());
        if !driver.is_inbound(&peer_key) {
            for frame in inner.replay_frames_for_peer(peer) {
                let _ = driver.queue_frame(peer, &frame);
            }
        }
    }
    for (peer, frame) in report.frames {
        let peer_key = peer.pubkey_bytes();
        if disconnected.contains(&peer_key) {
            continue;
        }
        if cooled_peers.contains(&peer_key) || inner.peer_is_in_cooldown(peer_key, now_ms()) {
            if cooled_peers.insert(peer_key) {
                forget_peer_state(inner, peer);
                let _ = driver.forget_peer(peer).await;
            }
            continue;
        }
        inner.handle_frame(peer, &frame).await;
    }
    for (peer, frame) in inner.retry_pending_frames(now_ms()) {
        if inner.validate_outbound(&peer, &frame).is_ok() && driver.queue_frame(peer, &frame).is_ok()
        {
            inner.want_frames_sent.fetch_add(1, Ordering::Relaxed);
        }
    }
}
