use super::tests::connection_count;
use super::*;
use crate::client_transport::finish_ready_turn;
use crate::{FipsPubsubClient, FipsPubsubClientOptions, TransportCommand, now_ms};
use fips_core::Config;
use fips_core::config::{IdentityConfig, PeerConfig, TransportInstances, UdpConfig};
use tokio::sync::mpsc;
use tokio::time::timeout;

struct Fixture {
    endpoints: [Arc<FipsEndpoint>; 3],
    // A separate policy context keeps its background transport loop from ever
    // polling the two drivers under test. The actual TCP/FIPS link is real UDP.
    context: FipsPubsubClient,
    sender: WireTcpDriver,
    receiver: WireTcpDriver,
    peer: PeerIdentity,
    tx: mpsc::Sender<TransportCommand>,
    rx: mpsc::Receiver<TransportCommand>,
    links: HashMap<[u8; 32], (PeerIdentity, crate::PeerLinkEpoch)>,
}

impl Fixture {
    async fn new(budget: usize, capacity: usize) -> Self {
        let remote = endpoint(121, Vec::new()).await;
        let local = endpoint(
            122,
            vec![PeerConfig::new(
                remote.npub(),
                "udp",
                remote.bound_udp_listen_addrs().await.unwrap()[0].to_string(),
            )],
        )
        .await;
        let isolated = endpoint(123, Vec::new()).await;
        let context = FipsPubsubClient::start(
            isolated.clone(),
            FipsPubsubClientOptions {
                receive_batch_size: 2,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let options = || WireTcpOptions {
            frame_capacity: 1024,
            peer_capacity: 1,
            inbound_peer_capacity: 0,
            queue_records_per_peer: 8,
            queue_bytes_per_peer: capacity,
            drive_io_bytes: budget,
            drive_frames: 8,
        };
        let mut sender = WireTcpDriver::bind(local.clone(), options(), 121)
            .await
            .unwrap();
        let mut receiver = WireTcpDriver::bind(remote.clone(), options(), 122)
            .await
            .unwrap();
        let peer = remote.identity();
        let local_peer = local.identity();
        sender
            .select_peers(HashMap::from([(peer.pubkey_bytes(), peer)]))
            .await;
        receiver
            .select_peers(HashMap::from([(local_peer.pubkey_bytes(), local_peer)]))
            .await;
        timeout(Duration::from_secs(5), async {
            loop {
                sender.connect_peer(peer, now_ms()).await.unwrap();
                receiver.connect_peer(local_peer, now_ms()).await.unwrap();
                sender.poll(now_ms()).await.unwrap();
                receiver.poll(now_ms()).await.unwrap();
                if let (Some(left), Some(right)) = (
                    sender.active.get(&peer.pubkey_bytes()),
                    receiver.active.get(&local_peer.pubkey_bytes()),
                ) {
                    let (local_port, remote_port) = sender.tcp.ports(*left).unwrap();
                    if receiver.tcp.ports(*right) == Some((remote_port, local_port)) {
                        break;
                    }
                }
                tokio::select! {
                    report = sender.receive() => { report.unwrap(); }
                    report = receiver.receive() => { report.unwrap(); }
                    () = tokio::time::sleep(Duration::from_millis(1)) => {}
                }
            }
        })
        .await
        .expect("established driver fixture");
        let (tx, rx) = mpsc::channel(16);
        Self {
            endpoints: [local, remote, isolated],
            context,
            sender,
            receiver,
            peer,
            tx,
            rx,
            links: HashMap::new(),
        }
    }

    fn send(&self, value: u8) -> TransportCommand {
        TransportCommand::Send {
            peer: self.peer,
            frame: vec![value; 4],
        }
    }

    async fn turn(&mut self, first: Option<TransportCommand>) {
        finish_ready_turn(
            &self.context.inner,
            &mut self.sender,
            &mut self.rx,
            &mut self.links,
            first,
            0,
        )
        .await;
    }

    async fn receive(&mut self, count: usize) -> Vec<Vec<u8>> {
        timeout(Duration::from_secs(2), async {
            let mut frames = Vec::new();
            while frames.len() < count {
                frames.extend(
                    self.receiver
                        .receive()
                        .await
                        .unwrap()
                        .frames
                        .into_iter()
                        .map(|(_, frame)| frame),
                );
            }
            frames
        })
        .await
        .expect("receiver gets data without any sender poll")
    }

    async fn close(self) {
        drop(self.sender);
        drop(self.receiver);
        self.context.shutdown().await;
        for endpoint in self.endpoints {
            endpoint.shutdown().await.unwrap();
        }
    }
}

async fn endpoint(secret: u8, peers: Vec<PeerConfig>) -> Arc<FipsEndpoint> {
    let mut config = Config::new();
    config.node.identity = IdentityConfig {
        nsec: Some(hex::encode([secret; 32])),
        persistent: false,
    };
    config.node.discovery.nostr.enabled = false;
    config.node.discovery.local.enabled = false;
    config.node.discovery.lan.enabled = false;
    config.transports.udp = TransportInstances::Single(UdpConfig {
        bind_addr: Some("127.0.0.1:0".into()),
        advertise_on_nostr: Some(false),
        accept_connections: Some(true),
        ..Default::default()
    });
    config.peers = peers;
    Arc::new(
        Box::pin(
            FipsEndpoint::builder()
                .config(config)
                .without_system_tun()
                .bind(),
        )
        .await
        .unwrap(),
    )
}

// Receive authenticated TCP input without accepting streams yet, so a single
// driver turn can observe a new stream with both its request and remote FIN.
async fn receive_before_drive(driver: &mut WireTcpDriver) -> usize {
    let selected = &driver.selected_peers;
    let options = &driver.options;
    let inbound = &mut driver.inbound;
    timeout(
        Duration::from_secs(5),
        driver
            .tcp
            .receive_report_filtered_datagrams(now_ms(), |peer, bytes| {
                inbound.admit(peer, bytes, selected, options, Instant::now())
            }),
    )
    .await
    .expect("authenticated TCP input")
    .unwrap()
    .datagrams
}

#[tokio::test]
async fn scheduled_service_retry_honors_a_new_provider_cooldown() {
    let mut fixture = Fixture::new(4096, 4096).await;
    let peer = fixture.peer;
    let peer_key = peer.pubkey_bytes();
    fixture.sender.abort_peer(peer).await.unwrap();
    fixture
        .sender
        .queue_frame(peer, b"pending request")
        .unwrap();
    fixture
        .sender
        .selected_peers
        .get_mut(&peer_key)
        .unwrap()
        .1
        .next_attempt_at = Some(Instant::now());
    fixture
        .links
        .insert(peer_key, (peer, crate::PeerLinkEpoch::Routed));
    for _ in 0..3 {
        fixture
            .context
            .inner
            .provider_behavior
            .lock()
            .unwrap()
            .record(
                peer_key,
                crate::provider_behavior::ProviderViolation::MalformedFrame,
                now_ms(),
            );
    }
    assert!(
        fixture
            .context
            .inner
            .peer_is_in_cooldown(peer_key, now_ms())
    );
    // The retry timer can win selection before the queued cooldown command.
    crate::client_transport::retry_due_services(
        &fixture.context.inner,
        &mut fixture.sender,
        &mut fixture.links,
    )
    .await;
    assert_eq!(connection_count(&fixture.sender), 0);
    assert!(!fixture.sender.selected_peers.contains_key(&peer_key));
    assert!(!fixture.sender.queues.contains_key(&peer_key));
    assert!(!fixture.links.contains_key(&peer_key));
    assert_eq!(fixture.sender.next_service_retry_at(), None);
    fixture.close().await;
}

async fn raw_client(endpoint: &Arc<FipsEndpoint>, seed: u64) -> FipsTcpEndpoint {
    timeout(Duration::from_secs(5), async {
        while !endpoint
            .peers()
            .await
            .unwrap()
            .iter()
            .any(|peer| peer.connected)
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    FipsTcpEndpoint::bind(
        endpoint.clone(),
        FIPS_NOSTR_PUBSUB_SERVICE_PORT,
        TcpConfig::default(),
        seed,
    )
    .await
    .unwrap()
}

#[allow(clippy::too_many_lines)]
#[tokio::test]
async fn public_client_close_reclaims_hidden_syn_and_same_turn_request_state() {
    let provider = endpoint(130, Vec::new()).await;
    let isolated = endpoint(141, Vec::new()).await;
    let context = FipsPubsubClient::start(isolated.clone(), FipsPubsubClientOptions::default())
        .await
        .unwrap();
    let address = provider.bound_udp_listen_addrs().await.unwrap()[0].to_string();
    let options = || WireTcpOptions {
        frame_capacity: 1024,
        peer_capacity: 2,
        inbound_peer_capacity: 1,
        queue_records_per_peer: 4,
        queue_bytes_per_peer: 4096,
        drive_io_bytes: 4096,
        drive_frames: 4,
    };
    let mut driver = WireTcpDriver::bind(provider.clone(), options(), 130)
        .await
        .unwrap();
    let provider_peer = provider.identity();
    // A configured peer remains admitted while the public slot is recycled.
    let configured = endpoint(131, vec![PeerConfig::new(provider.npub(), "udp", &address)]).await;
    let configured_peer = configured.identity();
    let configured_key = configured_peer.pubkey_bytes();
    driver
        .select_peers(HashMap::from([(configured_key, configured_peer)]))
        .await;
    let mut configured_tcp = raw_client(&configured, 131).await;

    for byte in 132..140 {
        let client = endpoint(
            byte,
            vec![PeerConfig::new(provider.npub(), "udp", &address)],
        )
        .await;
        let client_peer = client.identity();
        let client_key = client_peer.pubkey_bytes();
        let mut tcp = raw_client(&client, byte.into()).await;
        let id = tcp.connect(provider_peer, now_ms()).await.unwrap();
        receive_before_drive(&mut driver).await; // SYN
        timeout(Duration::from_secs(5), tcp.receive(now_ms()))
            .await
            .unwrap()
            .unwrap(); // SYN-ACK
        receive_before_drive(&mut driver).await; // ACK, not yet accepted by the driver
        assert_eq!(tcp.state(id), Some(State::Established));

        // A second connection deliberately remains hidden in SYN-RECEIVED.
        let hidden = tcp.connect(provider_peer, now_ms()).await.unwrap();
        receive_before_drive(&mut driver).await;
        assert_eq!(tcp.state(hidden), Some(State::SynSent));
        assert_eq!(driver.inbound.len(), 1);
        let frame = br#"["REQ","closed-client",{"kinds":[1]}]"#;
        let record = encode_record(frame).unwrap();
        assert_eq!(
            tcp.write(id, &record, now_ms()).await.unwrap(),
            record.len()
        );
        tcp.close(id, now_ms()).await.unwrap();
        let mut count = 0;
        while count < 2 {
            count += receive_before_drive(&mut driver).await;
        }
        let report = driver.drive_ready(now_ms()).await.unwrap();
        assert_eq!(report.frames.len(), 1);
        assert_eq!(report.newly_connected.len(), 1);
        assert_eq!(report.disconnected.len(), 1);
        assert_eq!(report.disconnected[0].pubkey_bytes(), client_key);
        assert_eq!(driver.inbound.len(), 0);
        assert!(
            !driver
                .connections
                .values()
                .any(|connection| connection.peer == client_key)
        );
        assert!(!driver.active.contains_key(&client_key));
        assert!(!driver.inputs.contains_key(&client_key));
        assert!(!driver.queues.contains_key(&client_key));
        context.inner.handle_frame(client_peer, frame).await;
        assert_eq!(context.peer_subscription_count().unwrap(), 1);
        let received = context.delivery_snapshot().req_frames_received;
        crate::client_transport::process_wire_report(&context.inner, &mut driver, report).await;
        assert_eq!(context.peer_subscription_count().unwrap(), 0);
        assert_eq!(context.delivery_snapshot().req_frames_received, received);

        if byte == 132 {
            let id = configured_tcp
                .connect(provider_peer, now_ms())
                .await
                .unwrap();
            receive_before_drive(&mut driver).await;
            timeout(Duration::from_secs(5), configured_tcp.receive(now_ms()))
                .await
                .unwrap()
                .unwrap();
            driver.receive().await.unwrap();
            assert_eq!(configured_tcp.state(id), Some(State::Established));
        }
        assert!(driver.active.contains_key(&configured_key));
        assert!(driver.selected_peers.contains_key(&configured_key));
        drop(tcp);
        client.shutdown().await.unwrap();
    }
    drop(configured_tcp);
    drop(driver);
    context.shutdown().await;
    isolated.shutdown().await.unwrap();
    configured.shutdown().await.unwrap();
    provider.shutdown().await.unwrap();
}

#[tokio::test]
async fn unselected_peer_syn_is_rejected_before_tcp_admission() {
    let remote = endpoint(124, Vec::new()).await;
    let local = endpoint(
        125,
        vec![PeerConfig::new(
            remote.npub(),
            "udp",
            remote.bound_udp_listen_addrs().await.unwrap()[0].to_string(),
        )],
    )
    .await;
    let options = || WireTcpOptions {
        frame_capacity: 1024,
        peer_capacity: 1,
        inbound_peer_capacity: 0,
        queue_records_per_peer: 4,
        queue_bytes_per_peer: 4096,
        drive_io_bytes: 4096,
        drive_frames: 4,
    };
    let mut sender = WireTcpDriver::bind(local.clone(), options(), 124)
        .await
        .unwrap();
    let mut receiver = WireTcpDriver::bind(remote.clone(), options(), 125)
        .await
        .unwrap();
    let remote_peer = remote.identity();
    sender
        .select_peers(HashMap::from([(remote_peer.pubkey_bytes(), remote_peer)]))
        .await;
    sender.connect_peer(remote_peer, now_ms()).await.unwrap();
    let report = timeout(Duration::from_secs(5), async {
        loop {
            tokio::select! {
                report = receiver.receive() => break report.unwrap(),
                () = tokio::time::sleep(Duration::from_millis(10)) => {
                    sender.poll(now_ms()).await.unwrap();
                }
            }
        }
    })
    .await
    .expect("unselected peer sends an authenticated TCP SYN");
    let retained = connection_count(&receiver);
    drop(sender);
    drop(receiver);
    local.shutdown().await.unwrap();
    remote.shutdown().await.unwrap();
    assert!(report.tcp_datagrams > 0);
    assert_eq!(report.rejected_tcp_datagrams, report.tcp_datagrams);
    assert_eq!(retained, 0);
    assert_eq!(report.frames.len(), 0);
}

#[tokio::test]
async fn established_send_batch_flushes_without_a_sender_poll_and_counts_first_command() {
    let mut fixture = Fixture::new(4096, 4096).await;
    let first = fixture.send(0);
    for value in 1..4 {
        fixture.tx.try_send(fixture.send(value)).unwrap();
    }
    fixture.turn(Some(first)).await;
    assert_eq!(
        fixture.rx.len(),
        2,
        "first selected command consumes one batch slot"
    );
    let flushed = fixture.sender.queues.is_empty();
    if !flushed {
        fixture.close().await;
        panic!("ready bytes must leave application queue in this turn");
    }
    assert_eq!(fixture.receive(2).await, vec![vec![0; 4], vec![1; 4]]);
    fixture.turn(None).await;
    assert_eq!(fixture.receive(2).await, vec![vec![2; 4], vec![3; 4]]);
    // Report handling also queues directly (new-connection REQs and WANT retries).
    fixture
        .sender
        .queue_frame(fixture.peer, b"report reply")
        .unwrap();
    fixture.turn(None).await;
    assert_eq!(fixture.receive(1).await, vec![b"report reply".to_vec()]);
    fixture.close().await;
}

#[tokio::test]
async fn ready_output_preserves_byte_budget_and_stops_on_tcp_backpressure() {
    let mut fixture = Fixture::new(8, 64).await;
    for value in 0..2 {
        fixture
            .sender
            .queue_frame(fixture.peer, &[value; 4])
            .unwrap();
    }
    // An errored drive may have consumed an unknown amount before returning.
    // The transport loop conservatively exhausts its post-handler allowance.
    finish_ready_turn(
        &fixture.context.inner,
        &mut fixture.sender,
        &mut fixture.rx,
        &mut fixture.links,
        None,
        usize::MAX,
    )
    .await;
    let peer_key = fixture.peer.pubkey_bytes();
    assert_eq!(fixture.sender.queues[&peer_key].bytes, 16);
    let written = fixture.sender.flush_queues(now_ms(), 0).await.unwrap();
    assert_eq!(written, 8);
    // A receive report and its response flush share one byte budget.
    finish_ready_turn(
        &fixture.context.inner,
        &mut fixture.sender,
        &mut fixture.rx,
        &mut fixture.links,
        None,
        written,
    )
    .await;
    assert_eq!(fixture.sender.queues[&peer_key].bytes, 8);
    fixture.turn(None).await;
    assert!(fixture.sender.queues.is_empty());
    // Withhold sender receive/poll, hence its TCP ACK processing. Fill the
    // 64-byte send window with eight 8-byte records, then leave two queued.
    for value in 2..10 {
        fixture.tx.try_send(fixture.send(value)).unwrap();
        fixture.turn(None).await;
    }
    let pending = fixture.sender.queues[&peer_key].bytes;
    assert_eq!(pending, 16);
    fixture.turn(None).await;
    assert_eq!(
        fixture.sender.queues[&peer_key].bytes,
        pending,
        "zero-byte acceptance returns without draining or spinning"
    );
    // Processing the peer's ACKs is a real readiness wake, and permits progress
    // without a sender timer poll. The receiver alone drains its bounded reads.
    for _ in 0..8 {
        fixture.receiver.poll(now_ms()).await.unwrap();
        let _ = timeout(Duration::from_millis(10), fixture.receiver.receive()).await;
    }
    timeout(Duration::from_secs(2), async {
        while fixture
            .sender
            .queues
            .get(&peer_key)
            .is_some_and(|queue| queue.bytes == pending)
        {
            fixture.sender.receive().await.unwrap();
        }
    })
    .await
    .expect("ACK-driven ready IO resumes the queued write");
    fixture.close().await;
}

#[tokio::test]
async fn coalesced_records_preserve_partial_write_boundaries() {
    let mut fixture = Fixture::new(11, 64).await;
    let peer_key = fixture.peer.pubkey_bytes();
    for value in 0..3 {
        fixture
            .sender
            .queue_frame(fixture.peer, &[value; 4])
            .unwrap();
    }
    assert_eq!(fixture.sender.flush_queues(now_ms(), 0).await.unwrap(), 11);
    let queue = &fixture.sender.queues[&peer_key];
    assert_eq!(queue.bytes, 13);
    assert_eq!(queue.records.front().unwrap().offset, 3);
    assert_eq!(fixture.receive(1).await, vec![vec![0; 4]]);

    assert_eq!(fixture.sender.flush_queues(now_ms(), 0).await.unwrap(), 11);
    let queue = &fixture.sender.queues[&peer_key];
    assert_eq!(queue.bytes, 2);
    assert_eq!(queue.records.front().unwrap().offset, 6);
    assert_eq!(fixture.receive(1).await, vec![vec![1; 4]]);

    assert_eq!(fixture.sender.flush_queues(now_ms(), 0).await.unwrap(), 2);
    assert!(fixture.sender.queues.is_empty());
    assert_eq!(fixture.receive(1).await, vec![vec![2; 4]]);
    fixture.close().await;
}

#[tokio::test]
async fn bounded_input_keeps_draining_without_new_datagrams_or_periodic_polls() {
    for (bytes, frames) in [(4096, 1), (3, 8)] {
        let mut fixture = Fixture::new(4096, 4096).await;
        fixture.receiver.options.drive_io_bytes = bytes;
        fixture.receiver.options.drive_frames = frames;
        let expected = (0..4).map(|n| vec![n; 4]).collect::<Vec<_>>();
        for frame in &expected {
            fixture.sender.queue_frame(fixture.peer, frame).unwrap();
        }
        fixture.sender.flush_queues(now_ms(), 0).await.unwrap();
        // Consume every carrier datagram before reading any stream bytes. No
        // further input is available to rescue a stranded decoder or TCP buffer.
        let mut payload_bytes = 0;
        let mut payload_datagrams = 0;
        let driver = &mut fixture.receiver;
        timeout(Duration::from_secs(5), async {
            while payload_bytes < 32 {
                driver
                    .tcp
                    .receive_report_filtered_datagrams(now_ms(), |peer, bytes| {
                        let admitted = driver.inbound.admit(
                            peer,
                            bytes,
                            &driver.selected_peers,
                            &driver.options,
                            Instant::now(),
                        );
                        if admitted {
                            let segment = fips_tcp::wire::Segment::decode(bytes).unwrap();
                            payload_bytes += segment.payload.len();
                            payload_datagrams += usize::from(!segment.payload.is_empty());
                        }
                        admitted
                    })
                    .await
                    .unwrap();
            }
        })
        .await
        .expect("all framed bytes arrive, allowing pending handshake ACKs");
        assert_eq!(payload_bytes, 32);
        assert_eq!(
            payload_datagrams, 1,
            "queued records share one TCP datagram"
        );
        let mut delivered = Vec::new();
        let mut report = fixture.receiver.drive_ready(now_ms()).await.unwrap();
        for _ in 0..32 {
            delivered.extend(report.frames.into_iter().map(|(_, frame)| frame));
            if fixture.receiver.next_poll_at(now_ms()).is_none() {
                break;
            }
            let now = now_ms();
            assert_eq!(fixture.receiver.next_poll_at(now), Some(now));
            report = fixture.receiver.poll(now).await.unwrap();
        }
        assert_eq!(delivered, expected);
        assert_eq!(fixture.receiver.next_poll_at(now_ms()), None);
        fixture.close().await;
    }
}

#[tokio::test]
async fn bounded_output_continues_then_sleeps_on_a_full_tcp_send_buffer() {
    let mut fixture = Fixture::new(8, 16).await;
    for value in 0..2 {
        fixture
            .sender
            .queue_frame(fixture.peer, &[value; 4])
            .unwrap();
    }
    assert_eq!(fixture.sender.flush_queues(now_ms(), 0).await.unwrap(), 8);
    let now = now_ms();
    assert_eq!(fixture.sender.next_poll_at(now), Some(now));
    assert_eq!(fixture.sender.poll(now).await.unwrap().written_bytes, 8);
    assert!(fixture.sender.queues.is_empty());
    fixture.sender.queue_frame(fixture.peer, &[2; 4]).unwrap();
    let report = fixture.sender.poll(now_ms()).await.unwrap();
    assert_eq!(report.written_bytes, 0);
    assert_eq!(fixture.sender.queues[&fixture.peer.pubkey_bytes()].bytes, 8);
    let now = now_ms();
    assert!(
        fixture.sender.next_poll_at(now).unwrap() > now,
        "full TCP buffer must wait for ACK or its existing retry deadline"
    );
    fixture.close().await;
}

#[tokio::test]
async fn peer_sync_restores_fast_retry_after_a_healthy_idle_connection() {
    let mut fixture = Fixture::new(4096, 4096).await;
    let peer = fixture.peer;
    let peer_key = peer.pubkey_bytes();
    let old = Instant::now()
        .checked_sub(Duration::from_secs(31))
        .expect("represent stable connection history");
    let (_, retry) = fixture.sender.selected_peers.get_mut(&peer_key).unwrap();
    for _ in 0..6 {
        retry.failed(old);
    }
    retry.connected(old);
    fixture.sender.connect_peer(peer, now_ms()).await.unwrap();
    let now = Instant::now();
    let (_, retry) = fixture.sender.selected_peers.get_mut(&peer_key).unwrap();
    retry.failed(now);
    assert_eq!(retry.next_retry_at(), Some(now + SERVICE_RETRY_INTERVAL));
    fixture.close().await;
}

#[tokio::test]
async fn ready_command_batch_preserves_send_cooldown_order() {
    let mut fixture = Fixture::new(4096, 4096).await;
    fixture.links.insert(
        fixture.peer.pubkey_bytes(),
        (fixture.peer, crate::PeerLinkEpoch::Direct(1)),
    );
    fixture
        .tx
        .try_send(TransportCommand::Cooldown { peer: fixture.peer })
        .unwrap();
    fixture.turn(Some(fixture.send(1))).await;
    assert!(fixture.sender.queues.is_empty());
    assert!(fixture.sender.active.is_empty());
    assert!(fixture.links.is_empty());
    let errors = fixture
        .context
        .inner
        .transport_errors
        .load(crate::Ordering::Relaxed);
    fixture.turn(Some(fixture.send(2))).await;
    assert_eq!(
        fixture
            .context
            .inner
            .transport_errors
            .load(crate::Ordering::Relaxed),
        errors + 1
    );
    assert!(
        fixture.sender.queues.is_empty(),
        "send after deselection stays rejected"
    );
    fixture.close().await;
}

#[tokio::test]
async fn ready_batches_deliver_repeated_bursts_without_timer_polls() {
    let mut fixture = Fixture::new(4096, 4096).await;
    for batch in 0..32_u8 {
        let first = fixture.send(batch * 2);
        fixture.tx.try_send(fixture.send(batch * 2 + 1)).unwrap();
        fixture.turn(Some(first)).await;
        assert!(fixture.sender.queues.is_empty());
        assert_eq!(
            fixture.receive(2).await,
            vec![vec![batch * 2; 4], vec![batch * 2 + 1; 4]]
        );
    }
    assert_eq!(
        fixture
            .context
            .inner
            .transport_errors
            .load(crate::Ordering::Relaxed),
        0
    );
    fixture.close().await;
}

#[tokio::test]
async fn discovered_inbound_peer_keeps_its_pending_reply_when_selected() {
    let remote = endpoint(148, Vec::new()).await;
    let local = endpoint(
        149,
        vec![PeerConfig::new(
            remote.npub(),
            "udp",
            remote.bound_udp_listen_addrs().await.unwrap()[0].to_string(),
        )],
    )
    .await;
    let options = || WireTcpOptions {
        frame_capacity: 1024,
        peer_capacity: 2,
        inbound_peer_capacity: 1,
        queue_records_per_peer: 4,
        queue_bytes_per_peer: 4096,
        drive_io_bytes: 4096,
        drive_frames: 4,
    };
    let mut sender = WireTcpDriver::bind(local.clone(), options(), 148)
        .await
        .unwrap();
    let mut receiver = WireTcpDriver::bind(remote.clone(), options(), 149)
        .await
        .unwrap();
    let remote_peer = remote.identity();
    let local_peer = local.identity();
    sender
        .select_peers(HashMap::from([(remote_peer.pubkey_bytes(), remote_peer)]))
        .await;
    timeout(Duration::from_secs(5), async {
        loop {
            sender.connect_peer(remote_peer, now_ms()).await.unwrap();
            sender.poll(now_ms()).await.unwrap();
            receiver.poll(now_ms()).await.unwrap();
            if sender.active.contains_key(&remote_peer.pubkey_bytes())
                && receiver.active.contains_key(&local_peer.pubkey_bytes())
            {
                break;
            }
            tokio::select! {
                r = sender.receive() => { r.unwrap(); }
                r = receiver.receive() => { r.unwrap(); }
                () = tokio::time::sleep(Duration::from_millis(1)) => {}
            }
        }
    })
    .await
    .expect("inbound peer establishes its request stream");
    receiver
        .queue_frame(local_peer, b"pending historical reply")
        .unwrap();
    receiver
        .select_peers(HashMap::from([(local_peer.pubkey_bytes(), local_peer)]))
        .await;
    // Selection may add local subscriptions, but a reply already owed to this
    // authenticated peer must survive discovery of its advertised service.
    receiver.connect_peer(local_peer, now_ms()).await.unwrap();
    let delivered = timeout(Duration::from_secs(2), async {
        loop {
            sender.poll(now_ms()).await.unwrap();
            receiver.poll(now_ms()).await.unwrap();
            tokio::select! {
                r = sender.receive() => {
                    if r.unwrap().frames.iter().any(|(_, frame)| frame == b"pending historical reply") { break; }
                }
                r = receiver.receive() => { r.unwrap(); }
                () = tokio::time::sleep(Duration::from_millis(1)) => {}
            }
        }
    }).await;
    drop(sender);
    drop(receiver);
    local.shutdown().await.unwrap();
    remote.shutdown().await.unwrap();
    assert!(
        delivered.is_ok(),
        "discovering a peer must preserve its queued history reply"
    );
}
