use super::*;
use fips_core::discovery::local::LocalInstanceCapability;
use std::sync::RwLock;

#[derive(Default)]
struct MutablePeerPolicy(RwLock<HashMap<String, Option<i32>>>);

impl MeshPeerPolicy for MutablePeerPolicy {
    fn select_mesh_peer(&self, peer_id: &str) -> Result<Option<nostr_pubsub::MeshPeer>> {
        Ok(match self.0.read().unwrap().get(peer_id) {
            Some(Some(score)) => Some(nostr_pubsub::MeshPeer::observed(peer_id, *score)),
            Some(None) => None,
            None => Some(nostr_pubsub::MeshPeer::new(peer_id)),
        })
    }
}

async fn wait_for_local_service(
    endpoint: &FipsEndpoint,
    npub: &str,
    capability: &LocalInstanceCapability,
    expected: bool,
) {
    timeout(Duration::from_secs(20), async {
        loop {
            let advertised = endpoint
                .local_instance_advertisements()
                .unwrap()
                .iter()
                .any(|advert| advert.npub == npub && advert.capabilities.contains(capability));
            if advertised == expected {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("local service advertisement should converge");
}

async fn reject_inexact_local_services(
    provider: &FipsEndpoint,
    receiver: &FipsEndpoint,
    client: &FipsPubsubClient,
) {
    for capability in [
        LocalInstanceCapability::service("other.service/1", FIPS_NOSTR_PUBSUB_SERVICE_PORT),
        LocalInstanceCapability::service(
            FIPS_NOSTR_PUBSUB_CAPABILITY,
            FIPS_NOSTR_PUBSUB_SERVICE_PORT + 1,
        ),
    ] {
        let service = provider
            .register_service_receiver_with_capability(capability.clone())
            .await
            .unwrap();
        wait_for_local_service(receiver, provider.npub(), &capability, true).await;
        assert!(
            client
                .inner
                .connected_peer_links()
                .await
                .unwrap()
                .is_empty(),
            "self and providers without the exact service must not be selected, even over a direct link"
        );
        drop(service);
        wait_for_local_service(receiver, provider.npub(), &capability, false).await;
    }
}

async fn assert_transport_selection(
    receiver: &Arc<FipsEndpoint>,
    options: FipsPubsubClientOptions,
    provider: PeerIdentity,
) {
    let tcp_only = FipsPubsubClient::start_for_transport(receiver.clone(), options.clone(), "tcp")
        .await
        .unwrap();
    assert!(
        tcp_only
            .inner
            .connected_peer_links()
            .await
            .unwrap()
            .is_empty()
    );
    tcp_only.shutdown().await;
    wait_for_local_capability(receiver, false).await;
    let excludes_udp = FipsPubsubClient::start_excluding_peer_transports(
        receiver.clone(),
        options.clone(),
        ["udp"],
    )
    .await
    .unwrap();
    assert!(
        excludes_udp
            .inner
            .connected_peer_links()
            .await
            .unwrap()
            .is_empty()
    );
    excludes_udp.shutdown().await;
    wait_for_local_capability(receiver, false).await;
    let udp_only = FipsPubsubClient::start_for_transport(receiver.clone(), options, "udp")
        .await
        .unwrap();
    routed::wait_for_selected_peers(&udp_only, &[provider]).await;
    udp_only.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_service_selection_respects_capabilities_policy_capacity_and_restart() {
    use super::routed::{
        local_endpoint, private_rendezvous_addr, wait_for_local_link, wait_for_selected_peers,
    };

    let addr = private_rendezvous_addr();
    let provider = local_endpoint(addr, [94; 32]).await;
    let receiver = local_endpoint(addr, [95; 32]).await;
    wait_for_local_link(&receiver, provider.npub()).await;
    let policy = Arc::new(MutablePeerPolicy::default());
    let options = FipsPubsubClientOptions {
        max_connected_peers: 1,
        fanout: 1,
        ..Default::default()
    };
    let client = FipsPubsubClient::start_with_policies(
        receiver.clone(),
        options.clone(),
        FipsPubsubClientPolicies {
            peers: Some(policy.clone()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    wait_for_local_capability(&receiver, true).await;
    reject_inexact_local_services(&provider, &receiver, &client).await;
    let capability = LocalInstanceCapability::service(
        FIPS_NOSTR_PUBSUB_CAPABILITY,
        FIPS_NOSTR_PUBSUB_SERVICE_PORT,
    );
    let service = provider
        .register_service_receiver_with_capability(capability.clone())
        .await
        .unwrap();
    let first = wait_for_selected_peers(&client, &[provider.identity()]).await;
    policy
        .0
        .write()
        .unwrap()
        .insert(provider.pubkey_hex(), None);
    wait_for_selected_peers(&client, &[]).await;
    policy.0.write().unwrap().remove(&provider.pubkey_hex());
    wait_for_selected_peers(&client, &[provider.identity()]).await;

    // Explicit routes retain priority over discovery, and a provider known by
    // all three routes still occupies exactly one slot.
    client.set_routed_peers(vec![provider.identity()]).unwrap();
    let selected = wait_for_selected_peers(&client, &[provider.identity()]).await;
    assert_eq!(selected[0].link_id, crate::PeerLinkEpoch::Routed);
    let explicit = Identity::from_secret_bytes(&[96; 32])
        .unwrap()
        .peer_identity();
    client.set_routed_peers(vec![explicit]).unwrap();
    wait_for_selected_peers(&client, &[explicit]).await;
    client.set_routed_peers(Vec::new()).unwrap();
    wait_for_selected_peers(&client, &[provider.identity()]).await;

    drop(service);
    wait_for_local_service(&receiver, provider.npub(), &capability, false).await;
    wait_for_selected_peers(&client, &[]).await;
    assert!(
        receiver
            .peers()
            .await
            .unwrap()
            .iter()
            .any(|peer| peer.connected && peer.identity == provider.identity()),
        "withdrawal must remove pubsub state without removing the application link"
    );
    provider.shutdown().await.unwrap();
    let restarted = local_endpoint(addr, [94; 32]).await;
    assert_eq!(restarted.identity(), provider.identity());
    let service = restarted
        .register_service_receiver_with_capability(capability)
        .await
        .unwrap();
    wait_for_local_link(&receiver, restarted.npub()).await;
    let selected = wait_for_selected_peers(&client, &[restarted.identity()]).await;
    assert_ne!(
        first[0].link_id, selected[0].link_id,
        "a new provider process must reset its service stream"
    );
    client.shutdown().await;
    wait_for_local_capability(&receiver, false).await;

    assert_transport_selection(&receiver, options, restarted.identity()).await;
    drop(service);
    receiver.shutdown().await.unwrap();
    restarted.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_service_indirect_selection_does_not_bypass_transport_exclusions() {
    let addr = routed::private_rendezvous_addr();
    let anchor = routed::local_endpoint(addr, [97; 32]).await;
    let provider = routed::local_endpoint(addr, [98; 32]).await;
    let receiver = routed::local_endpoint(addr, [99; 32]).await;
    let capability = LocalInstanceCapability::service(
        FIPS_NOSTR_PUBSUB_CAPABILITY,
        FIPS_NOSTR_PUBSUB_SERVICE_PORT,
    );
    let service = provider
        .register_service_receiver_with_capability(capability.clone())
        .await
        .unwrap();
    wait_for_local_service(&receiver, provider.npub(), &capability, true).await;
    // Even when the first physical hop is allowed, the endpoint does not
    // expose every transport along an indirect route.
    let client = FipsPubsubClient::start_excluding_peer_transports(
        receiver.clone(),
        FipsPubsubClientOptions::default(),
        ["nostr"],
    )
    .await
    .unwrap();
    assert!(
        client
            .inner
            .connected_peer_links()
            .await
            .unwrap()
            .iter()
            .all(|peer| peer.identity.pubkey_bytes() != provider.pubkey_bytes())
    );
    client.shutdown().await;
    drop(service);
    for endpoint in [receiver, provider, anchor] {
        endpoint.shutdown().await.unwrap();
    }
}

#[test]
fn high_level_peer_selection_keeps_unknown_capacity_and_bounds_fanout() {
    let policy = MutablePeerPolicy(RwLock::new(HashMap::from([
        ("best".into(), Some(100)),
        ("second".into(), Some(90)),
        ("blocked".into(), None),
    ])));
    let selected = crate::client_peers::select_policy_peers(
        &policy,
        ["blocked", "second", "unknown", "best", "best"].map(str::to_owned),
        2,
        1,
        None,
    )
    .unwrap();
    assert_eq!(selected, ["best", "unknown"]);
    assert_eq!(
        crate::client_peers::select_policy_peers(&policy, ["best".to_owned()], 0, 1, None)
            .unwrap()
            .len(),
        0
    );
}

#[test]
fn high_level_peer_selection_cannot_substitute_an_authenticated_identity() {
    struct Substitute;
    impl MeshPeerPolicy for Substitute {
        fn select_mesh_peer(&self, _: &str) -> Result<Option<nostr_pubsub::MeshPeer>> {
            Ok(Some(nostr_pubsub::MeshPeer::observed(
                "different-identity",
                100,
            )))
        }
    }
    let event_id = EventId::from_hex(&"01".repeat(32)).unwrap();
    for live_event in [None, Some((&event_id, "local-peer"))] {
        assert_eq!(
            crate::client_peers::select_policy_peers(
                &Substitute,
                ["authenticated-identity".to_owned()],
                1,
                0,
                live_event,
            )
            .unwrap(),
            ["authenticated-identity"]
        );
    }
}

#[test]
fn policy_live_fanout_rotates_equal_quality_without_changing_connection_selection() {
    let peers = (0..32)
        .map(|index| format!("peer-{index:02}"))
        .collect::<Vec<_>>();
    let policy = MutablePeerPolicy(RwLock::new(
        peers.iter().map(|peer| (peer.clone(), Some(80))).collect(),
    ));
    let select = |ids: Vec<String>, live_event: Option<(&EventId, &str)>| {
        crate::client_peers::select_policy_peers(&policy, ids, 4, 1, live_event).unwrap()
    };
    let connections = select(peers.clone(), None);
    assert_eq!(connections, peers[..4]);
    let mut reached = HashSet::new();
    let mut local_selection_differs = false;
    for index in 0..128 {
        let event_id = EventId::from_hex(&format!("{index:064x}")).unwrap();
        let context = Some((&event_id, "local-peer"));
        let selected = select(peers.clone(), context);
        assert_eq!(selected.len(), 4);
        let mut shuffled = peers.iter().rev().cloned().collect::<Vec<_>>();
        shuffled.extend(peers.iter().cloned());
        assert_eq!(selected, select(shuffled, context));
        local_selection_differs |=
            selected != select(peers.clone(), Some((&event_id, "another-local-peer")));
        reached.extend(selected);
        assert_eq!(select(peers.clone(), None), connections);
    }
    assert_eq!(
        reached.len(),
        peers.len(),
        "live traffic must reach beyond one fixed subset"
    );
    assert!(
        local_selection_differs,
        "different forwarding nodes should not correlate their choices"
    );
}

#[test]
fn policy_live_fanout_preserves_quality_admission_and_unknown_exploration() {
    let policy = MutablePeerPolicy(RwLock::new(HashMap::from([
        ("best".into(), Some(100)),
        ("second".into(), Some(90)),
        ("poor".into(), Some(-10)),
        ("blocked".into(), None),
    ])));
    let peers = [
        "best",
        "second",
        "poor",
        "blocked",
        "unknown-a",
        "unknown-b",
    ];
    let mut unknowns = HashSet::new();
    for index in 0..32 {
        let event_id = EventId::from_hex(&format!("{index:064x}")).unwrap();
        let context = Some((&event_id, "local-peer"));
        let selected = crate::client_peers::select_policy_peers(
            &policy,
            peers.map(str::to_owned),
            2,
            1,
            context,
        )
        .unwrap();
        assert_eq!(selected.len(), 2);
        assert_eq!(selected[0], "best");
        assert!(selected[1].starts_with("unknown-"));
        unknowns.insert(selected[1].clone());
        assert_eq!(
            crate::client_peers::select_policy_peers(
                &policy,
                peers.map(str::to_owned),
                0,
                1,
                context,
            )
            .unwrap(),
            Vec::<String>::new()
        );
    }
    assert_eq!(
        unknowns.len(),
        2,
        "exploration must not freeze on one unknown peer"
    );
}

#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn policy_live_fanout_delivers_fresh_events_beyond_one_fixed_udp_peer_subset() {
    const LEAVES: usize = 6;
    const FANOUT: usize = 2;
    let hub_endpoint = routed::udp_endpoint([170; 32], Vec::new()).await;
    let hub_addr = hub_endpoint.bound_udp_listen_addrs().await.unwrap()[0].to_string();
    let hub = FipsPubsubClient::start_with_policies(
        hub_endpoint.clone(),
        FipsPubsubClientOptions {
            max_connected_peers: LEAVES,
            fanout: FANOUT,
            max_hops: 1,
            ..Default::default()
        },
        FipsPubsubClientPolicies {
            peers: Some(Arc::new(MutablePeerPolicy::default())),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let (sender, mut received) = mpsc::unbounded_channel();
    let mut leaves = Vec::new();
    let mut subscriptions = Vec::new();
    for secret in 171..177 {
        let endpoint = routed::udp_endpoint(
            [secret; 32],
            vec![PeerConfig::new(hub_endpoint.npub(), "udp", &hub_addr)],
        )
        .await;
        let client = FipsPubsubClient::start(
            endpoint.clone(),
            FipsPubsubClientOptions {
                max_connected_peers: 1,
                fanout: 1,
                max_hops: 1,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let sender = sender.clone();
        let recipient = endpoint.npub().to_owned();
        subscriptions.push(
            NostrEventSubscriber::subscribe(
                &client,
                // A reconnect must not replay history and mask live starvation.
                vec![Filter::new().kind(Kind::TextNote).limit(0)],
                Arc::new(move |event| {
                    sender.send((recipient.clone(), event)).unwrap();
                }),
            )
            .await
            .unwrap(),
        );
        leaves.push((endpoint, client));
    }
    drop(sender);
    let signer = Keys::new(nostr::SecretKey::from_slice(&[177; 32]).unwrap());
    let events = (0..32)
        .map(|index| {
            VerifiedEvent::try_from(
                EventBuilder::text_note(format!("policy live fairness {index}"))
                    .custom_created_at(Timestamp::from(1))
                    .sign_with_keys(&signer)
                    .unwrap(),
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    timeout(Duration::from_secs(10), async {
        loop {
            let interested = hub
                .inner
                .peer_subscriptions
                .lock()
                .unwrap()
                .interested_peers(&events[0])
                .len();
            if interested == LEAVES && hub.connected_peer_count().unwrap() == LEAVES {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("all live subscriptions settle before the first event exists in replay");

    let outcome = timeout(Duration::from_secs(15), async {
        let mut reached = HashSet::new();
        for event in events {
            assert!(
                hub.publish(event.clone(), EventSource::local_index("fairness-test"))
                    .await
                    .unwrap()
                    .accepted
            );
            let mut recipients = HashSet::new();
            for _ in 0..FANOUT {
                let (recipient, incoming) = received.recv().await.unwrap();
                assert_eq!(incoming.event, event);
                assert_eq!(
                    incoming.source,
                    EventSource::fips_endpoint(hub_endpoint.pubkey_hex())
                );
                assert!(recipients.insert(recipient));
            }
            reached.extend(recipients);
        }
        reached
    })
    .await;
    for subscription in subscriptions {
        subscription.close().await.unwrap();
    }
    for (_, client) in &leaves {
        client.shutdown_shared().await;
    }
    hub.shutdown().await;
    for (endpoint, _) in leaves {
        endpoint.shutdown().await.unwrap();
    }
    hub_endpoint.shutdown().await.unwrap();
    assert_eq!(
        outcome
            .expect("fresh inventories reach their selected UDP subscribers")
            .len(),
        LEAVES,
        "a stable peer policy must not starve every leaf outside the first fanout subset"
    );
}

#[test]
fn link_selection_preserves_rank_metadata_and_fresh_policy() {
    let best = Identity::from_secret_bytes(&[181; 32])
        .unwrap()
        .peer_identity();
    let second = Identity::from_secret_bytes(&[182; 32])
        .unwrap()
        .peer_identity();
    let blocked = Identity::from_secret_bytes(&[183; 32])
        .unwrap()
        .peer_identity();
    let unknown = Identity::from_secret_bytes(&[184; 32])
        .unwrap()
        .peer_identity();
    let policy = MutablePeerPolicy(RwLock::new(HashMap::from([
        (best.pubkey_hex(), Some(100)),
        (second.pubkey_hex(), Some(90)),
        (blocked.pubkey_hex(), None),
    ])));
    let select = |links: &[(PeerIdentity, u64)]| {
        crate::client_peers::select_links(
            Some(&policy),
            links
                .iter()
                .map(|(identity, link_id)| ConnectedPeerLink {
                    identity: *identity,
                    link_id: crate::PeerLinkEpoch::Direct(*link_id),
                })
                .collect(),
            2,
            1,
        )
        .unwrap()
        .into_iter()
        .map(|link| (link.identity, link.link_id))
        .collect::<Vec<_>>()
    };
    assert_eq!(
        select(&[
            (second, 2),
            (best, 1),
            (blocked, 4),
            (unknown, 3),
            (best, 5),
        ]),
        [
            (best, crate::PeerLinkEpoch::Direct(5)),
            (unknown, crate::PeerLinkEpoch::Direct(3))
        ]
    );

    policy.0.write().unwrap().insert(best.pubkey_hex(), None);
    assert_eq!(
        select(&[(best, 15), (unknown, 13), (second, 12)]),
        [
            (second, crate::PeerLinkEpoch::Direct(12)),
            (unknown, crate::PeerLinkEpoch::Direct(13))
        ]
    );
}

async fn policy_endpoints(network_id: &str) -> [Arc<FipsEndpoint>; 3] {
    let mut provider_secrets = [[82; 32], [83; 32]];
    provider_secrets
        .sort_by_key(|secret| Identity::from_secret_bytes(secret).unwrap().pubkey_bytes());
    let identities = [[81; 32], provider_secrets[1], provider_secrets[0]]
        .map(|secret| Identity::from_secret_bytes(&secret).unwrap());
    let receiver_endpoint = live_endpoint(
        network_id,
        "policy-receiver",
        [81; 32],
        [
            (identities[1].npub(), "policy-early"),
            (identities[2].npub(), "policy-late"),
        ],
    )
    .await;
    let early_endpoint = live_endpoint(
        network_id,
        "policy-early",
        provider_secrets[1],
        [(identities[0].npub(), "policy-receiver")],
    )
    .await;
    let late_endpoint = live_endpoint(
        network_id,
        "policy-late",
        provider_secrets[0],
        [(identities[0].npub(), "policy-receiver")],
    )
    .await;
    for peer in [&early_endpoint, &late_endpoint] {
        wait_for_connected_peer(&receiver_endpoint, peer.npub()).await;
    }
    [receiver_endpoint, early_endpoint, late_endpoint]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn high_level_peer_policy_replaces_revoked_peer_without_losing_subscription() {
    let network_id = format!("pubsub-policy-turnover-{}", std::process::id());
    register_sim_network(&network_id, SimNetwork::new(7378));
    let [receiver_endpoint, early_endpoint, late_endpoint] = policy_endpoints(&network_id).await;
    let policy = Arc::new(MutablePeerPolicy(RwLock::new(HashMap::from([
        (early_endpoint.pubkey_hex(), Some(100)),
        (late_endpoint.pubkey_hex(), Some(1)),
    ]))));
    let receiver = FipsPubsubClient::start_with_policies(
        receiver_endpoint.clone(),
        FipsPubsubClientOptions {
            max_connected_peers: 1,
            fanout: 1,
            ..Default::default()
        },
        FipsPubsubClientPolicies {
            peers: Some(policy.clone()),
            events: None,
            unknown_peer_reserve: 0,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        receiver.inner.connected_peer_links().await.unwrap()[0]
            .identity
            .pubkey_bytes(),
        early_endpoint.pubkey_bytes(),
        "configured quality must select the provider"
    );
    let early = start_sim_client(&early_endpoint, "policy-early").await;
    let late = start_sim_client(&late_endpoint, "policy-late").await;
    let mut deliveries = receiver
        .subscribe(vec![Filter::new().kind(Kind::TextNote)])
        .await
        .unwrap();
    wait_for_peer_subscription_count(&early, 2).await;
    policy
        .0
        .write()
        .unwrap()
        .insert(early_endpoint.pubkey_hex(), None);
    timeout(Duration::from_secs(5), async {
        loop {
            if receiver.inner.connected_peer_links().await.unwrap()[0]
                .identity
                .pubkey_bytes()
                == late_endpoint.pubkey_bytes()
                && late
                    .peer_subscription_snapshot()
                    .unwrap()
                    .subscription_count
                    >= 2
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("revocation must switch the existing client to the eligible peer");
    let event = VerifiedEvent::try_from(
        EventBuilder::text_note("policy replacement delivery")
            .sign_with_keys(&Keys::generate())
            .unwrap(),
    )
    .unwrap();
    late.publish(event.clone(), EventSource::local_index("policy-test"))
        .await
        .unwrap();
    assert_eq!(
        timeout(Duration::from_secs(5), deliveries.recv())
            .await
            .unwrap()
            .unwrap()
            .event,
        event
    );
    assert_eq!(
        receiver_endpoint
            .peers()
            .await
            .unwrap()
            .iter()
            .filter(|p| p.connected)
            .count(),
        2,
        "pubsub policy must preserve application-owned physical links"
    );
    drop(deliveries);
    receiver.shutdown().await;
    early.shutdown().await;
    late.shutdown().await;
    for endpoint in [receiver_endpoint, early_endpoint, late_endpoint] {
        endpoint.shutdown().await.unwrap();
    }
    unregister_sim_network(&network_id);
}
