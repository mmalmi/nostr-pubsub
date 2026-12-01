use std::sync::Arc;

use async_trait::async_trait;
use nostr::{Event, EventBuilder, Filter, Keys, Kind, Tag, Timestamp};
use nostr_pubsub::{
    EventBus, EventPolicyContext, EventRetentionPolicy, EventSource, HistoryCursor,
    InMemoryEventBus, InvWantAction, InvWantMesh, InvWantMeshOptions, InvWantWireMessage, MeshPeer,
    NostrPubsubRouter, PolicyDecision, PubsubPeerSubscriptionStore, PubsubPolicy,
    PubsubSubscriptionLimits, QueryEvent, QueryOptions, Result, RetainedEvents,
    RouterPublishSource, SourceId, SourcePolicyContext, SourceRoute, VerifiedEvent,
    filter_matches_event,
};

fn signed_note(keys: &Keys, content: &str, created_at: u64) -> Event {
    EventBuilder::text_note(content)
        .custom_created_at(Timestamp::from(created_at))
        .sign_with_keys(keys)
        .expect("sign note")
}

#[tokio::test]
async fn empty_search_filter_does_not_panic_or_poison_memory_bus() {
    let keys = Keys::generate();
    let event = signed_note(&keys, "hello world", 1_700_000_000);
    let empty_search = Filter::new().search("");
    assert!(filter_matches_event(&empty_search, &event));

    let case_search = Filter::new().search("HELLO");
    assert!(filter_matches_event(&case_search, &event));
    assert!(!filter_matches_event(&Filter::new().search("missing"), &event));

    let bus = InMemoryEventBus::new();
    let verified = VerifiedEvent::try_from(event.clone()).expect("verify");
    let source = EventSource::local_index("test");
    bus.publish(verified.clone(), source.clone())
        .await
        .expect("publish");

    let report = bus
        .query(vec![empty_search.clone()], QueryOptions::default())
        .await
        .expect("query with empty search must not poison lock");
    assert_eq!(report.events.len(), 1);

    let mut cursor = HistoryCursor::new(
        source.id.clone(),
        empty_search,
        Timestamp::from(1_800_000_000),
        100,
    )
    .expect("cursor");
    let page = cursor.begin_page().expect("begin page");
    assert!(cursor.observe(
        page.token,
        &QueryEvent {
            event: verified,
            source,
            priority: 0,
        },
    ));
}

#[test]
fn inv_want_mesh_per_provider_claims_prevent_metadata_squatting_and_honest_framing() {
    let keys = Keys::generate();
    let mut publisher = InvWantMesh::new(InvWantMeshOptions::default());
    let mut victim = InvWantMesh::new(InvWantMeshOptions::default());
    let peers = [MeshPeer::new("attacker"), MeshPeer::new("honest")];

    // Run 3 distinct events so peer behavior reaches MIN_PEER_BEHAVIOR_SAMPLES (3).
    for idx in 0..3u64 {
        let event = signed_note(&keys, &format!("authentic payload {idx}"), 1_700_000_010 + idx);
        let event_id = event.id.to_hex();
        let real_inv = publisher
            .publish(event.clone(), &[MeshPeer::new("victim")], 1 + idx * 100)
            .expect("publish")
            .into_iter()
            .find_map(|action| match action {
                InvWantAction::Send { message, .. } => Some(message),
                InvWantAction::Deliver { .. } => None,
            })
            .expect("inventory message");
        let InvWantWireMessage::Inventory {
            event_kind,
            payload_bytes,
            ..
        } = real_inv.clone()
        else {
            panic!("expected Inventory");
        };

        // Attacker squats event_id first with forged kind and payload size.
        let forged_inv = InvWantWireMessage::Inventory {
            event_id: event_id.clone(),
            event_kind: event_kind.saturating_add(9),
            payload_bytes: payload_bytes.saturating_add(1234),
            hop_limit: 4,
        };
        let first = victim
            .receive("attacker", forged_inv, &peers, 10 + idx * 100)
            .expect("accept attacker inv");
        assert!(matches!(
            first.as_slice(),
            [InvWantAction::Send {
                peer_id,
                message: InvWantWireMessage::Want { .. }
            }] if peer_id == "attacker"
        ));

        // Honest peer announces accurate metadata; must be kept alongside attacker.
        victim
            .receive("honest", real_inv, &peers, 11 + idx * 100)
            .expect("accept honest inv");

        // Honest peer delivers the authentic frame despite attacker squatting first.
        let delivered = victim
            .receive(
                "honest",
                InvWantWireMessage::Frame {
                    event_id: event_id.clone(),
                    event: Box::new(event),
                },
                &peers,
                12 + idx * 100,
            )
            .expect("honest frame succeeds despite attacker's forged claim");
        assert!(delivered.iter().any(|action| matches!(
            action,
            InvWantAction::Deliver { event, .. } if event.id.to_hex() == event_id
        )));
    }

    assert!(
        victim.peer_behavior_score("honest").is_some_and(|score| score > 0),
        "honest peer must be rewarded, not framed"
    );
    assert!(
        victim.peer_behavior_score("attacker").is_some_and(|score| score < 0),
        "lying attacker must be penalized"
    );
}

#[test]
fn inv_want_mesh_blocks_reputation_farming_and_preserves_remaining_hop_limit() {
    let keys = Keys::generate();
    let event = signed_note(&keys, "hop limited", 1_700_000_020);
    let event_id = event.id.to_hex();
    let mut publisher = InvWantMesh::new(InvWantMeshOptions {
        max_hops: 1,
        ..InvWantMeshOptions::default()
    });
    let mut receiver = InvWantMesh::new(InvWantMeshOptions::default());

    let inv = publisher
        .publish(event, &[MeshPeer::new("receiver")], 1)
        .expect("publish")
        .into_iter()
        .find_map(|action| match action {
            InvWantAction::Send { message, .. } => Some(message),
            InvWantAction::Deliver { .. } => None,
        })
        .expect("inv");

    let want = receiver
        .receive("publisher", inv.clone(), &[MeshPeer::new("publisher")], 2)
        .expect("receive inv")
        .into_iter()
        .find_map(|action| match action {
            InvWantAction::Send { message, .. } => Some(message),
            InvWantAction::Deliver { .. } => None,
        })
        .expect("want");
    let frame = publisher
        .receive("receiver", want, &[MeshPeer::new("receiver")], 3)
        .expect("answer want")
        .into_iter()
        .find_map(|action| match action {
            InvWantAction::Send { message, .. } => Some(message),
            InvWantAction::Deliver { .. } => None,
        })
        .expect("frame");

    receiver
        .receive("publisher", frame.clone(), &[MeshPeer::new("downstream")], 4)
        .expect("first delivery");

    // Repeated INV and Frame for an already-delivered event must not farm score.
    for step in 0..5u64 {
        assert_eq!(
            receiver
                .receive(
                    "publisher",
                    inv.clone(),
                    &[MeshPeer::new("downstream")],
                    5 + step * 2,
                )
                .expect("dup inv"),
            Vec::new()
        );
        assert_eq!(
            receiver
                .receive(
                    "publisher",
                    frame.clone(),
                    &[MeshPeer::new("downstream")],
                    6 + step * 2,
                )
                .expect("dup frame"),
            Vec::new()
        );
    }
    assert_eq!(
        receiver.peer_behavior_score("publisher"),
        None,
        "duplicate deliveries must not inflate sample count or score"
    );

    // Event arrived with hop_limit=1 -> remaining_hop_limit=0, so replaying to a
    // newly connected peer must not re-advertise it with reset max_hops.
    let replayed = receiver.replay_cached_to_peer("late-peer", 20);
    assert!(
        !replayed.iter().any(|action| matches!(
            action,
            InvWantAction::Send {
                message: InvWantWireMessage::Inventory { event_id: id, .. },
                ..
            } if id == &event_id
        )),
        "hop-exhausted event must not be re-advertised to late peers"
    );
}

#[test]
fn retained_events_handles_three_element_d_tags_all_expirations_and_atomic_insert() {
    let keys = Keys::generate();
    let policy = EventRetentionPolicy {
        max_events: 1,
        filters: vec![Filter::new().kind(Kind::Custom(30_000))],
    };
    let mut retained = RetainedEvents::new(policy).expect("retained");

    let first = VerifiedEvent::try_from(
        EventBuilder::new(Kind::Custom(30_000), "old")
            .tags([Tag::parse(["d", "slot"]).expect("d tag")])
            .custom_created_at(Timestamp::from(100))
            .sign_with_keys(&keys)
            .expect("sign"),
    )
    .expect("verify");
    assert!(retained.insert(first, 150));

    // 3-element ["d", "slot", "extra"] shares coordinate (30000, pubkey, "slot").
    let replacement = VerifiedEvent::try_from(
        EventBuilder::new(Kind::Custom(30_000), "new")
            .tags([Tag::parse(["d", "slot", "extra"]).expect("3-elem d tag")])
            .custom_created_at(Timestamp::from(200))
            .sign_with_keys(&keys)
            .expect("sign"),
    )
    .expect("verify");
    assert!(retained.insert(replacement.clone(), 250));
    assert_eq!(retained.snapshot(250).len(), 1);
    assert_eq!(retained.snapshot(250)[0].id, replacement.as_event().id);

    // Multiple expiration tags: if ANY expiration tag is in the past, treat as expired.
    let multi_exp = VerifiedEvent::try_from(
        EventBuilder::new(Kind::Custom(30_000), "sneaky")
            .tags([
                Tag::parse(["d", "other"]).expect("d"),
                Tag::parse(["expiration", "9999999999"]).expect("far future"),
                Tag::parse(["expiration", "10"]).expect("expired"),
            ])
            .custom_created_at(Timestamp::from(300))
            .sign_with_keys(&keys)
            .expect("sign"),
    )
    .expect("verify");
    assert!(!retained.insert(multi_exp, 250));
    assert_eq!(retained.snapshot(250).len(), 1);
    assert_eq!(retained.snapshot(250)[0].id, replacement.as_event().id);

    // Rejected older insert at max_events=1 must NOT evict the existing winner.
    let older_unrelated = VerifiedEvent::try_from(
        EventBuilder::new(Kind::Custom(30_000), "older")
            .tags([Tag::parse(["d", "unrelated"]).expect("d")])
            .custom_created_at(Timestamp::from(50))
            .sign_with_keys(&keys)
            .expect("sign"),
    )
    .expect("verify");
    assert!(!retained.insert(older_unrelated, 250));
    assert_eq!(retained.snapshot(250).len(), 1);
    assert_eq!(retained.snapshot(250)[0].id, replacement.as_event().id);
}

struct DropKindPolicy {
    blocked_kind: Kind,
    expected_author: String,
}

#[async_trait]
impl PubsubPolicy for DropKindPolicy {
    async fn check_source(&self, context: SourcePolicyContext<'_>) -> Result<PolicyDecision> {
        assert_eq!(context.author_pubkey, Some(self.expected_author.as_str()));
        Ok(PolicyDecision::allow_with_priority(0))
    }

    async fn check_event(&self, context: EventPolicyContext<'_>) -> Result<PolicyDecision> {
        if context.event.as_event().kind == self.blocked_kind {
            Ok(PolicyDecision::drop("blocked kind"))
        } else {
            Ok(PolicyDecision::allow_with_priority(0))
        }
    }
}

#[tokio::test]
async fn router_publish_enforces_event_policy_and_passes_author_pubkey() {
    let keys = Keys::generate();
    let bus = Arc::new(InMemoryEventBus::new());
    let router = NostrPubsubRouter::new(Arc::new(DropKindPolicy {
        blocked_kind: Kind::Custom(42),
        expected_author: keys.public_key().to_hex(),
    }))
    .with_publish_source(RouterPublishSource::new(
        SourceRoute::local_index("bus"),
        bus.clone(),
    ));

    let dropped = VerifiedEvent::try_from(
        EventBuilder::new(Kind::Custom(42), "blocked")
            .sign_with_keys(&keys)
            .expect("sign"),
    )
    .expect("verify");
    let report = router
        .publish(dropped, EventSource::local_index("caller"))
        .await
        .expect("publish dropped");
    assert!(!report.accepted);
    assert_eq!(
        bus.query(vec![Filter::new()], QueryOptions::default())
            .await
            .expect("query")
            .events
            .len(),
        0
    );

    let allowed = VerifiedEvent::try_from(signed_note(&keys, "ok", 1_700_000_050)).expect("verify");
    let report = router
        .publish(allowed, EventSource::local_index("caller"))
        .await
        .expect("publish allowed");
    assert!(report.accepted);
}

#[test]
fn subscription_store_enforces_subscription_id_and_req_byte_caps() {
    let mut store = PubsubPeerSubscriptionStore::new(PubsubSubscriptionLimits::default());
    assert!(
        store
            .upsert_filters(SourceId::new("peer-a"), "a".repeat(257), vec![Filter::new()])
            .is_err()
    );

    let huge_filter = Filter::new().search("x".repeat(70_000));
    assert!(
        store
            .upsert_filters(SourceId::new("peer-a"), "sub-1", vec![huge_filter])
            .is_err()
    );
}
