use super::*;
use crate::pending_wants::{InventoryProvider, PendingInventory};
use crate::recent_events::RecentEvents;

#[test]
fn accepted_event_ids_outlive_full_payload_replay() {
    let mut recent = RecentEvents::new(1, 3);
    let events = (0..4)
        .map(|index| {
            VerifiedEvent::try_from(
                EventBuilder::text_note(format!("event {index}"))
                    .sign_with_keys(&Keys::generate())
                    .expect("sign event"),
            )
            .expect("verify event")
        })
        .collect::<Vec<_>>();
    for event in events.iter().take(3) {
        assert!(recent.insert(event.clone(), EventSource::local_index("test"), 1));
    }
    assert_eq!(recent.entries.len(), 1);
    assert!(recent.contains(&events[0].as_event().id.to_string()));
    assert_eq!(
        recent.event(&events[2].as_event().id.to_hex()),
        Some(&events[2])
    );
    assert!(recent.event(&events[0].as_event().id.to_hex()).is_none());
    assert!(recent.event("invalid event id").is_none());

    assert!(recent.insert(events[3].clone(), EventSource::local_index("test"), 1,));
    assert!(!recent.contains(&events[0].as_event().id.to_string()));
    assert!(recent.contains(&events[1].as_event().id.to_string()));
}

#[test]
fn only_explicit_local_retry_restores_payload_without_weakening_gossip_dedup() {
    let mut recent = RecentEvents::new(1, 3);
    let events = (0..4)
        .map(|i| super::routed::signed_note(&format!("retry {i}")))
        .collect::<Vec<_>>();
    let source = EventSource::local_index("outbox");
    for event in &events[..3] {
        assert!(recent.insert(event.clone(), source.clone(), 1));
    }
    assert!(!recent.insert(events[0].clone(), source.clone(), 1));
    assert!(recent.event(&events[0].as_event().id.to_string()).is_none());
    assert!(recent.insert_for_publish(events[0].clone(), source.clone(), 1));
    assert!(!recent.insert(events[0].clone(), source.clone(), 1));
    assert!(!recent.insert_for_publish(events[0].clone(), source.clone(), 1));
    assert!(recent.insert(events[3].clone(), source, 1));
    assert!(recent.contains(&events[0].as_event().id.to_string()));
    assert!(!recent.contains(&events[1].as_event().id.to_string()));
    assert_eq!(recent.entries.len(), 1);
    assert_eq!(recent.event_ids.len(), 3);
    assert_eq!(recent.event_id_order.len(), 3);
}

#[test]
fn pending_want_retries_with_backoff_then_expires() {
    let provider = InventoryProvider {
        peer: PeerIdentity::from_bytes(&Keys::generate().public_key().to_bytes()).unwrap(),
        subscription_ids: vec!["live".to_string()],
        event_kind: Kind::TextNote.as_u16(),
        payload_bytes: 128,
        hop_limit: 8,
        requested: true,
    };
    let mut pending = PendingWants::new(8, 8);
    assert!(pending.insert(
        "event-id".to_string(),
        PendingInventory {
            selected: provider.clone(),
            alternatives: std::collections::VecDeque::new(),
            requested_at_ms: 100,
            retry_count: 0,
        },
    ));

    assert_eq!(pending.retry_due(599, 500).retries.len(), 0);
    assert_eq!(
        pending.retry_due(600, 500).retries,
        vec![("event-id".to_string(), provider.clone())]
    );
    assert_eq!(pending.retry_due(1_599, 500).retries.len(), 0);
    assert_eq!(
        pending.retry_due(1_600, 500).retries,
        vec![("event-id".to_string(), provider.clone())]
    );
    for now_ms in [3_600, 7_600, 15_600] {
        assert_eq!(
            pending.retry_due(now_ms, 500).retries,
            vec![("event-id".to_string(), provider.clone())]
        );
    }
    assert_eq!(pending.retry_due(31_599, 500).retries.len(), 0);
    let expired = pending.retry_due(31_600, 500);
    assert_eq!(expired.retries.len(), 0);
    assert_eq!(expired.expired_event_count, 1);
    assert_eq!(expired.expired_providers, vec![provider]);
    assert_eq!(pending.retry_due(60_000, 500).retries.len(), 0);
}

fn test_peer(seed: u8) -> PeerIdentity {
    Identity::from_secret_bytes(&[seed; 32])
        .unwrap()
        .peer_identity()
}

#[test]
fn pending_want_accepts_each_requested_provider_after_retry_rotation() {
    let original = test_peer(201);
    let alternate = test_peer(202);
    let over_capacity = test_peer(203);
    for responding_peer in [original, alternate] {
        let mut pending = PendingWants::new(8, 1);
        for peer in [original, alternate, over_capacity] {
            pending.insert("event-id".to_string(), pending_inventory(peer));
        }
        assert!(
            pending
                .take_matching("event-id", alternate.pubkey_bytes(), "live", 1, 128)
                .is_none()
        );
        let retried = pending.retry_due(600, 500);
        assert_eq!(retried.retries[0].1.peer, alternate);
        assert!(
            pending
                .take_matching("event-id", over_capacity.pubkey_bytes(), "live", 1, 128)
                .is_none()
        );
        assert!(
            pending
                .take_matching("event-id", original.pubkey_bytes(), "other", 1, 128)
                .is_none()
        );
        assert!(
            pending
                .take_matching("event-id", original.pubkey_bytes(), "live", 2, 128)
                .is_none()
        );
        assert!(
            pending
                .take_matching("event-id", original.pubkey_bytes(), "live", 1, 129)
                .is_none()
        );
        assert!(
            pending
                .take_matching("event-id", responding_peer.pubkey_bytes(), "live", 1, 128)
                .is_some()
        );
        assert!(
            pending
                .take_matching("event-id", original.pubkey_bytes(), "live", 1, 128)
                .is_none()
        );
        assert!(pending.entries.is_empty());
        assert!(pending.order.is_empty());
    }
}

#[test]
fn pending_want_forgets_requested_evidence_when_peer_or_subscription_leaves() {
    let original_peer = test_peer(204);
    let alternate = test_peer(205);
    for remove_peer in [true, false] {
        let mut pending = PendingWants::new(8, 1);
        let mut original = pending_inventory(original_peer);
        original.selected.subscription_ids = vec!["old".to_string()];
        pending.insert("event-id".to_string(), original);
        pending.insert("event-id".to_string(), pending_inventory(alternate));
        pending.retry_due(600, 500);
        if remove_peer {
            pending.remove_peer(original_peer.pubkey_bytes());
        } else {
            pending.remove_subscription("old");
        }
        assert!(
            pending
                .take_matching("event-id", original_peer.pubkey_bytes(), "old", 1, 128)
                .is_none()
        );
        assert!(
            pending
                .take_matching("event-id", alternate.pubkey_bytes(), "live", 1, 128)
                .is_some()
        );
        assert!(pending.entries.is_empty());
        assert!(pending.order.is_empty());
    }
}

#[test]
fn pending_want_expiry_only_reports_providers_that_received_requests() {
    let mut pending = PendingWants::new(8, 6);
    let peers: Vec<PeerIdentity> = (0..7_u8).map(|index| test_peer(210 + index)).collect();
    for &peer in &peers {
        pending.insert("event-id".to_string(), pending_inventory(peer));
    }
    for now_ms in [600, 1_600, 3_600, 7_600, 15_600] {
        assert_eq!(pending.retry_due(now_ms, 500).retries.len(), 1);
    }
    let expired = pending.retry_due(31_600, 500);
    assert_eq!(expired.expired_event_count, 1);
    assert_eq!(expired.expired_providers.len(), 6);
    assert!(
        expired
            .expired_providers
            .iter()
            .all(|provider| provider.peer != peers[6])
    );
    assert!(pending.entries.is_empty());
    assert!(pending.order.is_empty());
}

fn pending_inventory(peer: PeerIdentity) -> PendingInventory {
    PendingInventory {
        selected: InventoryProvider {
            peer,
            subscription_ids: vec!["live".to_string()],
            event_kind: 1,
            payload_bytes: 128,
            hop_limit: 8,
            requested: true,
        },
        alternatives: std::collections::VecDeque::new(),
        requested_at_ms: 100,
        retry_count: 0,
    }
}
