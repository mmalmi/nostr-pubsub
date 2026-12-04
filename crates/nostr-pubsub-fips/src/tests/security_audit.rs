use super::*;
use crate::pending_wants::{InventoryProvider, PendingInventory, PendingWants};
use crate::privacy_roles::ClientRole;

#[test]
fn receiver_role_blocks_group_roster_d_tag_and_dm_exports() {
    let author = Keys::generate();
    let role = ClientRole::Receiver(vec![author.public_key()]);

    let roster_by_d = VerifiedEvent::try_from(
        EventBuilder::new(Kind::Custom(37_368), "roster")
            .tags([Tag::parse(["d", "group_roster:team-1"]).expect("d tag")])
            .sign_with_keys(&author)
            .expect("sign"),
    )
    .expect("verify");
    assert!(!role.can_export(&roster_by_d));

    for dm_kind in [4u16, 13, 14] {
        let dm = VerifiedEvent::try_from(
            EventBuilder::new(Kind::Custom(dm_kind), "secret")
                .sign_with_keys(&author)
                .expect("sign"),
        )
        .expect("verify");
        assert!(
            !role.can_export(&dm),
            "DM kind {dm_kind} must never be exported by Receiver role"
        );
    }

    let public_note = VerifiedEvent::try_from(
        EventBuilder::text_note("public")
            .sign_with_keys(&author)
            .expect("sign"),
    )
    .expect("verify");
    assert!(role.can_export(&public_note));
}

#[test]
fn pending_wants_recovers_from_forged_first_provider_metadata() {
    let mut pending = PendingWants::new(16, 4);
    let attacker_peer = Identity::from_secret_bytes(&[191; 32])
        .unwrap()
        .peer_identity();
    let honest_peer = Identity::from_secret_bytes(&[192; 32])
        .unwrap()
        .peer_identity();
    let attacker = InventoryProvider {
        peer: attacker_peer,
        subscription_ids: vec!["sub-1".to_string()],
        event_kind: 999,
        payload_bytes: 9_999,
        hop_limit: 4,
        requested: true,
    };
    let honest = InventoryProvider {
        peer: honest_peer,
        subscription_ids: vec!["sub-1".to_string()],
        event_kind: 1,
        payload_bytes: 256,
        hop_limit: 3,
        requested: false,
    };
    assert!(pending.insert(
        "evt-1".to_string(),
        PendingInventory {
            selected: attacker,
            alternatives: std::collections::VecDeque::new(),
            requested_at_ms: 100,
            retry_count: 0,
        },
    ));
    assert!(!pending.insert(
        "evt-1".to_string(),
        PendingInventory {
            selected: honest,
            alternatives: std::collections::VecDeque::new(),
            requested_at_ms: 101,
            retry_count: 0,
        },
    ));

    // Retry rotates to honest peer and accepts honest peer's actual metadata.
    let retry = pending.retry_due(700, 500);
    assert_eq!(retry.retries.len(), 1);
    assert_eq!(retry.retries[0].1.peer, honest_peer);
    let matched = pending.take_matching("evt-1", honest_peer.pubkey_bytes(), "sub-1", 1, 256);
    assert_eq!(matched, Some(3));
}

#[tokio::test]
async fn stream_rejects_oversized_length_prefix_on_first_four_bytes() {
    let mut stream = FipsInvWantStream::new(FipsInvWantStreamOptions {
        max_record_bytes: 128,
        ..FipsInvWantStreamOptions::default()
    })
    .expect("stream");
    let oversized_header = 1024u32.to_be_bytes();
    assert!(
        stream
            .receive_bytes("peer-a", &oversized_header, std::iter::empty::<String>(), 1)
            .await
            .is_err(),
        "oversized length prefix must be rejected immediately on the 4-byte header"
    );
}
