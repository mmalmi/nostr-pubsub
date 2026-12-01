use nostr_pubsub_reconcile::{Filter, Limits, Record, Session};
use sha2::{Digest, Sha256};

fn record(timestamp: u64, id: u64) -> Record {
    let bytes = Sha256::digest(id.to_be_bytes()).into();
    Record {
        timestamp,
        id: bytes,
    }
}

#[test]
fn initiator_emits_each_local_item_at_most_once_across_repeated_id_list_rounds() {
    let local = vec![record(1, 1), record(2, 2), record(3, 3), record(50, 4)];
    let mut initiator = Session::new(
        local,
        Filter {
            since: 0,
            until: 200,
        },
        Limits::default(),
    )
    .expect("session");
    let _initial = initiator.initiate().expect("initiate");

    // Range 1: [0..10) IdList([]) covering records 1, 2, 3.
    // Range 2: [10..inf) mismatched Fingerprint keeping the session open for round 2.
    let mut frame = vec![0x61u8, 0x0b, 0x00, 0x02, 0x00, 0x00, 0x00, 0x01];
    frame.extend_from_slice(&[0xffu8; 16]);

    let first = initiator.reconcile(&frame).expect("first round");
    assert_eq!(first.have.len(), 3);
    assert!(first.next.is_some());

    let second = initiator.reconcile(&frame).expect("second round");
    assert_eq!(
        second.have,
        Vec::<[u8; 32]>::new(),
        "repeated empty IdList must not re-emit already reported local items"
    );
}
