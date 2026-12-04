use super::ScopedSeenIds;

const PEER_A: [u8; 32] = [1; 32];
const PEER_B: [u8; 32] = [2; 32];
const PEER_C: [u8; 32] = [3; 32];
const PEER_KEEP: [u8; 32] = [4; 32];
const PEER_CLEAR: [u8; 32] = [5; 32];

fn assert_bounded(seen: &ScopedSeenIds) {
    assert!(seen.total <= seen.max_total);
    assert_eq!(
        seen.total,
        seen.scopes
            .values()
            .map(|window| window.ids.len())
            .sum::<usize>()
    );
    assert!(
        seen.global_order.len() <= 2 * seen.max_total,
        "{} queued records for {} live IDs",
        seen.global_order.len(),
        seen.total
    );
    for window in seen.scopes.values() {
        assert!(window.ids.len() <= seen.max_per_scope);
        assert!(
            window.order.len() <= seen.max_per_scope,
            "{} scope records for {} live IDs",
            window.order.len(),
            window.ids.len()
        );
    }
}

#[test]
fn observations_are_bounded_and_scoped_by_authenticated_peer() {
    let mut seen = ScopedSeenIds::new(2, 3);
    assert!(seen.observe(PEER_A, "sub", "one"));
    assert!(!seen.observe(PEER_A, "sub", "one"));
    assert!(seen.observe(PEER_B, "sub", "one"));
    assert!(seen.observe(PEER_A, "sub", "two"));
    assert!(seen.observe(PEER_A, "sub", "three"));
    assert!(seen.observe(PEER_A, "sub", "one"));

    seen.clear_peer(PEER_A);
    assert!(seen.observe(PEER_A, "sub", "three"));
    assert!(!seen.observe(PEER_B, "sub", "one"));
    seen.clear_subscription("sub");
    assert!(seen.observe(PEER_B, "sub", "one"));
}

#[test]
fn matched_observations_expire_with_the_existing_bounded_window() {
    let mut seen = ScopedSeenIds::new(1, 2);
    assert!(seen.observe_with_match(PEER_A, "old", "answer", true).first);
    assert!(
        seen.observe_with_match(PEER_A, "old", "answer", false)
            .previously_matched
    );
    assert!(
        !seen
            .observe_with_match(PEER_B, "old", "answer", false)
            .previously_matched
    );
    assert!(
        !seen
            .observe_with_match(PEER_A, "new", "answer", false)
            .previously_matched
    );
    // The oldest matched observation has been evicted, with no separate grace cache.
    assert!(
        !seen
            .observe_with_match(PEER_A, "old", "answer", false)
            .previously_matched
    );
    assert_bounded(&seen);
    assert!(
        seen.observe_with_match(PEER_A, "fresh", "answer", true)
            .first
    );
    seen.clear_peer(PEER_A);
    assert!(
        !seen
            .observe_with_match(PEER_A, "fresh", "answer", false)
            .previously_matched
    );
    assert_bounded(&seen);
}

#[test]
fn single_scope_churn_bounds_bookkeeping_and_keeps_recent_ids() {
    let mut seen = ScopedSeenIds::new(2, 4);
    for i in 0..10_000 {
        assert!(seen.observe(PEER_A, "sub", &i.to_string()));
    }
    assert_eq!(seen.total, 2);
    assert_bounded(&seen);
    assert!(!seen.observe(PEER_A, "sub", "9998"));
    assert!(!seen.observe(PEER_A, "sub", "9999"));
    assert!(seen.observe(PEER_A, "sub", "9997"));
    assert!(seen.observe(PEER_A, "sub", "9998"));
}

#[test]
fn global_eviction_bounds_each_scope_queue() {
    let mut seen = ScopedSeenIds::new(2, 3);
    for i in 0..10_000 {
        assert!(seen.observe(PEER_A, "sub", &i.to_string()));
        assert!(seen.observe(PEER_B, "sub", &i.to_string()));
    }
    assert_eq!(seen.total, 3);
    assert_bounded(&seen);
    assert!(!seen.observe(PEER_A, "sub", "9999"));
    assert!(!seen.observe(PEER_B, "sub", "9998"));
    assert!(!seen.observe(PEER_B, "sub", "9999"));
    assert!(seen.observe(PEER_A, "sub", "9998"));
    assert!(seen.observe(PEER_B, "sub", "9998"));
}

#[test]
fn anchored_scope_does_not_pin_stale_records_from_churning_scope() {
    let mut seen = ScopedSeenIds::new(2, 3);
    assert!(seen.observe(PEER_A, "sub", "first"));
    for i in 0..10_000 {
        assert!(seen.observe(PEER_B, "sub", &i.to_string()));
    }
    assert_bounded(&seen);
    assert!(!seen.observe(PEER_A, "sub", "first"));
    assert!(!seen.observe(PEER_B, "sub", "9998"));
    assert!(!seen.observe(PEER_B, "sub", "9999"));
    assert!(seen.observe(PEER_C, "sub", "new"));
    // Compaction must preserve FIFO: the anchored ID is still the oldest.
    assert!(!seen.observe(PEER_B, "sub", "9998"));
    assert!(seen.observe(PEER_A, "sub", "first"));
}

#[test]
fn clearing_peer_releases_its_records_without_clearing_other_peers() {
    let mut seen = ScopedSeenIds::new(2, 6);
    assert!(seen.observe(PEER_KEEP, "sub-a", "id"));
    for _ in 0..10_000 {
        assert!(seen.observe(PEER_CLEAR, "sub-a", "id"));
        assert!(seen.observe(PEER_CLEAR, "sub-b", "id"));
        seen.clear_peer(PEER_CLEAR);
    }
    assert_bounded(&seen);
    assert_eq!(seen.total, 1);
    assert!(!seen.observe(PEER_KEEP, "sub-a", "id"));
    assert!(seen.observe(PEER_CLEAR, "sub-a", "id"));
    seen.clear_peer(PEER_CLEAR);
    seen.clear_peer(PEER_KEEP);
    assert!(seen.scopes.is_empty());
    assert!(seen.global_order.is_empty());
    assert_eq!(seen.total, 0);
}

#[test]
fn clearing_subscription_releases_its_records_without_clearing_other_epochs() {
    let mut seen = ScopedSeenIds::new(2, 6);
    assert!(seen.observe(PEER_A, "keep", "id"));
    for _ in 0..10_000 {
        assert!(seen.observe(PEER_A, "clear", "id"));
        assert!(seen.observe(PEER_B, "clear", "id"));
        seen.clear_subscription("clear");
    }
    assert_bounded(&seen);
    assert_eq!(seen.total, 1);
    assert!(!seen.observe(PEER_A, "keep", "id"));
    assert!(seen.observe(PEER_A, "clear", "id"));
    seen.clear_subscription("clear");
    seen.clear_subscription("keep");
    assert!(seen.scopes.is_empty());
    assert!(seen.global_order.is_empty());
    assert_eq!(seen.total, 0);
}

#[test]
fn reused_id_keeps_its_new_generation_and_fifo_position() {
    let mut seen = ScopedSeenIds::new(1, 2);
    assert!(seen.observe(PEER_A, "sub", "reused"));
    assert!(seen.observe(PEER_A, "sub", "replacement"));
    assert!(seen.observe(PEER_B, "sub", "older"));
    assert!(seen.observe(PEER_A, "sub", "reused"));
    assert!(seen.observe(PEER_C, "sub", "newest"));
    assert_bounded(&seen);
    // The stale first generation must not evict the newer observation.
    assert!(!seen.observe(PEER_A, "sub", "reused"));
    assert!(!seen.observe(PEER_C, "sub", "newest"));
    assert!(seen.observe(PEER_B, "sub", "older"));
    assert!(seen.observe(PEER_A, "sub", "reused"));
}
