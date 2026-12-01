use std::collections::BTreeSet;
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use nostr::{Keys, ToBech32};
use nostr_pubsub::{
    EventSource, PolicyDecision, PubsubPolicy, SourceCandidate, SourceHealth, SourcePolicyContext,
};
use nostr_pubsub_social_graph::{
    DEFAULT_PEER_RATING_SCOPE, GraphDistanceAction, PeerReputation, PeerReputationConfig,
    SocialGraphPolicy, SocialGraphPolicyConfig,
};
use nostr_social_graph::{Rating, SocialGraph};
use nostr_social_memory::RatingEventExt;

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[test]
fn cross_rater_uuid_collision_cannot_suppress_trusted_rating() {
    let root = Keys::generate();
    let trusted_a = Keys::generate();
    let trusted_b = Keys::generate();
    let subject = Keys::generate();
    let now = now_secs();

    let mut trusted_raters = BTreeSet::new();
    trusted_raters.insert(trusted_a.public_key().to_hex());
    trusted_raters.insert(trusted_b.public_key().to_hex());

    let (mut reputation, policy) = PeerReputation::new(
        &root.public_key().to_bech32().expect("root npub"),
        PeerReputationConfig {
            trusted_raters,
            ..PeerReputationConfig::default()
        },
    )
    .expect("peer reputation");

    // Both trusted raters reuse the exact same rating UUID string.
    let shared_id = "00000000-0000-4000-8000-000000000001";
    let mut positive = Rating::new(
        trusted_a.public_key().to_hex(),
        subject.public_key().to_hex(),
        100,
        0,
        100,
    );
    positive.id = shared_id.to_string();
    positive.scope = Some(DEFAULT_PEER_RATING_SCOPE.to_string());
    positive.created_at = now.saturating_sub(2);
    let positive_event = positive.to_event(&trusted_a).expect("sign positive");

    let mut negative = Rating::new(
        trusted_b.public_key().to_hex(),
        subject.public_key().to_hex(),
        0,
        0,
        100,
    );
    negative.id = shared_id.to_string();
    negative.scope = Some(DEFAULT_PEER_RATING_SCOPE.to_string());
    negative.created_at = now.saturating_sub(1);
    let negative_event = negative.to_event(&trusted_b).expect("sign negative");

    assert!(reputation.ingest_event(&positive_event).expect("ingest a"));
    assert!(reputation.ingest_event(&negative_event).expect("ingest b"));
    assert_eq!(reputation.snapshot().retained_ratings, 2);

    // If negative_event's colliding `rating.id` overwrote positive_event inside SocialGraph,
    // subject's aggregate score would become purely negative (rejected / None). With event_id
    // disambiguation, both ratings contribute and neutralize cleanly.
    let selection = policy
        .select_mesh_peer(&subject.public_key().to_bech32().expect("subject npub"))
        .expect("select peer");
    assert!(
        selection.is_some(),
        "colliding rating.id from another rater must not erase an earlier rater's rating"
    );
}

#[test]
fn unauthorized_rater_flood_does_not_trigger_rebuilds_and_invalid_threshold_rejected() {
    let root = Keys::generate();
    let root_npub = root.public_key().to_bech32().expect("root npub");

    for bad in [f64::NAN, f64::INFINITY, 0.0, -1.0] {
        let mut config = PeerReputationConfig::default();
        config.policy.overmute_threshold = bad;
        assert!(
            PeerReputation::new(&root_npub, config).is_err(),
            "threshold {bad} must be rejected"
        );
    }

    let (mut reputation, _policy) =
        PeerReputation::new(&root_npub, PeerReputationConfig::default()).expect("reputation");
    let before_rebuilds = reputation.snapshot().graph_rebuilds;

    let attacker = Keys::generate();
    let subject = Keys::generate();
    let now = now_secs();
    let mut rating = Rating::new(
        attacker.public_key().to_hex(),
        subject.public_key().to_hex(),
        100,
        0,
        100,
    );
    rating.scope = Some(DEFAULT_PEER_RATING_SCOPE.to_string());
    rating.created_at = now;
    let event = rating.to_event(&attacker).expect("sign");
    let _ = reputation.ingest_event(&event).expect("ingest");
    assert_eq!(reputation.snapshot().graph_rebuilds, before_rebuilds);
}

#[tokio::test]
async fn source_policy_normalizes_npub_and_uppercase_author_pubkey() {
    let root = Keys::generate();
    let other = Keys::generate();
    let root_npub = root.public_key().to_bech32().expect("npub");
    let root_upper = root.public_key().to_hex().to_uppercase();
    let other_npub = other.public_key().to_bech32().expect("other npub");
    let candidate = SourceCandidate {
        source: EventSource::relay("wss://relay.example"),
        priority: 0,
        reason: None,
        freshness_hint: None,
        health: SourceHealth::default(),
    };

    let strict = SocialGraphPolicyConfig {
        max_follow_distance: Some(0),
        outside_graph_action: GraphDistanceAction::Drop,
        ..SocialGraphPolicyConfig::default()
    };
    let strict_policy = SocialGraphPolicy::new(
        Arc::new(RwLock::new(SocialGraph::new(&root.public_key().to_hex()))),
        strict,
    );
    assert!(matches!(
        strict_policy
            .check_source(SourcePolicyContext {
                candidate: &candidate,
                author_pubkey: Some(&root_npub),
                capabilities: &[],
            })
            .await
            .expect("check root npub"),
        PolicyDecision::Allow { .. }
    ));
    assert!(matches!(
        strict_policy
            .check_source(SourcePolicyContext {
                candidate: &candidate,
                author_pubkey: Some(&root_upper),
                capabilities: &[],
            })
            .await
            .expect("check root upper"),
        PolicyDecision::Allow { .. }
    ));
    assert!(matches!(
        strict_policy
            .check_source(SourcePolicyContext {
                candidate: &candidate,
                author_pubkey: Some(&other_npub),
                capabilities: &[],
            })
            .await
            .expect("check unknown npub"),
        PolicyDecision::Drop { .. }
    ));

    // Sanitized NaN threshold must not panic or allow bypassing overmute checks.
    let nan_config = SocialGraphPolicyConfig {
        overmute_threshold: f64::NAN,
        ..SocialGraphPolicyConfig::default()
    };
    let nan_policy = SocialGraphPolicy::new(
        Arc::new(RwLock::new(SocialGraph::new(&root.public_key().to_hex()))),
        nan_config,
    );
    assert!(matches!(
        nan_policy
            .check_source(SourcePolicyContext {
                candidate: &candidate,
                author_pubkey: Some(&root_npub),
                capabilities: &[],
            })
            .await
            .expect("check sanitized nan"),
        PolicyDecision::Allow { .. }
    ));
}
