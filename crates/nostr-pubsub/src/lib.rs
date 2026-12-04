//! Minimal in-process pubsub primitives for Nostr event routing.

use std::{
    collections::{HashMap, VecDeque},
    fmt,
    io::{self, Write},
    str::FromStr,
};

use async_trait::async_trait;
use nostr::Event;
pub use nostr::filter::MatchEventOptions;
pub use nostr::{ClientMessage, EventId, Filter, PublicKey, RelayMessage, SubscriptionId};

mod inv_want;
mod live_routes;
mod memory;
mod mesh;
mod pagination;
mod relay_lists;
mod retained;
#[cfg(feature = "file-store")]
mod file_store;
mod router;
mod routes;
mod subscriptions;
mod wire;

#[cfg(feature = "file-store")]
pub use file_store::FileEventBus;
pub use inv_want::*;
pub use live_routes::*;
pub use memory::*;
pub use mesh::*;
pub use pagination::*;
pub use relay_lists::*;
pub use retained::*;
pub use router::*;
pub use routes::*;
pub use subscriptions::*;
pub use wire::*;
pub const CAP_HASHTREE_FETCH: &str = "hashtree.fetch";

pub type Result<T> = std::result::Result<T, PubsubError>;

#[derive(Debug)]
pub enum PubsubError {
    Validation(String),
    Storage(String),
}

impl fmt::Display for PubsubError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Validation(message) => write!(f, "validation failed: {message}"),
            Self::Storage(message) => write!(f, "storage failed: {message}"),
        }
    }
}

impl std::error::Error for PubsubError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedEvent {
    event: Event,
}

impl VerifiedEvent {
    pub fn as_event(&self) -> &Event {
        &self.event
    }

    #[must_use]
    pub fn into_event(self) -> Event {
        self.event
    }
}

impl TryFrom<Event> for VerifiedEvent {
    type Error = PubsubError;

    fn try_from(event: Event) -> Result<Self> {
        event
            .verify()
            .map_err(|error| PubsubError::Validation(format!("invalid Nostr event: {error}")))?;
        Ok(Self { event })
    }
}

const VERIFICATION_CACHE_CAPACITY: usize = 512;

/// Reuse successful signature checks when an event arrives through several sources.
///
/// Only event IDs and signatures are retained, with a fixed entry bound. Every
/// cache hit still recomputes the event ID from its author and complete payload.
#[derive(Default)]
pub struct EventVerificationCache {
    signatures: HashMap<EventId, [u8; 64]>,
    order: VecDeque<EventId>,
}

impl EventVerificationCache {
    pub fn verify(&mut self, event: Event) -> Result<VerifiedEvent> {
        let signature = event.sig.serialize();
        if self.signatures.get(&event.id) == Some(&signature) {
            // An ID supplied by a relay is not proof of the event body. Bind
            // the cached signature to the recomputed ID, which also covers
            // the author, before constructing a verified event.
            if !event.verify_id() {
                return Err(PubsubError::Validation(
                    "invalid Nostr event ID".to_string(),
                ));
            }
            return Ok(VerifiedEvent { event });
        }
        let verified = VerifiedEvent::try_from(event)?;
        let id = verified.as_event().id;
        if !self.signatures.contains_key(&id) {
            if self.order.len() == VERIFICATION_CACHE_CAPACITY
                && let Some(oldest) = self.order.pop_front()
            {
                self.signatures.remove(&oldest);
            }
            self.order.push_back(id);
        }
        self.signatures.insert(id, signature);
        Ok(verified)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SourceId(pub String);

impl SourceId {
    #[must_use]
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EventSourceKind {
    LocalIndex,
    Peer,
    FipsEndpoint,
    Relay,
}

impl EventSourceKind {
    #[must_use]
    pub fn default_priority(self) -> i32 {
        match self {
            Self::LocalIndex => SOURCE_PRIORITY_LOCAL_INDEX,
            Self::FipsEndpoint => SOURCE_PRIORITY_FIPS_ENDPOINT,
            Self::Peer => SOURCE_PRIORITY_PEER,
            Self::Relay => SOURCE_PRIORITY_RELAY,
        }
    }
}

pub const SOURCE_PRIORITY_LOCAL_INDEX: i32 = 300;
pub const SOURCE_PRIORITY_FIPS_ENDPOINT: i32 = 200;
pub const SOURCE_PRIORITY_PEER: i32 = 100;
pub const SOURCE_PRIORITY_RELAY: i32 = -100;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct EventSource {
    pub id: SourceId,
    pub kind: EventSourceKind,
    pub url: Option<String>,
}

impl EventSource {
    #[must_use]
    pub fn local_index(id: impl Into<String>) -> Self {
        Self {
            id: SourceId::new(id),
            kind: EventSourceKind::LocalIndex,
            url: None,
        }
    }

    #[must_use]
    pub fn peer(id: impl Into<String>) -> Self {
        Self {
            id: SourceId::new(id),
            kind: EventSourceKind::Peer,
            url: None,
        }
    }

    #[must_use]
    pub fn fips_endpoint(id: impl Into<String>) -> Self {
        Self {
            id: SourceId::new(id),
            kind: EventSourceKind::FipsEndpoint,
            url: None,
        }
    }

    #[must_use]
    pub fn relay(url: impl Into<String>) -> Self {
        let url = url.into();
        Self {
            id: SourceId::new(url.clone()),
            kind: EventSourceKind::Relay,
            url: Some(url),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyDecision {
    Allow { priority: i32 },
    Throttle { priority: i32, reason: String },
    Drop { reason: String },
}

impl PolicyDecision {
    #[must_use]
    pub fn allow_with_priority(priority: i32) -> Self {
        Self::Allow { priority }
    }

    pub fn throttle(priority: i32, reason: impl Into<String>) -> Self {
        Self::Throttle {
            priority,
            reason: reason.into(),
        }
    }

    pub fn drop(reason: impl Into<String>) -> Self {
        Self::Drop {
            reason: reason.into(),
        }
    }
}

pub struct EventPolicyContext<'a> {
    pub event: &'a VerifiedEvent,
    pub source: &'a EventSource,
}

pub struct SourcePolicyContext<'a> {
    pub candidate: &'a SourceCandidate,
    pub author_pubkey: Option<&'a str>,
    pub capabilities: &'a [String],
}

#[expect(
    clippy::double_must_use,
    reason = "async_trait adds must_use to boxed futures"
)]
#[async_trait]
pub trait PubsubPolicy: Send + Sync {
    async fn check_event(&self, context: EventPolicyContext<'_>) -> Result<PolicyDecision>;
    async fn check_source(&self, context: SourcePolicyContext<'_>) -> Result<PolicyDecision>;
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SourceHealth {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceCandidate {
    pub source: EventSource,
    pub priority: i32,
    pub reason: Option<String>,
    pub freshness_hint: Option<u64>,
    pub health: SourceHealth,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishReport {
    pub accepted: bool,
    pub priority: i32,
    pub reason: Option<String>,
}

#[derive(Debug, Clone)]
pub struct QueryEvent {
    pub event: VerifiedEvent,
    pub source: EventSource,
    pub priority: i32,
}

#[derive(Debug, Clone, Default)]
pub struct QueryReport {
    pub events: Vec<QueryEvent>,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct QueryOptions {
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventRetentionPolicy {
    pub filters: Vec<Filter>,
    pub max_events: usize,
}

impl EventRetentionPolicy {
    #[must_use]
    pub fn new(max_events: usize, filters: Vec<Filter>) -> Self {
        Self {
            filters,
            max_events,
        }
    }

    #[must_use]
    pub fn accepts(&self, event: &VerifiedEvent) -> bool {
        self.accepts_event(event.as_event())
    }

    #[must_use]
    pub fn accepts_event(&self, event: &Event) -> bool {
        self.max_events > 0 && filters_match(&self.filters, event)
    }
}

#[expect(
    clippy::double_must_use,
    reason = "async_trait adds must_use to boxed futures"
)]
#[async_trait]
pub trait EventBus: Send + Sync {
    async fn publish(&self, event: VerifiedEvent, source: EventSource) -> Result<PublishReport>;
    async fn query(&self, filters: Vec<Filter>, options: QueryOptions) -> Result<QueryReport>;
}

/// The explicitly selected provider class for a pubsub consumer.
///
/// Provider construction belongs to the application. `Router` means the
/// application explicitly composed multiple backends; no mode falls back or
/// opens a socket implicitly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PubsubProviderMode {
    LocalOnly,
    DirectRelay,
    Router,
}

impl PubsubProviderMode {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LocalOnly => "local-only",
            Self::DirectRelay => "direct-relay",
            Self::Router => "router",
        }
    }
}

impl fmt::Display for PubsubProviderMode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for PubsubProviderMode {
    type Err = PubsubError;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "local-only" => Ok(Self::LocalOnly),
            "direct-relay" => Ok(Self::DirectRelay),
            "router" => Ok(Self::Router),
            _ => Err(PubsubError::Validation(format!(
                "unknown pubsub provider mode {value:?}; expected local-only, direct-relay, or router"
            ))),
        }
    }
}

/// A selected pubsub provider presented to transport-blind consumers.
pub trait PubsubProvider: EventBus {
    fn mode(&self) -> PubsubProviderMode;
}

pub const DEFAULT_INV_WANT_HOP_LIMIT: u8 = 16;
fn report_parts(decision: &PolicyDecision) -> (bool, i32, Option<String>) {
    match decision {
        PolicyDecision::Allow { priority } => (true, *priority, None),
        PolicyDecision::Throttle { priority, reason } => (true, *priority, Some(reason.clone())),
        PolicyDecision::Drop { reason } => (false, 0, Some(reason.clone())),
    }
}

pub(crate) fn json_encoded_len<T: serde::Serialize + ?Sized>(
    value: &T,
) -> std::result::Result<usize, serde_json::Error> {
    #[derive(Default)]
    struct ByteCounter(usize);

    impl Write for ByteCounter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0 = self.0.saturating_add(buf.len());
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let mut counter = ByteCounter::default();
    serde_json::to_writer(&mut counter, value)?;
    Ok(counter.0)
}

fn filters_match(filters: &[Filter], event: &Event) -> bool {
    filters.is_empty() || subscription_filters_match(filters, event)
}

fn subscription_filters_match(filters: &[Filter], event: &Event) -> bool {
    !filters.is_empty()
        && filters
            .iter()
            .any(|filter| filter_matches_event(filter, event))
}

#[must_use]
pub fn filter_matches_event(filter: &Filter, event: &Event) -> bool {
    if !filter.match_event(event, MatchEventOptions::new().tags(false).nip50(false)) {
        return false;
    }
    if let Some(query) = filter.search.as_deref()
        && !query.is_empty()
        && !event
            .content
            .to_ascii_lowercase()
            .contains(&query.to_ascii_lowercase())
    {
        return false;
    }
    if filter.generic_tags.is_empty() {
        return true;
    }
    if event.tags.is_empty() {
        return false;
    }
    let indexes = event.tags.indexes();
    filter.generic_tags.iter().all(|(tag_name, wanted)| {
        indexes.get(tag_name).is_some_and(|present| {
            if present.len() < wanted.len() {
                present.iter().any(|value| wanted.contains(value))
            } else {
                wanted.iter().any(|value| present.contains(value))
            }
        })
    })
}

#[cfg(test)]
mod tests;
