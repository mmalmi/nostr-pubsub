//! Pubsub over authenticated peers on the `fips_core::FipsEndpoint` service API.

use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use fips_core::{FipsEndpoint, PeerIdentity};
use nostr::{JsonUtil, Kind};
use nostr_pubsub::{
    DEFAULT_INV_WANT_FANOUT, EventBus, EventId, EventPolicyContext, EventSource, Filter,
    FipsPubsubWireCodec, FipsPubsubWireMessage, MeshPeerPolicy, NostrEventHandler,
    NostrEventSubscriber, NostrEventSubscription, PolicyDecision, PublishReport, PubsubError,
    PubsubPeerInterest, PubsubPeerSubscriptionStore, PubsubPolicy, PubsubProvider,
    PubsubProviderMode, PubsubSubscriptionLimits, QueryEvent, QueryOptions, QueryReport, Result,
    SOURCE_PRIORITY_FIPS_ENDPOINT, SourceId, SubscriptionDeliveryStatus, SubscriptionId,
    VerifiedEvent,
};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::Instant;

mod anonymous_publication;
mod client_feeds;
mod client_inner;
mod client_publication;
mod client_received_event;
pub mod feed;
mod privacy_roles;
pub use anonymous_publication::{FipsAnonymousPublisher, FipsRemotePublication};
pub use privacy_roles::FipsDiscoveryScope;
mod client_lifecycle;
mod client_peers;
mod client_reputation;
mod client_transport;
pub mod lan;
mod local_delivery;
mod peerfinding;
mod pending_wants;
mod provider_behavior;
mod recent_events;
mod replay_source;
mod reputation;
mod seen_ids;
mod stats;
mod stream;
mod stream_tcp;
mod wire_tcp;
use client_inner::{ClientInner, ConnectedPeerLink};
use client_lifecycle::ClientTasks;
use client_peers::PeerLinkEpoch;
use client_transport::transport_loop;
pub use peerfinding::*;
use pending_wants::PendingWants;
use recent_events::RecentEvents;
pub use reputation::*;
pub use stats::*;
pub use stream::*;
pub use stream_tcp::*;
use wire_tcp::{WireTcpDriver, WireTcpOptions};

pub const FIPS_NOSTR_PUBSUB_SERVICE_PORT: u16 = 7368;
pub const FIPS_NOSTR_PUBSUB_CAPABILITY: &str = "nostr.pubsub/1";
pub const FIPS_NOSTR_PUBSUB_MAX_REPLAY_EVENTS: usize = 8;
pub const FIPS_NOSTR_PUBSUB_DEFAULT_MAX_HOPS: u8 = 4;
/// Event IDs retained without full signed payloads for accepted-event dedup.
pub const FIPS_NOSTR_PUBSUB_MAX_SEEN_EVENT_IDS: usize = 4_096;
/// Unaccepted IDs retained for one authenticated peer/subscription epoch.
pub const FIPS_NOSTR_PUBSUB_MAX_OBSERVED_IDS_PER_SCOPE: usize = 1_024;
/// Aggregate bound across all authenticated peer/subscription observations.
pub const FIPS_NOSTR_PUBSUB_MAX_OBSERVED_IDS: usize = 16_384;

/// Maximum encoded Nostr frame carried in one reliable TCP record.
pub const FIPS_NOSTR_PUBSUB_MAX_FRAME_BYTES: usize = u16::MAX as usize - 10;

const FIPS_PEER_ADVERT_REFRESH_INTERVAL: Duration = Duration::from_mins(30);

/// Resource limits and replay window for a FIPS pubsub client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FipsPubsubClientOptions {
    /// How long an [`EventBus::query`] waits for subscribed peer replies.
    pub query_timeout: Duration,
    /// Maximum encoded Nostr frame accepted from or sent to a peer.
    pub max_frame_bytes: usize,
    /// Maximum connected FIPS peers retained by the client. A larger endpoint
    /// mesh uses a stable bounded subset without disconnecting its other links.
    pub max_connected_peers: usize,
    /// Known pubsub service identities reachable through FIPS routing, even
    /// without a direct link. These take priority within `max_connected_peers`.
    /// Transport-restricted clients cannot use routed peers because a routed
    /// path's underlying transports are not exposed by the endpoint API.
    pub routed_peers: Vec<PeerIdentity>,
    /// Opt in to serving previously unknown authenticated routed clients.
    /// Zero (the default) only admits selected peers. Inbound clients share
    /// `max_connected_peers` and all queue/subscription limits. These slots are
    /// reserved from the outgoing peer roster; idle leases
    /// expire and never trigger outgoing connections or subscription replay.
    pub max_inbound_routed_peers: usize,
    /// Admit verified one-shot EVENT submissions and return a remote OK receipt.
    /// Requires bounded inbound slots; anonymous clients are never selected as providers.
    pub accept_anonymous_publications: bool,
    /// Maximum subscribed peers selected for one live inventory fanout.
    pub fanout: usize,
    /// Maximum simultaneous application streaming or query subscriptions.
    ///
    /// The client's internal FIPS peer-advert subscription is reserved in
    /// addition to this limit.
    pub max_active_subscriptions: usize,
    /// Maximum Nostr filters carried by one subscription.
    pub max_filters_per_subscription: usize,
    /// Maximum events retained for replay, in each subscription's channel, and
    /// in its pending FIFO. Exhausting both delivery bounds stops that wire
    /// subscription and reports [`SubscriptionDeliveryStatus::Lagged`].
    pub max_replay_events: usize,
    /// Maximum TCP records drained from FIPS in one receive turn.
    pub receive_batch_size: usize,
    /// Maximum live inventory propagation distance through the peer mesh.
    pub max_hops: u8,
}

impl Default for FipsPubsubClientOptions {
    fn default() -> Self {
        Self {
            query_timeout: Duration::from_millis(500),
            max_frame_bytes: FIPS_NOSTR_PUBSUB_MAX_FRAME_BYTES,
            max_connected_peers: 64,
            routed_peers: Vec::new(),
            max_inbound_routed_peers: 0,
            accept_anonymous_publications: false,
            fanout: DEFAULT_INV_WANT_FANOUT,
            max_active_subscriptions: 64,
            max_filters_per_subscription: 4,
            max_replay_events: FIPS_NOSTR_PUBSUB_MAX_REPLAY_EVENTS,
            receive_batch_size: 64,
            max_hops: FIPS_NOSTR_PUBSUB_DEFAULT_MAX_HOPS,
        }
    }
}

impl FipsPubsubClientOptions {
    fn outbound_peer_capacity(&self) -> usize {
        self.max_connected_peers
            .saturating_sub(self.max_inbound_routed_peers)
    }

    fn validate_peer_transport(&self, restricted: bool) -> Result<()> {
        self.validate()?;
        if self.max_inbound_routed_peers != 0 && restricted {
            return Err(invalid_option(
                "inbound routed peers require an unrestricted FIPS client",
            ));
        }
        Ok(())
    }

    fn subscription_limits(&self) -> PubsubSubscriptionLimits {
        PubsubSubscriptionLimits {
            max_peers: self.max_connected_peers,
            max_subscriptions_per_peer: self.max_active_subscriptions.saturating_add(1),
            max_filters_per_subscription: self.max_filters_per_subscription,
        }
    }

    fn wire_tcp_options(&self) -> WireTcpOptions {
        let records = self
            .max_active_subscriptions
            .saturating_add(1)
            .saturating_add(self.max_replay_events)
            .saturating_add(1);
        WireTcpOptions {
            frame_capacity: self.max_frame_bytes,
            peer_capacity: self.max_connected_peers,
            inbound_peer_capacity: self.max_inbound_routed_peers,
            queue_records_per_peer: records,
            queue_bytes_per_peer: self
                .max_frame_bytes
                .saturating_add(4)
                .saturating_mul(records),
            drive_io_bytes: 512 * 1_024,
            drive_frames: self.receive_batch_size,
        }
    }

    fn validate(&self) -> Result<()> {
        if self.accept_anonymous_publications && self.max_inbound_routed_peers == 0 {
            return Err(invalid_option(
                "anonymous publication admission requires bounded inbound slots",
            ));
        }
        if self.max_inbound_routed_peers > self.max_connected_peers {
            return Err(invalid_option(
                "max_inbound_routed_peers cannot exceed max_connected_peers",
            ));
        }
        if self.query_timeout.is_zero() {
            return Err(invalid_option("query_timeout must be greater than zero"));
        }
        for (name, value) in [
            ("max_frame_bytes", self.max_frame_bytes),
            ("max_connected_peers", self.max_connected_peers),
            ("fanout", self.fanout),
            ("max_active_subscriptions", self.max_active_subscriptions),
            (
                "max_filters_per_subscription",
                self.max_filters_per_subscription,
            ),
            ("max_replay_events", self.max_replay_events),
            ("receive_batch_size", self.receive_batch_size),
        ] {
            if value == 0 {
                return Err(invalid_option(format!("{name} must be greater than zero")));
            }
        }
        if self.max_frame_bytes > FIPS_NOSTR_PUBSUB_MAX_FRAME_BYTES {
            return Err(invalid_option(format!(
                "max_frame_bytes cannot exceed TCP/FIPS record limit {FIPS_NOSTR_PUBSUB_MAX_FRAME_BYTES}"
            )));
        }
        if self.fanout > self.max_connected_peers {
            return Err(invalid_option("fanout cannot exceed max_connected_peers"));
        }
        if self.max_hops == 0 {
            return Err(invalid_option("max_hops must be greater than zero"));
        }
        Ok(())
    }
}

pub struct FipsPubsubClient {
    inner: Arc<ClientInner>,
    tasks: tokio::sync::Mutex<ClientTasks>,
}

enum TransportCommand {
    Send { peer: PeerIdentity, frame: Vec<u8> },
    Cooldown { peer: PeerIdentity },
}

fn default_peerfinding_filter() -> Filter {
    Filter::new()
        .kind(Kind::Custom(fips_core::discovery::nostr::ADVERT_KIND))
        .identifier(fips_core::discovery::nostr::ADVERT_IDENTIFIER)
}

async fn run_default_peerfinding(
    inner: Arc<ClientInner>,
    mut subscription: FipsPubsubSubscription,
) {
    loop {
        let refresh = tokio::time::sleep(publish_local_fips_advert(&inner).await);
        tokio::pin!(refresh);
        loop {
            tokio::select! {
                delivery = subscription.recv() => {
                    let Some(delivery) = delivery else { return; };
                    if matches!(
                        inner
                            .endpoint
                            .ingest_nostr_discovery_event(delivery.event.as_event().clone())
                            .await,
                        Ok(true)
                    ) && let Err(error) = inner.retain_peer_announcement(delivery.event).await
                    {
                        eprintln!("nostr-pubsub: failed to retain peer announcement: {error}");
                    }
                }
                () = &mut refresh => break,
            }
        }
    }
}

async fn publish_local_fips_advert(inner: &ClientInner) -> Duration {
    if !inner.role.advertises() {
        return FIPS_PEER_ADVERT_REFRESH_INTERVAL;
    }
    let Ok(Some(event)) = inner.endpoint.local_nostr_discovery_advert_event().await else {
        return FIPS_PEER_ADVERT_REFRESH_INTERVAL;
    };
    let refresh_after = fips_advert_refresh_delay(&event);
    let Ok(event) = VerifiedEvent::try_from(event) else {
        return refresh_after;
    };
    if let Err(error) = inner.retain_peer_announcement(event.clone()).await {
        eprintln!("nostr-pubsub: failed to retain local peer announcement: {error}");
    }
    let _ = inner
        .publish(
            event,
            EventSource::fips_endpoint(inner.endpoint.pubkey_hex()),
        )
        .await;
    refresh_after
}

fn fips_advert_refresh_delay(event: &nostr::Event) -> Duration {
    event
        .tags
        .expiration()
        .map(|expiration| {
            expiration
                .as_secs()
                .saturating_sub(event.created_at.as_secs())
        })
        .filter(|ttl_secs| *ttl_secs > 0)
        .map_or(FIPS_PEER_ADVERT_REFRESH_INTERVAL, |ttl_secs| {
            Duration::from_secs((ttl_secs / 2).max(1))
        })
        .min(FIPS_PEER_ADVERT_REFRESH_INTERVAL)
}

/// Optional application policies. Peer preference and event admission are
/// separate from permission to access application data. Empty policies retain
/// the default client behavior; no external trust identity is selected here.
#[derive(Clone)]
pub struct FipsPubsubClientPolicies {
    pub peers: Option<Arc<dyn MeshPeerPolicy>>,
    pub events: Option<Arc<dyn PubsubPolicy>>,
    /// Exploration slots when ranking direct peers and live fanout. Explicit
    /// routed identities retain priority. Endpoint-owned links are unchanged.
    pub unknown_peer_reserve: usize,
}

impl Default for FipsPubsubClientPolicies {
    fn default() -> Self {
        Self {
            peers: None,
            events: None,
            unknown_peer_reserve: 1,
        }
    }
}

impl FipsPubsubClient {
    pub async fn start(
        endpoint: Arc<FipsEndpoint>,
        options: FipsPubsubClientOptions,
    ) -> Result<Self> {
        Self::start_with_policies(endpoint, options, FipsPubsubClientPolicies::default()).await
    }

    /// Start with event admission applied before received events enter the
    /// replay cache, local delivery, or multi-hop forwarding.
    pub async fn start_with_policy(
        endpoint: Arc<FipsEndpoint>,
        options: FipsPubsubClientOptions,
        policy: Arc<dyn PubsubPolicy>,
    ) -> Result<Self> {
        Self::start_with_policies(
            endpoint,
            options,
            FipsPubsubClientPolicies {
                events: Some(policy),
                ..Default::default()
            },
        )
        .await
    }

    /// Start with a shared peer preference and/or event-admission policy.
    /// Changes to a policy's shared state affect existing subscriptions.
    pub async fn start_with_policies(
        endpoint: Arc<FipsEndpoint>,
        options: FipsPubsubClientOptions,
        policies: FipsPubsubClientPolicies,
    ) -> Result<Self> {
        Self::start_for_peer_selection(endpoint, options, None, HashSet::new(), policies).await
    }

    /// Start a client that never uses peers carried by the named FIPS
    /// transports. This prevents a provider from recursively selecting the
    /// transport that it is itself carrying while leaving every other
    /// authenticated peer eligible.
    pub async fn start_excluding_peer_transports<I, S>(
        endpoint: Arc<FipsEndpoint>,
        options: FipsPubsubClientOptions,
        excluded_peer_transports: I,
    ) -> Result<Self>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let excluded_peer_transports = excluded_peer_transports
            .into_iter()
            .map(Into::into)
            .collect();
        Self::start_for_peer_selection(
            endpoint,
            options,
            None,
            excluded_peer_transports,
            FipsPubsubClientPolicies::default(),
        )
        .await
    }

    #[cfg(test)]
    async fn start_for_transport(
        endpoint: Arc<FipsEndpoint>,
        options: FipsPubsubClientOptions,
        peer_transport: &'static str,
    ) -> Result<Self> {
        Self::start_for_peer_selection(
            endpoint,
            options,
            Some(peer_transport),
            HashSet::new(),
            FipsPubsubClientPolicies::default(),
        )
        .await
    }

    #[cfg(test)]
    async fn start_for_transport_with_policy(
        endpoint: Arc<FipsEndpoint>,
        options: FipsPubsubClientOptions,
        peer_transport: &'static str,
        policy: Arc<dyn PubsubPolicy>,
    ) -> Result<Self> {
        Self::start_for_peer_selection(
            endpoint,
            options,
            Some(peer_transport),
            HashSet::new(),
            FipsPubsubClientPolicies {
                events: Some(policy),
                ..Default::default()
            },
        )
        .await
    }

    async fn start_for_peer_selection(
        endpoint: Arc<FipsEndpoint>,
        options: FipsPubsubClientOptions,
        peer_transport: Option<&'static str>,
        excluded_peer_transports: HashSet<String>,
        policies: FipsPubsubClientPolicies,
    ) -> Result<Self> {
        Self::start_for_role(
            endpoint,
            options,
            peer_transport,
            excluded_peer_transports,
            policies,
            privacy_roles::ClientRole::Full,
        )
        .await
    }

    async fn start_for_role(
        endpoint: Arc<FipsEndpoint>,
        options: FipsPubsubClientOptions,
        peer_transport: Option<&'static str>,
        excluded_peer_transports: HashSet<String>,
        policies: FipsPubsubClientPolicies,
        role: privacy_roles::ClientRole,
    ) -> Result<Self> {
        let restricted = peer_transport.is_some() || !excluded_peer_transports.is_empty();
        options.validate_peer_transport(restricted)?;
        let routed_peers = client_peers::validate_routed_peers(
            options.routed_peers.clone(),
            options.outbound_peer_capacity(),
            endpoint.identity(),
            restricted,
        )?;
        let driver = WireTcpDriver::bind_for_role(
            Arc::clone(&endpoint),
            options.wire_tcp_options(),
            tcp_isn_seed(endpoint.pubkey_bytes()),
            role.advertises(),
        )
        .await?;
        let (inner, transport_rx, replay_rx) = build_client_inner(
            endpoint,
            options,
            role,
            routed_peers,
            peer_transport,
            excluded_peer_transports,
            policies,
        )?;
        let peerfinding_subscription = inner
            .subscribe(vec![default_peerfinding_filter()], true)
            .await?;
        let (transport_stop, transport_stopped) = tokio::sync::oneshot::channel();
        let transport_task = tokio::spawn(transport_loop(
            Arc::downgrade(&inner),
            driver,
            transport_rx,
            transport_stopped,
        ));
        let replay_task = tokio::spawn(replay_source::run(Arc::downgrade(&inner), replay_rx));
        let peerfinding_task = Some(tokio::spawn(run_default_peerfinding(
            Arc::clone(&inner),
            peerfinding_subscription,
        )));
        Ok(Self {
            inner,
            tasks: tokio::sync::Mutex::new(ClientTasks {
                transport: Some(transport_task),
                transport_stop: Some(transport_stop),
                peerfinding: peerfinding_task,
                reputation: None,
                replay: Some(replay_task),
            }),
        })
    }

    #[must_use]
    pub fn options(&self) -> &FipsPubsubClientOptions {
        &self.inner.options
    }

    /// Replace application-known service identities without rebuilding live
    /// subscriptions. The transport applies the bounded roster on its next
    /// poll. Invalid input leaves the previous roster unchanged.
    /// [`Self::options`] continues to describe the initial configuration.
    pub fn set_routed_peers(&self, peers: Vec<PeerIdentity>) -> Result<()> {
        let peers = client_peers::validate_routed_peers(
            peers,
            self.inner.options.outbound_peer_capacity(),
            self.inner.endpoint.identity(),
            self.inner.peer_transport.is_some() || !self.inner.excluded_peer_transports.is_empty(),
        )?;
        *self
            .inner
            .routed_peers
            .lock()
            .map_err(|_| poisoned("FIPS routed peers"))? = peers;
        Ok(())
    }

    pub fn connected_peer_count(&self) -> Result<usize> {
        Ok(self.inner.connected_transport_peers.load(Ordering::Relaxed))
    }

    pub fn active_subscription_count(&self) -> Result<usize> {
        Ok(self.inner.lock_subscriptions()?.len())
    }

    pub fn peer_subscription_count(&self) -> Result<usize> {
        self.inner
            .peer_subscriptions
            .lock()
            .map(|subscriptions| subscriptions.subscription_count())
            .map_err(|_| poisoned("FIPS peer subscription state"))
    }

    pub async fn subscribe(&self, filters: Vec<Filter>) -> Result<FipsPubsubSubscription> {
        self.inner.subscribe(filters, true).await
    }

    /// Open a public peer feed for one filter (see [`feed`]). Events this
    /// client publishes or receives on it fill a bounded window; a peer that
    /// provides the feed reconciles against that window and announces only
    /// what is missing. `peers` limits which peers get the request; `None`
    /// sends it to every connected peer. There is no local replay.
    pub async fn subscribe_feed(
        &self,
        filter: Filter,
        peers: Option<Vec<PeerIdentity>>,
    ) -> Result<FipsPubsubSubscription> {
        self.inner
            .subscribe_feed(
                filter,
                peers.map(|peers| peers.into_iter().map(|peer| peer.pubkey_bytes()).collect()),
            )
            .await
    }

    /// A subscription provider that requires new peer observations. It shares
    /// this client's connections, but never satisfies a subscription by replaying
    /// its local cache. Useful when a cached announcement cannot confirm freshness.
    #[must_use]
    pub fn fresh_subscriber(self: &Arc<Self>) -> FipsFreshEventSubscriber {
        FipsFreshEventSubscriber {
            client: self.clone(),
        }
    }
}

/// Live peer observations over an existing FIPS client, without local replay.
#[derive(Clone)]
pub struct FipsFreshEventSubscriber {
    client: Arc<FipsPubsubClient>,
}

#[async_trait]
impl NostrEventSubscriber for FipsFreshEventSubscriber {
    async fn subscribe(
        &self,
        filters: Vec<Filter>,
        handler: NostrEventHandler,
    ) -> Result<Box<dyn NostrEventSubscription>> {
        Ok(forward_subscription(
            self.client.inner.subscribe(filters, false).await?,
            handler,
        ))
    }
}

#[async_trait]
impl EventBus for FipsPubsubClient {
    async fn publish(&self, event: VerifiedEvent, source: EventSource) -> Result<PublishReport> {
        self.inner.publish(event, source).await
    }

    async fn query(&self, filters: Vec<Filter>, options: QueryOptions) -> Result<QueryReport> {
        drop(self.inner.admit()?);
        let limit = options
            .limit
            .or_else(|| filters.iter().filter_map(|filter| filter.limit).min())
            .unwrap_or(self.inner.options.max_replay_events)
            .min(self.inner.options.max_replay_events);
        if limit == 0 {
            return Ok(QueryReport::default());
        }

        let mut subscription = self.subscribe(filters).await?;
        let deadline = Instant::now() + self.inner.options.query_timeout;
        let mut events = Vec::with_capacity(limit);
        while events.len() < limit {
            match tokio::time::timeout_at(deadline, subscription.recv()).await {
                Ok(Some(event)) => events.push(event),
                Ok(None) | Err(_) => break,
            }
        }
        subscription.close();
        Ok(QueryReport { events })
    }
}

impl PubsubProvider for FipsPubsubClient {
    fn mode(&self) -> PubsubProviderMode {
        PubsubProviderMode::LocalOnly
    }
}

#[async_trait]
impl NostrEventSubscriber for FipsPubsubClient {
    async fn subscribe(
        &self,
        filters: Vec<Filter>,
        handler: NostrEventHandler,
    ) -> Result<Box<dyn NostrEventSubscription>> {
        Ok(forward_subscription(
            FipsPubsubClient::subscribe(self, filters).await?,
            handler,
        ))
    }
}

fn forward_subscription(
    mut subscription: FipsPubsubSubscription,
    handler: NostrEventHandler,
) -> Box<dyn NostrEventSubscription> {
    let (close_sender, close_receiver) = oneshot::channel();
    let delivery = Arc::clone(&subscription.delivery);
    let task = tokio::spawn(async move {
        tokio::select! {
            biased;
            _ = close_receiver => {}
            () = async {
                while let Some(event) = subscription.recv().await {
                    handler(event);
                }
            } => {}
        }
        subscription.close();
    });
    Box::new(FipsRoutedSubscription {
        delivery,
        close_sender: Some(close_sender),
        task: Some(task),
    })
}

struct FipsRoutedSubscription {
    delivery: Arc<local_delivery::LocalDelivery>,
    close_sender: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl Drop for FipsRoutedSubscription {
    fn drop(&mut self) {
        self.close_sender.take();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

#[async_trait]
impl NostrEventSubscription for FipsRoutedSubscription {
    fn delivery_status(&self) -> Option<SubscriptionDeliveryStatus> {
        Some(self.delivery.status())
    }

    async fn close(mut self: Box<Self>) -> Result<()> {
        // Terminal delivery has stopped accepting bodies, but may still have
        // an admitted FIFO to drain. Only an active caller explicitly cancels.
        if self.delivery.status() == SubscriptionDeliveryStatus::Active {
            self.close_sender.take();
        }
        if let Some(task) = self.task.take() {
            task.await
                .map_err(|error| PubsubError::Storage(format!("close FIPS live route: {error}")))?;
        }
        self.close_sender.take();
        Ok(())
    }
}

pub struct FipsPubsubSubscription {
    subscription_id: SubscriptionId,
    key: String,
    receiver: mpsc::Receiver<QueryEvent>,
    delivery: Arc<local_delivery::LocalDelivery>,
    inner: Arc<ClientInner>,
    closed: bool,
}

impl FipsPubsubSubscription {
    #[must_use]
    pub fn id(&self) -> &SubscriptionId {
        &self.subscription_id
    }

    pub async fn recv(&mut self) -> Option<QueryEvent> {
        self.delivery.refill();
        let event = self.receiver.recv().await;
        self.delivery.refill();
        event
    }

    pub fn try_recv(&mut self) -> std::result::Result<QueryEvent, mpsc::error::TryRecvError> {
        self.delivery.refill();
        let event = self.receiver.try_recv();
        self.delivery.refill();
        event
    }

    /// `Lagged` remains visible after close or client shutdown; admitted bodies
    /// still drain. The caller must reconcile missed events against an
    /// authoritative history or event store. Reopening resumes live delivery,
    /// but cannot guarantee recovering an event after the replay cache evicts it.
    #[must_use]
    pub fn delivery_status(&self) -> SubscriptionDeliveryStatus {
        self.delivery.status()
    }

    pub fn close(mut self) {
        self.cleanup();
    }

    /// For a feed subscription, replace the peers it is sent to. Removed peers
    /// get a `CLOSE`; newly admitted connected peers get the request.
    pub async fn set_feed_peers(&self, peers: Option<Vec<PeerIdentity>>) -> Result<()> {
        self.inner
            .set_feed_peers(
                &self.key,
                peers.map(|peers| peers.into_iter().map(|peer| peer.pubkey_bytes()).collect()),
            )
            .await
    }

    fn cleanup(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        self.inner.close_subscription(&self.key);
    }
}

impl Drop for FipsPubsubSubscription {
    fn drop(&mut self) {
        self.cleanup();
    }
}

fn publish_report(sent: usize, peer_count: usize, peers: &str) -> Result<PublishReport> {
    if sent == 0 {
        return Err(PubsubError::Storage(format!(
            "failed to publish to {peer_count} {peers}"
        )));
    }
    Ok(PublishReport {
        accepted: true,
        priority: SOURCE_PRIORITY_FIPS_ENDPOINT,
        reason: (sent < peer_count).then(|| format!("sent to {sent} of {peer_count} {peers}")),
    })
}

fn event_payload_bytes(event: &VerifiedEvent) -> Result<u32> {
    u32::try_from(event.as_event().as_json().len())
        .map_err(|_| PubsubError::Validation("Nostr event payload is too large".to_string()))
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

fn bounded_delivery_targets(
    targets: Vec<(String, Vec<SubscriptionId>)>,
    event_id: &EventId,
    fanout: usize,
) -> Vec<(String, Vec<SubscriptionId>)> {
    if targets.len() <= fanout {
        return targets;
    }
    let mut ranked = targets
        .into_iter()
        .map(|target| {
            let mut hasher = DefaultHasher::new();
            event_id.hash(&mut hasher);
            target.0.hash(&mut hasher);
            (hasher.finish(), target)
        })
        .collect::<Vec<_>>();
    ranked.sort_unstable_by(|left, right| {
        left.0.cmp(&right.0).then_with(|| left.1.0.cmp(&right.1.0))
    });
    ranked
        .into_iter()
        .take(fanout)
        .map(|(_, target)| target)
        .collect()
}

fn build_client_inner(
    endpoint: Arc<FipsEndpoint>,
    options: FipsPubsubClientOptions,
    role: privacy_roles::ClientRole,
    routed_peers: Vec<PeerIdentity>,
    peer_transport: Option<&'static str>,
    excluded_peer_transports: HashSet<String>,
    policies: FipsPubsubClientPolicies,
) -> Result<(
    Arc<ClientInner>,
    mpsc::Receiver<TransportCommand>,
    mpsc::Receiver<replay_source::ReplayRequest>,
)> {
    let codec = FipsPubsubWireCodec::new(options.max_frame_bytes)?;
    let subscription_limits = options.subscription_limits();
    let max_replay_events = options.max_replay_events;
    let pending_wants = PendingWants::from_options(&options);
    let command_capacity = options
        .max_connected_peers
        .saturating_mul(options.receive_batch_size)
        .max(1);
    let (transport_tx, transport_rx) = mpsc::channel(command_capacity);
    // A transport turn can enqueue an entire receive batch before the
    // replay workers run. Even a one-peer provider must admit its discovery
    // and application history requests together. Keep the existing peer
    // bound for larger meshes and the same default queue capacity.
    let replay_capacity = options.max_connected_peers.max(options.receive_batch_size);
    let (replay_tx, replay_rx) = mpsc::channel(replay_capacity);
    let inner = Arc::new(ClientInner {
        admission: Mutex::new(true),
        role,
        publications: Mutex::new(HashMap::new()),
        endpoint,
        codec,
        feeds: Mutex::new(client_feeds::FeedState::new(&options)),
        options,
        routed_peers: Mutex::new(routed_peers),
        peer_transport,
        excluded_peer_transports,
        event_policy: policies.events,
        peer_policy: policies.peers,
        unknown_peer_reserve: policies.unknown_peer_reserve,
        transport_tx,
        replay_source: Mutex::new(None),
        peer_announcement_store: Mutex::new(None),
        replay_tx,
        connected_transport_peers: AtomicUsize::new(0),
        req_frames_received: AtomicU64::new(0),
        close_frames_received: AtomicU64::new(0),
        event_frames_received: AtomicU64::new(0),
        inv_frames_received: AtomicU64::new(0),
        want_frames_received: AtomicU64::new(0),
        want_frames_sent: AtomicU64::new(0),
        subscription_events_received: AtomicU64::new(0),
        expired_wants: AtomicU64::new(0),
        provider_cooldowns: AtomicU64::new(0),
        tcp_receive_batches: AtomicU64::new(0),
        tcp_datagrams_received: AtomicU64::new(0),
        tcp_datagrams_rejected: AtomicU64::new(0),
        tcp_poll_turns: AtomicU64::new(0),
        transport_errors: AtomicU64::new(0),
        reputation_errors: AtomicU64::new(0),
        next_subscription_id: AtomicU64::new(1),
        subscriptions: Mutex::new(HashMap::new()),
        peer_subscriptions: Mutex::new(PubsubPeerSubscriptionStore::new(subscription_limits)),
        recent_events: Mutex::new(RecentEvents::new(
            max_replay_events,
            FIPS_NOSTR_PUBSUB_MAX_SEEN_EVENT_IDS,
        )),
        observed_inventories: Mutex::new(seen_ids::ScopedSeenIds::new(
            FIPS_NOSTR_PUBSUB_MAX_OBSERVED_IDS_PER_SCOPE,
            FIPS_NOSTR_PUBSUB_MAX_OBSERVED_IDS,
        )),
        observed_full_events: Mutex::new(seen_ids::ScopedSeenIds::new(
            FIPS_NOSTR_PUBSUB_MAX_OBSERVED_IDS_PER_SCOPE,
            FIPS_NOSTR_PUBSUB_MAX_OBSERVED_IDS,
        )),
        provider_behavior: Mutex::new(provider_behavior::ProviderBehavior::default()),
        pending_wants: Mutex::new(pending_wants),
    });
    Ok((inner, transport_rx, replay_rx))
}

fn tcp_isn_seed(local_pubkey: [u8; 32]) -> u64 {
    let mut hasher = DefaultHasher::new();
    local_pubkey.hash(&mut hasher);
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .hash(&mut hasher);
    hasher.finish()
}

fn invalid_option(message: impl Into<String>) -> PubsubError {
    PubsubError::Validation(format!(
        "invalid FIPS pubsub client option: {}",
        message.into()
    ))
}

fn no_connected_peers(transport: Option<&str>) -> PubsubError {
    let scope = transport.map_or_else(String::new, |value| format!(" {value}"));
    PubsubError::Storage(format!("no connected{scope} FIPS pubsub peers"))
}

fn storage_error(operation: &str, error: impl std::fmt::Display) -> PubsubError {
    PubsubError::Storage(format!("{operation}: {error}"))
}

fn poisoned(name: &str) -> PubsubError {
    PubsubError::Storage(format!("{name} poisoned"))
}

#[cfg(test)]
mod peerfinding_runtime_tests;
#[cfg(test)]
mod tests;
