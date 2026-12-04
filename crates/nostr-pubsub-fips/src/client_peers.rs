use super::{
    ConnectedPeerLink, DefaultHasher, EventId, Hash, Hasher, PeerIdentity, Result, invalid_option,
    poisoned, storage_error,
};
use crate::client_inner::ClientInner;
use crate::{FIPS_NOSTR_PUBSUB_CAPABILITY, FIPS_NOSTR_PUBSUB_SERVICE_PORT};
use nostr_pubsub::{MeshPeerPolicy, select_mesh_peers};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PeerLinkEpoch {
    Routed,
    Direct(u64),
    LocalService(u64),
}

impl PeerLinkEpoch {
    pub(super) fn requires_reset(self, previous: Self) -> bool {
        // Learning the already-connected peer's advertised service is discovery,
        // not an endpoint restart. Keep the stream and its in-flight replies.
        !matches!((previous, self), (Self::Direct(_), Self::LocalService(_))) && self != previous
    }
}

fn format_live_order_key(hash: u64, id: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut prefix = [0u8; 17];
    for (i, slot) in prefix[..16].iter_mut().enumerate() {
        *slot = HEX[((hash >> (60 - i * 4)) & 0xf) as usize];
    }
    prefix[16] = b':';
    let mut out = String::with_capacity(17 + id.len());
    out.push_str(std::str::from_utf8(&prefix).expect("valid ASCII hex prefix"));
    out.push_str(id);
    out
}

pub(super) fn select_policy_peers(
    policy: &dyn MeshPeerPolicy,
    ids: impl IntoIterator<Item = String>,
    capacity: usize,
    unknown_reserve: usize,
    live_event: Option<(&EventId, &str)>,
) -> Result<Vec<String>> {
    let base_hasher = live_event.map(|(event_id, local_npub)| {
        let mut hasher = DefaultHasher::new();
        event_id.hash(&mut hasher);
        local_npub.hash(&mut hasher);
        hasher
    });
    let mut candidates = Vec::new();
    for id in ids {
        if let Some(mut candidate) = policy.select_mesh_peer(&id)? {
            // A policy scores an authenticated identity; it cannot replace it.
            if let Some(base) = base_hasher.as_ref() {
                // Change only the core selector's identity tie-breaker. Its
                // quality ranking and unknown-peer reserve remain canonical.
                // Local identity avoids correlated forwarding at every node.
                let mut hasher = base.clone();
                id.hash(&mut hasher);
                candidate.id = format_live_order_key(hasher.finish(), &id);
            } else {
                candidate.id = id;
            }
            candidates.push(candidate);
        }
    }
    Ok(
        select_mesh_peers(&candidates, None, capacity, unknown_reserve)
            .into_iter()
            .map(|mut peer| match live_event {
                None => peer.id,
                Some(_) => peer.id.split_off(17),
            })
            .collect(),
    )
}

pub(super) fn select_links(
    policy: Option<&dyn MeshPeerPolicy>,
    links: Vec<ConnectedPeerLink>,
    capacity: usize,
    unknown_reserve: usize,
) -> Result<Vec<ConnectedPeerLink>> {
    let Some(policy) = policy else {
        return Ok(links.into_iter().take(capacity).collect());
    };
    let by_hex = links
        .into_iter()
        .map(|link| (link.identity.pubkey_hex(), link))
        .collect::<std::collections::HashMap<_, _>>();
    let selected = select_policy_peers(
        policy,
        by_hex.keys().cloned(),
        capacity,
        unknown_reserve,
        None,
    )?;
    Ok(selected
        .into_iter()
        .filter_map(|hex| by_hex.get(&hex).copied())
        .collect())
}

pub(super) fn validate_routed_peers(
    mut peers: Vec<PeerIdentity>,
    capacity: usize,
    local: PeerIdentity,
    transport_restricted: bool,
) -> Result<Vec<PeerIdentity>> {
    if transport_restricted && !peers.is_empty() {
        return Err(invalid_option(
            "routed_peers require an unrestricted FIPS client",
        ));
    }
    if peers.len() > capacity {
        return Err(invalid_option(
            "routed_peers cannot exceed max_connected_peers",
        ));
    }
    let local_key = local.pubkey_bytes();
    for peer in &mut peers {
        *peer = peer.canonical();
    }
    peers.retain(|peer| peer.pubkey_bytes() != local_key);
    peers.sort_unstable_by_key(PeerIdentity::pubkey_bytes);
    peers.dedup_by_key(|peer| peer.pubkey_bytes());
    Ok(peers)
}

impl ClientInner {
    pub(super) async fn connected_peer_links(&self) -> Result<Vec<ConnectedPeerLink>> {
        let snapshot = self
            .endpoint
            .peers()
            .await
            .map_err(|error| storage_error("snapshot FIPS peers", error))?;
        let local_instances = self
            .endpoint
            .local_instance_advertisements()
            .map_err(|error| storage_error("snapshot local FIPS services", error))?;
        let local_services = local_service_entries(&local_instances, self.endpoint.pubkey_bytes());
        let routed = self
            .routed_peers
            .lock()
            .map_err(|_| poisoned("FIPS routed peers"))?;
        let mut peers = routed
            .iter()
            .map(|identity| ConnectedPeerLink {
                identity: *identity,
                // A routed service session belongs to the destination identity,
                // independent of changes to its intermediate physical links.
                link_id: PeerLinkEpoch::Routed,
            })
            .collect::<Vec<_>>();
        if !self.role.advertises() {
            return Ok(peers);
        }
        // Routed discovery cannot prove which transports a path will use.
        let unrestricted =
            self.peer_transport.is_none() && self.excluded_peer_transports.is_empty();
        let mut discovered = if unrestricted {
            local_services
                .iter()
                .filter(|(key, _)| {
                    routed
                        .binary_search_by_key(*key, PeerIdentity::pubkey_bytes)
                        .is_err()
                })
                .map(|(_, (identity, epoch))| ConnectedPeerLink {
                    identity: *identity,
                    // An endpoint restart resets its stream, but changing its
                    // intermediate anchor does not change the service identity.
                    link_id: PeerLinkEpoch::LocalService(*epoch),
                })
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        let local_instance_keys: std::collections::HashSet<[u8; 32]> = local_instances
            .iter()
            .map(|advert| advert.identity.pubkey_bytes())
            .collect();
        let mut direct = snapshot
            .into_iter()
            .filter(|peer| {
                let peer_key = peer.identity.pubkey_bytes();
                peer.connected
                    && !self.options.accept_anonymous_publications
                    && self
                        .peer_transport
                        .is_none_or(|transport| peer.transport_type.as_deref() == Some(transport))
                    && peer
                        .transport_type
                        .as_deref()
                        .is_none_or(|transport| !self.excluded_peer_transports.contains(transport))
                    && routed
                        .binary_search_by_key(&peer_key, PeerIdentity::pubkey_bytes)
                        .is_err()
                    // A known local provider must keep advertising this service.
                    // Do not undo a withdrawal by falling back to its direct link.
                    && (!local_instance_keys.contains(&peer_key)
                        || (!unrestricted && local_services.contains_key(&peer_key)))
            })
            .map(|peer| ConnectedPeerLink {
                identity: peer.identity.canonical(),
                link_id: PeerLinkEpoch::Direct(peer.link_id),
            })
            .collect::<Vec<_>>();
        direct.sort_unstable_by_key(|link| link.identity.pubkey_bytes());
        direct.dedup_by_key(|link| link.identity.pubkey_bytes());
        discovered.extend(direct);
        drop(routed);
        // Never change application-owned endpoint links to enforce pubsub bounds.
        peers = select_links(
            self.peer_policy.as_deref(),
            peers,
            self.options.outbound_peer_capacity(),
            0,
        )?;
        peers.extend(select_links(
            self.peer_policy.as_deref(),
            discovered,
            self.options
                .outbound_peer_capacity()
                .saturating_sub(peers.len()),
            self.unknown_peer_reserve,
        )?);
        Ok(peers)
    }
}

fn local_service_entries(
    adverts: &[fips_core::discovery::local::LocalInstanceAdvertisement],
    local_key: [u8; 32],
) -> std::collections::BTreeMap<[u8; 32], (PeerIdentity, u64)> {
    adverts
        .iter()
        .filter(|advert| {
            advert.identity.pubkey_bytes() != local_key
                && advert.capabilities.iter().any(|capability| {
                    capability.name == FIPS_NOSTR_PUBSUB_CAPABILITY
                        && capability.fsp_port == Some(FIPS_NOSTR_PUBSUB_SERVICE_PORT)
                })
        })
        .map(|advert| {
            (
                advert.identity.pubkey_bytes(),
                (
                    advert.identity.canonical(),
                    u64::from_be_bytes(advert.startup_epoch),
                ),
            )
        })
        .collect()
}
