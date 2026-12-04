//! Pure NIP-65 (kind 10002) and legacy kind-3 relay list parsing, ranking, and
//! per-author outbox/inbox relay planning.
//!
//! Everything in this module is pure: nothing here opens sockets, caches state,
//! or changes configured relays. Callers opt in explicitly before dialing any
//! suggested relay.

use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use nostr::{Event, PublicKey, Url};

use crate::{PubsubError, Result};

/// NIP-65 relay list metadata event kind.
pub const RELAY_LIST_KIND: u16 = 10_002;
/// Legacy NIP-02 contact list event kind whose JSON content may map relay URLs
/// to `{ read, write }` preferences.
pub const CONTACT_LIST_KIND: u16 = 3;
/// Maximum accepted length of a canonical relay URL.
pub const MAX_RELAY_URL_LENGTH: usize = 256;

const RESERVED_TLDS: &[&str] = &[
    "localhost",
    "local",
    "localdomain",
    "localnet",
    "lan",
    "internal",
    "home",
    "corp",
    "intranet",
    "arpa",
    "private",
    "alt",
    "onion",
    "test",
    "invalid",
    "example",
];

/// Direction of a relay list entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelayListUse {
    /// Relays where an author reads mentions/replies (inbox).
    Read,
    /// Relays where an author publishes events (outbox).
    Write,
}

/// Ordering strategy for [`rank_relays`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelayRankOrder {
    /// Order by distinct announcing authors descending.
    Popularity,
    /// Greedy set-cover: order by newly reached authors descending and stop
    /// once no candidate reaches a new author.
    Coverage,
}

/// One normalized relay entry parsed from a relay-list or legacy contact-list event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayListEntry {
    pub url: String,
    pub read: bool,
    pub write: bool,
}

/// One relay suggestion returned by [`rank_relays`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RankedRelay {
    pub url: String,
    /// Distinct counted authors announcing this relay for the requested use.
    pub authors: usize,
}

/// Options for [`rank_relays`].
#[derive(Debug, Clone)]
pub struct RelayRankOptions {
    /// Count only these authors. Omit to count every list supplied.
    pub authors: Option<BTreeSet<PublicKey>>,
    /// `Write` is where authors publish, `Read` where they receive. Default `Write`.
    pub use_kind: RelayListUse,
    /// Omit relays announced by fewer counted authors. Default `3`.
    pub min_authors: usize,
    /// Ignore lists naming more relays than this; they carry no routing signal. Default `10`.
    pub max_relays_per_author: usize,
    /// Ordering strategy. Default `Popularity`.
    pub order: RelayRankOrder,
    /// Relay URLs to leave out, such as those already configured.
    pub exclude: BTreeSet<String>,
    /// Maximum relays to return. `None` means unbounded.
    pub limit: Option<usize>,
    /// Fall back to legacy `kind: 3` content JSON only when an author has no
    /// `kind: 10002` event. Default `false`.
    pub fallback_to_contact_list: bool,
}

impl Default for RelayRankOptions {
    fn default() -> Self {
        Self {
            authors: None,
            use_kind: RelayListUse::Write,
            min_authors: 3,
            max_relays_per_author: 10,
            order: RelayRankOrder::Popularity,
            exclude: BTreeSet::new(),
            limit: None,
            fallback_to_contact_list: false,
        }
    }
}

/// Options for [`plan_author_relays`].
#[derive(Debug, Clone)]
pub struct AuthorRelayPlanOptions {
    /// Plan only for these authors. Omit to plan for every author in `events`.
    pub authors: Option<BTreeSet<PublicKey>>,
    /// `Write` for outbox reads, `Read` for inbox writes. Default `Write`.
    pub use_kind: RelayListUse,
    /// Target number of supplemental relays per author (greedy coverage). Default `2`.
    pub relays_per_author: usize,
    /// Maximum distinct relays selected across the whole plan. Default `24`.
    pub max_relays: usize,
    /// Ignore individual relay lists naming more relays than this. Default `10`.
    pub max_relays_per_author_list: usize,
    /// Relay URLs to leave out, such as already-configured core relays.
    pub exclude: BTreeSet<String>,
    /// Fall back to legacy `kind: 3` content JSON only when an author has no
    /// `kind: 10002` event. Default `false`.
    pub fallback_to_contact_list: bool,
}

impl Default for AuthorRelayPlanOptions {
    fn default() -> Self {
        Self {
            authors: None,
            use_kind: RelayListUse::Write,
            relays_per_author: 2,
            max_relays: 24,
            max_relays_per_author_list: 10,
            exclude: BTreeSet::new(),
            fallback_to_contact_list: false,
        }
    }
}

/// Deterministic per-author and per-relay routing table returned by [`plan_author_relays`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AuthorRelayPlan {
    /// Selected relays in greedy coverage selection order.
    pub relays: Vec<String>,
    /// Selected relay URL -> sorted authors routed to that relay.
    pub by_relay: BTreeMap<String, Vec<PublicKey>>,
    /// Author -> assigned relay URLs in greedy selection priority order.
    pub by_author: BTreeMap<PublicKey, Vec<String>>,
}

/// Return whether `ip` is globally routable and safe for an application to dial
/// from stranger-supplied relay metadata (rejects loopback, RFC1918, CGNAT,
/// link-local, ULA, multicast, documentation, 6to4, Teredo, and reserved ranges).
#[must_use]
pub fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_public_ipv4(v4),
        IpAddr::V6(v6) => is_public_ipv6(v6),
    }
}

fn is_public_ipv4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    !(a == 0
        || a == 10
        || a == 127
        || a >= 224
        || (a == 100 && (64..=127).contains(&b))
        || (a == 169 && b == 254)
        || (a == 172 && (16..=31).contains(&b))
        || (a == 192 && b == 168)
        || (a == 192 && b == 0 && (c == 0 || c == 2))
        || (a == 192 && b == 88 && c == 99)
        || (a == 198 && (b == 18 || b == 19 || (b == 51 && c == 100)))
        || (a == 203 && b == 0 && c == 113))
}

fn is_public_ipv6(ip: Ipv6Addr) -> bool {
    let [first, second, ..] = ip.segments();
    (0x2000..0x4000).contains(&first)
        && first != 0x2002
        && !(first == 0x2001 && (second < 0x0200 || second == 0x0db8))
        && !(first == 0x3fff && second < 0x1000)
}

fn is_public_host(host: &str) -> bool {
    if let Some(bracketed) = host.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
        return bracketed.parse::<Ipv6Addr>().is_ok_and(is_public_ipv6);
    }
    if host.is_empty() || host.ends_with('.') || host.contains("..") {
        return false;
    }
    if let Ok(v4) = host.parse::<Ipv4Addr>() {
        return is_public_ipv4(v4);
    }
    if host.len() > 253 {
        return false;
    }
    let labels: Vec<&str> = host.split('.').collect();
    if labels.len() < 2 {
        return false;
    }
    if !labels.iter().all(|label| valid_domain_label(label)) {
        return false;
    }
    let tld = labels[labels.len() - 1];
    let valid_tld = if let Some(rest) = tld.strip_prefix("xn--") {
        (2..=59).contains(&rest.len())
            && rest
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    } else {
        (2..=63).contains(&tld.len()) && tld.bytes().all(|b| b.is_ascii_lowercase())
    };
    valid_tld && !RESERVED_TLDS.contains(&tld)
}

fn valid_domain_label(label: &str) -> bool {
    let bytes = label.as_bytes();
    if bytes.is_empty() || bytes.len() > 63 {
        return false;
    }
    let is_alnum = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    is_alnum(bytes[0])
        && is_alnum(bytes[bytes.len() - 1])
        && bytes.iter().all(|&b| is_alnum(b) || b == b'-')
}

/// Canonical public `wss:` relay URL, or `None` for anything a stranger should
/// not make an application dial.
#[must_use]
pub fn normalize_relay_url(value: &str) -> Option<String> {
    if value.len() > MAX_RELAY_URL_LENGTH || value.contains('#') {
        return None;
    }
    let url = Url::parse(value).ok()?;
    if url.scheme() != "wss"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return None;
    }
    let host = url.host_str()?;
    if !is_public_host(host) {
        return None;
    }
    let href = url.as_str().strip_suffix('/').unwrap_or(url.as_str());
    if href.len() > MAX_RELAY_URL_LENGTH {
        return None;
    }
    Some(href.to_owned())
}

/// Valid relays announced by one NIP-65 (`kind: 10002`) relay-list event, in
/// tag order with duplicate canonical URLs merged. Pass verified events.
#[must_use]
pub fn relay_list_entries(event: &Event) -> Vec<RelayListEntry> {
    if event.kind.as_u16() != RELAY_LIST_KIND {
        return Vec::new();
    }
    let mut order: Vec<String> = Vec::new();
    let mut entries: BTreeMap<String, RelayListEntry> = BTreeMap::new();
    for tag in event.tags.iter() {
        let fields = tag.as_slice();
        if fields.first().map(String::as_str) != Some("r") {
            continue;
        }
        let Some(raw_url) = fields.get(1) else {
            continue;
        };
        let marker = fields.get(2).map(String::as_str);
        if !matches!(marker, None | Some("read" | "write")) {
            continue;
        }
        let Some(url) = normalize_relay_url(raw_url) else {
            continue;
        };
        let read = marker != Some("write");
        let write = marker != Some("read");
        if let Some(existing) = entries.get_mut(&url) {
            existing.read |= read;
            existing.write |= write;
        } else {
            order.push(url.clone());
            entries.insert(url.clone(), RelayListEntry { url, read, write });
        }
    }
    order
        .into_iter()
        .filter_map(|url| entries.remove(&url))
        .collect()
}

/// Valid relays parsed from a legacy `kind: 3` contact-list JSON `content` map
/// (`{"wss://...": {"read": true, "write": true}}`). Pass verified events.
#[must_use]
pub fn legacy_contact_relay_entries(event: &Event) -> Vec<RelayListEntry> {
    if event.kind.as_u16() != CONTACT_LIST_KIND {
        return Vec::new();
    }
    let trimmed = event.content.trim();
    if !trimmed.starts_with('{') {
        return Vec::new();
    }
    let Ok(serde_json::Value::Object(map)) = serde_json::from_str::<serde_json::Value>(trimmed)
    else {
        return Vec::new();
    };
    let mut entries: BTreeMap<String, RelayListEntry> = BTreeMap::new();
    for (raw_url, policy) in map {
        let Some(obj) = policy.as_object() else {
            continue;
        };
        let read = obj.get("read").and_then(serde_json::Value::as_bool).unwrap_or(false);
        let write = obj
            .get("write")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false);
        if !read && !write {
            continue;
        }
        let Some(url) = normalize_relay_url(&raw_url) else {
            continue;
        };
        if let Some(existing) = entries.get_mut(&url) {
            existing.read |= read;
            existing.write |= write;
        } else {
            entries.insert(url.clone(), RelayListEntry { url, read, write });
        }
    }
    entries.into_values().collect()
}

fn is_newer_replaceable(candidate: &Event, current: &Event) -> bool {
    candidate.created_at > current.created_at
        || (candidate.created_at == current.created_at && candidate.id < current.id)
}

fn collect_author_candidates<'a>(
    events: impl IntoIterator<Item = &'a Event>,
    authors: Option<&BTreeSet<PublicKey>>,
    use_kind: RelayListUse,
    max_relays_per_author: usize,
    exclude: &BTreeSet<String>,
    fallback_to_contact_list: bool,
) -> BTreeMap<String, BTreeSet<PublicKey>> {
    let excluded: BTreeSet<String> = exclude
        .iter()
        .map(|url| normalize_relay_url(url).unwrap_or_else(|| url.clone()))
        .collect();

    let mut newest_nip65: BTreeMap<PublicKey, &'a Event> = BTreeMap::new();
    let mut newest_contact: BTreeMap<PublicKey, &'a Event> = BTreeMap::new();

    for event in events {
        if let Some(allowed) = authors
            && !allowed.contains(&event.pubkey)
        {
            continue;
        }
        match event.kind.as_u16() {
            RELAY_LIST_KIND => {
                newest_nip65
                    .entry(event.pubkey)
                    .and_modify(|current| {
                        if is_newer_replaceable(event, current) {
                            *current = event;
                        }
                    })
                    .or_insert(event);
            }
            CONTACT_LIST_KIND if fallback_to_contact_list => {
                newest_contact
                    .entry(event.pubkey)
                    .and_modify(|current| {
                        if is_newer_replaceable(event, current) {
                            *current = event;
                        }
                    })
                    .or_insert(event);
            }
            _ => {}
        }
    }

    let mut all_pubkeys: BTreeSet<PublicKey> = newest_nip65.keys().copied().collect();
    if fallback_to_contact_list {
        all_pubkeys.extend(newest_contact.keys().copied());
    }

    let mut announcers: BTreeMap<String, BTreeSet<PublicKey>> = BTreeMap::new();
    for pubkey in all_pubkeys {
        // An author's NIP-65 list is authoritative; only fall back to legacy
        // kind 3 when no kind 10002 event was seen for that author.
        let entries = if let Some(event) = newest_nip65.get(&pubkey) {
            relay_list_entries(event)
        } else if let Some(event) = newest_contact.get(&pubkey) {
            legacy_contact_relay_entries(event)
        } else {
            continue;
        };
        if entries.len() > max_relays_per_author {
            continue;
        }
        for entry in entries {
            let matches_use = match use_kind {
                RelayListUse::Read => entry.read,
                RelayListUse::Write => entry.write,
            };
            if !matches_use || excluded.contains(&entry.url) {
                continue;
            }
            announcers.entry(entry.url).or_default().insert(pubkey);
        }
    }
    announcers
}

fn require_positive(value: usize, name: &str) -> Result<usize> {
    if value == 0 {
        return Err(PubsubError::Validation(format!("Invalid {name}")));
    }
    Ok(value)
}

/// Rank relays by how many of the given authors currently announce them.
/// Only each author's newest list counts.
pub fn rank_relays<'a>(
    events: impl IntoIterator<Item = &'a Event>,
    options: &RelayRankOptions,
) -> Result<Vec<RankedRelay>> {
    let min_authors = require_positive(options.min_authors, "minAuthors")?;
    let max_relays_per_author =
        require_positive(options.max_relays_per_author, "maxRelaysPerAuthor")?;
    let limit = match options.limit {
        Some(limit) => Some(require_positive(limit, "limit")?),
        None => None,
    };

    let announcers = collect_author_candidates(
        events,
        options.authors.as_ref(),
        options.use_kind,
        max_relays_per_author,
        &options.exclude,
        options.fallback_to_contact_list,
    );

    let mut ranked: Vec<(String, BTreeSet<PublicKey>)> = announcers
        .into_iter()
        .filter(|(_, authors)| authors.len() >= min_authors)
        .collect();
    ranked.sort_by(|(a_url, a_set), (b_url, b_set)| {
        b_set.len().cmp(&a_set.len()).then_with(|| a_url.cmp(b_url))
    });

    let max_len = limit.unwrap_or(usize::MAX);
    if options.order == RelayRankOrder::Popularity {
        return Ok(ranked
            .into_iter()
            .take(max_len)
            .map(|(url, authors)| RankedRelay {
                url,
                authors: authors.len(),
            })
            .collect());
    }

    let mut reached: BTreeSet<PublicKey> = BTreeSet::new();
    let mut cover: Vec<RankedRelay> = Vec::new();
    while cover.len() < max_len {
        let mut best_idx: Option<usize> = None;
        let mut best_gain = 0usize;
        for (idx, (_, authors)) in ranked.iter().enumerate() {
            let gain = authors.iter().filter(|pk| !reached.contains(pk)).count();
            if gain > best_gain {
                best_gain = gain;
                best_idx = Some(idx);
            }
        }
        let Some(idx) = best_idx else {
            break;
        };
        let (url, authors) = &ranked[idx];
        reached.extend(authors.iter().copied());
        cover.push(RankedRelay {
            url: url.clone(),
            authors: authors.len(),
        });
    }
    Ok(cover)
}

/// Build a bounded, deterministic per-author and per-relay outbox/inbox plan
/// using greedy coverage. Each author receives up to `relays_per_author`
/// relays while keeping total distinct relays within `max_relays`.
pub fn plan_author_relays<'a>(
    events: impl IntoIterator<Item = &'a Event>,
    options: &AuthorRelayPlanOptions,
) -> Result<AuthorRelayPlan> {
    let relays_per_author = require_positive(options.relays_per_author, "relaysPerAuthor")?;
    let max_relays = require_positive(options.max_relays, "maxRelays")?;
    let max_list = require_positive(options.max_relays_per_author_list, "maxRelaysPerAuthor")?;

    let announcers = collect_author_candidates(
        events,
        options.authors.as_ref(),
        options.use_kind,
        max_list,
        &options.exclude,
        options.fallback_to_contact_list,
    );

    let mut candidates: Vec<(String, BTreeSet<PublicKey>)> = announcers.into_iter().collect();
    candidates.sort_by(|(a_url, a_set), (b_url, b_set)| {
        b_set.len().cmp(&a_set.len()).then_with(|| a_url.cmp(b_url))
    });

    let mut used = vec![false; candidates.len()];
    let mut plan = AuthorRelayPlan::default();

    while plan.relays.len() < max_relays {
        let mut best_idx: Option<usize> = None;
        let mut best_gain = 0usize;
        for (idx, (_, authors)) in candidates.iter().enumerate() {
            if used[idx] {
                continue;
            }
            let gain = authors
                .iter()
                .filter(|pk| {
                    plan.by_author
                        .get(pk)
                        .is_none_or(|assigned| assigned.len() < relays_per_author)
                })
                .count();
            if gain > best_gain {
                best_gain = gain;
                best_idx = Some(idx);
            }
        }
        let Some(idx) = best_idx else {
            break;
        };
        used[idx] = true;
        let (url, authors) = &candidates[idx];
        let mut assigned_authors = Vec::new();
        for &pubkey in authors {
            let entry = plan.by_author.entry(pubkey).or_default();
            if entry.len() < relays_per_author {
                entry.push(url.clone());
                assigned_authors.push(pubkey);
            }
        }
        if !assigned_authors.is_empty() {
            plan.relays.push(url.clone());
            plan.by_relay.insert(url.clone(), assigned_authors);
        }
    }

    Ok(plan)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nostr::{EventBuilder, Keys, Kind, Tag, Timestamp};

    fn make_list(keys: &Keys, relays: &[(&str, Option<&str>)], created_at: u64) -> Event {
        let tags = relays
            .iter()
            .map(|(url, marker)| match marker {
                Some(m) => Tag::parse(["r", url, m]).unwrap(),
                None => Tag::parse(["r", url]).unwrap(),
            })
            .collect::<Vec<_>>();
        EventBuilder::new(Kind::Custom(RELAY_LIST_KIND), "")
            .tags(tags)
            .custom_created_at(Timestamp::from(created_at))
            .sign_with_keys(keys)
            .unwrap()
    }

    fn make_contacts(keys: &Keys, content: &str, created_at: u64) -> Event {
        EventBuilder::new(Kind::ContactList, content)
            .custom_created_at(Timestamp::from(created_at))
            .sign_with_keys(keys)
            .unwrap()
    }

    #[test]
    fn normalizes_public_wss_urls_and_rejects_private_or_invalid() {
        assert_eq!(
            normalize_relay_url("WSS://Relay.Example.com:443/"),
            Some("wss://relay.example.com".into())
        );
        assert_eq!(
            normalize_relay_url("wss://relay.example.com/inbox/"),
            Some("wss://relay.example.com/inbox".into())
        );
        assert_eq!(
            normalize_relay_url("wss://relay.example.com:8443"),
            Some("wss://relay.example.com:8443".into())
        );
        for bad in [
            "ws://relay.example.com",
            "https://relay.example.com",
            "wss://user:pw@relay.example.com",
            "wss://relay.example.com/#x",
            "wss://relay.example.com/#",
            "wss://localhost",
            "wss://printer.local",
            "wss://router.lan",
            "wss://hidden.onion",
            "wss://127.0.0.1",
            "wss://10.1.2.3",
            "wss://192.168.1.1",
            "wss://172.16.0.1",
            "wss://169.254.1.1",
            "wss://100.64.0.1",
            "wss://2130706433",
            "wss://0x7f.1",
            "wss://[::1]",
            "wss://[fe80::1]",
            "wss://[fd00::1]",
            "wss://[::ffff:10.0.0.1]",
            "wss://singlelabel",
            "not a url",
            "",
        ] {
            assert_eq!(normalize_relay_url(bad), None, "expected reject for {bad}");
        }
        let oversized = format!("wss://{}.com", "a".repeat(260));
        assert_eq!(normalize_relay_url(&oversized), None);
    }

    #[test]
    fn parses_markers_and_merges_duplicates() {
        let keys = Keys::generate();
        let event = EventBuilder::new(Kind::Custom(RELAY_LIST_KIND), "")
            .tags(vec![
                Tag::parse(["r", "wss://both.example.com"]).unwrap(),
                Tag::parse(["r", "wss://in.example.com", "read"]).unwrap(),
                Tag::parse(["r", "wss://out.example.com", "write"]).unwrap(),
                Tag::parse(["r", "wss://out.example.com/", "read"]).unwrap(),
                Tag::parse(["r", "wss://odd.example.com", "archive"]).unwrap(),
                Tag::parse(["r", "wss://192.168.0.2"]).unwrap(),
                Tag::parse(["p", "wss://tagged.example.com"]).unwrap(),
            ])
            .sign_with_keys(&keys)
            .unwrap();
        assert_eq!(
            relay_list_entries(&event),
            vec![
                RelayListEntry {
                    url: "wss://both.example.com".into(),
                    read: true,
                    write: true,
                },
                RelayListEntry {
                    url: "wss://in.example.com".into(),
                    read: true,
                    write: false,
                },
                RelayListEntry {
                    url: "wss://out.example.com".into(),
                    read: true,
                    write: true,
                },
            ]
        );
    }

    #[test]
    fn ranks_by_popularity_and_coverage() {
        let authors: Vec<Keys> = (0..6).map(|_| Keys::generate()).collect();
        let big = "wss://big.example.com";
        let mid = "wss://mid.example.com";
        let small = "wss://small.example.com";
        let events = [
            make_list(&authors[0], &[(big, None), (mid, None)], 100),
            make_list(&authors[1], &[(big, None), (mid, None)], 100),
            make_list(&authors[2], &[(big, None), (mid, None)], 100),
            make_list(&authors[3], &[(big, None)], 100),
            make_list(&authors[4], &[(small, None)], 100),
            make_list(&authors[5], &[(small, None)], 100),
        ];
        let pop = rank_relays(
            &events,
            &RelayRankOptions {
                min_authors: 2,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            pop.iter().map(|r| r.url.as_str()).collect::<Vec<_>>(),
            vec![big, mid, small]
        );
        let cov = rank_relays(
            &events,
            &RelayRankOptions {
                min_authors: 2,
                order: RelayRankOrder::Coverage,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            cov,
            vec![
                RankedRelay {
                    url: big.into(),
                    authors: 4,
                },
                RankedRelay {
                    url: small.into(),
                    authors: 2,
                },
            ]
        );
    }

    #[test]
    fn plans_author_write_relays_with_greedy_coverage_and_kind3_fallback() {
        let (a, b, c, d) = (
            Keys::generate(),
            Keys::generate(),
            Keys::generate(),
            Keys::generate(),
        );
        let core = "wss://core.example.com";
        let shared = "wss://shared.example.com";
        let second = "wss://second.example.com";
        let niche = "wss://niche.example.com";
        let stale = "wss://stale.example.com";
        let legacy = "wss://legacy.example.com";

        let events = [
            // `a` has NIP-65 with core (excluded) + shared + second + niche
            make_list(
                &a,
                &[
                    (core, None),
                    (shared, Some("write")),
                    (second, None),
                    (niche, None),
                ],
                200,
            ),
            // `b` has NIP-65 with shared + second + read-only niche
            make_list(
                &b,
                &[(shared, None), (second, Some("write")), (niche, Some("read"))],
                200,
            ),
            // `c` published a NIP-65 with ONLY core relay, plus an older kind-3;
            // NIP-65 is authoritative so stale kind-3 must NOT be used.
            make_list(&c, &[(core, Some("write"))], 300),
            make_contacts(
                &c,
                &format!(r#"{{"{stale}": {{"read": true, "write": true}}}}"#),
                100,
            ),
            // `d` has no kind 10002, only legacy kind 3 with write + read-only relays.
            make_contacts(
                &d,
                &format!(
                    r#"{{"{legacy}/": {{"read": false, "write": true}}, "wss://readonly.example.com": {{"read": true, "write": false}}}}"#
                ),
                150,
            ),
        ];

        let plan = plan_author_relays(
            &events,
            &AuthorRelayPlanOptions {
                relays_per_author: 2,
                max_relays: 10,
                exclude: BTreeSet::from(["WSS://CORE.example.com/".into()]),
                fallback_to_contact_list: true,
                ..Default::default()
            },
        )
        .unwrap();

        // Greedy coverage picks `second` & `shared` (2 authors each, alphabetical tie-break),
        // then `legacy` (1 author: d). `niche` adds 0 gain since `a` already has 2 relays!
        assert_eq!(plan.relays, vec![second, shared, legacy]);
        assert_eq!(
            plan.by_author.get(&a.public_key()).unwrap(),
            &vec![second.to_owned(), shared.to_owned()]
        );
        assert_eq!(
            plan.by_author.get(&b.public_key()).unwrap(),
            &vec![second.to_owned(), shared.to_owned()]
        );
        assert!(!plan.by_author.contains_key(&c.public_key()));
        assert_eq!(
            plan.by_author.get(&d.public_key()).unwrap(),
            &vec![legacy.to_owned()]
        );
    }

    #[test]
    fn validates_zero_bounds() {
        assert!(rank_relays(
            [],
            &RelayRankOptions {
                min_authors: 0,
                ..Default::default()
            }
        )
        .is_err());
        assert!(plan_author_relays(
            [],
            &AuthorRelayPlanOptions {
                relays_per_author: 0,
                ..Default::default()
            }
        )
        .is_err());
    }
}
