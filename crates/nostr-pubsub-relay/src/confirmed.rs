//! Bounded relay operations that distinguish remote evidence from local queueing.

use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};

use futures_util::future::join_all;
use nostr_pubsub::{
    EventSource, PubsubError, QueryEvent, QueryOptions, Result, SOURCE_PRIORITY_RELAY,
    VerifiedEvent, filter_matches_event,
};
use nostr_sdk::{
    Filter, RelayMessage, SubscriptionId,
    prelude::{
        Relay, RelayNotification, ReqExitPolicy, SubscribeAutoCloseOptions, SubscribeOptions,
    },
};
use tokio::time::{Instant, timeout_at};

use super::{MAX_RELAY_QUERY_EVENTS, RelayEventBus};

/// Verified stored events and the configured relays that sent a matching EOSE.
///
/// Events can arrive before a relay finishes. A matching EOSE only confirms
/// the end of that response, subject to the query filters and limits.
#[derive(Debug)]
pub struct RelayQueryReport {
    pub events: Vec<QueryEvent>,
    pub completed_relays: Vec<String>,
}

impl RelayEventBus {
    /// Query each configured relay concurrently within the bus's query timeout.
    ///
    /// The filters form a single OR subscription per relay. Results are verified,
    /// ordered newest first, deduplicated and bounded by `options.limit`.
    pub async fn query_to_eose(
        &self,
        filters: Vec<Filter>,
        options: QueryOptions,
    ) -> Result<RelayQueryReport> {
        let limit = options
            .limit
            .unwrap_or(MAX_RELAY_QUERY_EVENTS)
            .min(MAX_RELAY_QUERY_EVENTS);
        let mut filters = if filters.is_empty() {
            vec![Filter::new()]
        } else {
            filters
        };
        // Apply the caller's limit before collecting as well as after merging.
        if options.limit.is_some() {
            for filter in &mut filters {
                filter.limit = Some(filter.limit.map_or(limit, |n| n.min(limit)));
            }
        }

        let filters = &filters;
        let results = join_all(self.relays.iter().map(|url| async move {
            let Ok(relay) = self.client.relay(url).await else {
                return (url, Vec::new(), false);
            };
            let (events, completed) =
                query_one(&relay, filters.clone(), limit, self.query_timeout).await;
            (url, events, completed)
        }))
        .await;

        let mut events = HashMap::new();
        let mut completed_relays = Vec::new();
        for (url, events_from_relay, completed) in results {
            if completed && !completed_relays.contains(url) {
                completed_relays.push(url.clone());
            }
            for event in events_from_relay {
                events
                    .entry(event.as_event().id)
                    .or_insert_with(|| QueryEvent {
                        event,
                        source: EventSource::relay(url.clone()),
                        priority: SOURCE_PRIORITY_RELAY,
                    });
            }
        }
        let mut events: Vec<_> = events.into_values().collect();
        events.sort_unstable_by(|left, right| {
            let left = left.event.as_event();
            let right = right.event.as_event();
            right
                .created_at
                .cmp(&left.created_at)
                .then_with(|| left.id.cmp(&right.id))
        });
        events.truncate(limit);
        Ok(RelayQueryReport {
            events,
            completed_relays,
        })
    }

    /// Publish concurrently and return only relays that gave a positive `OK`
    /// for the exact event. Connection and acknowledgement share one timeout.
    /// Success requires at least one explicit acceptance. A negative `OK`
    /// with a `duplicate:` reason does not count as a positive acknowledgement.
    pub async fn publish_confirmed(&self, event: &VerifiedEvent) -> Result<Vec<String>> {
        let deadline = Instant::now() + self.query_timeout;
        let results = join_all(self.relays.iter().map(|url| async move {
            let outcome = timeout_at(deadline, async {
                let relay = self.client.relay(url).await.ok()?;
                relay.wait_for_connection(self.query_timeout).await;
                if !relay.is_connected() || Instant::now() >= deadline {
                    return None;
                }
                relay.send_event(event.as_event()).await.ok()
            })
            .await;
            matches!(outcome, Ok(Some(id)) if id == event.as_event().id).then_some(url)
        }))
        .await;
        let mut confirmed = Vec::new();
        for url in results.into_iter().flatten() {
            if !confirmed.contains(url) {
                confirmed.push(url.clone());
            }
        }
        if confirmed.is_empty() {
            return Err(PubsubError::Storage(
                "event was not confirmed by any configured relay".into(),
            ));
        }
        Ok(confirmed)
    }
}

async fn query_one(
    relay: &Relay,
    filters: Vec<Filter>,
    limit: usize,
    duration: Duration,
) -> (Vec<VerifiedEvent>, bool) {
    let deadline = Instant::now() + duration;
    let id = SubscriptionId::generate();
    let mut events = Vec::new();
    let mut seen = HashSet::new();
    let completed = timeout_at(deadline, async {
        relay.wait_for_connection(duration).await;
        let remaining = deadline.saturating_duration_since(Instant::now());
        if !relay.is_connected() || remaining.is_zero() {
            return false;
        }
        let close = SubscribeAutoCloseOptions::default()
            .exit_policy(ReqExitPolicy::ExitOnEOSE)
            .timeout(Some(remaining));
        let mut notifications = relay.notifications();
        if relay
            .subscribe_with_id(
                id.clone(),
                filters.clone(),
                SubscribeOptions::default().close_on(Some(close)),
            )
            .await
            .is_err()
        {
            return false;
        }
        // The SDK auto-closes even if the caller drops this future.
        while let Ok(notification) = notifications.recv().await {
            match notification {
                RelayNotification::Message {
                    message:
                        RelayMessage::Event {
                            subscription_id,
                            event,
                        },
                } if subscription_id.as_ref() == &id && events.len() < limit => {
                    if !seen.contains(&event.id)
                        && filters
                            .iter()
                            .any(|filter| filter_matches_event(filter, &event))
                        && let Ok(event) = VerifiedEvent::try_from(event.into_owned())
                    {
                        seen.insert(event.as_event().id);
                        events.push(event);
                    }
                }
                RelayNotification::Message {
                    message: RelayMessage::EndOfStoredEvents(subscription_id),
                } if subscription_id.as_ref() == &id => return true,
                RelayNotification::Message {
                    message:
                        RelayMessage::Closed {
                            subscription_id, ..
                        },
                } if subscription_id.as_ref() == &id => return false,
                RelayNotification::Shutdown => return false,
                _ => {}
            }
        }
        false
    })
    .await
    .unwrap_or(false);
    (events, completed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::{SinkExt, StreamExt};
    use nostr_sdk::{ClientMessage, Event, EventBuilder, JsonUtil, Keys, Kind};
    use tokio::{net::TcpListener, task::JoinHandle};
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    struct TestRelay {
        url: String,
        task: JoinHandle<()>,
    }

    impl Drop for TestRelay {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    impl TestRelay {
        async fn spawn(stored: Vec<Event>, eose: bool, acknowledgement: Option<bool>) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("ws://{}", listener.local_addr().unwrap());
            let task = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                let mut ws = accept_async(stream).await.unwrap();
                while let Some(Ok(message)) = ws.next().await {
                    let Message::Text(text) = message else {
                        continue;
                    };
                    let replies = match ClientMessage::from_json(text.as_str()).unwrap() {
                        ClientMessage::Req {
                            subscription_id,
                            filters,
                        } => {
                            assert_eq!(filters.len(), 2, "one REQ preserves the OR filters");
                            let id = subscription_id.into_owned();
                            let mut replies = stored
                                .iter()
                                .cloned()
                                .map(|event| RelayMessage::event(id.clone(), event))
                                .collect::<Vec<_>>();
                            // A mismatched EOSE is never evidence of completion.
                            replies.push(RelayMessage::eose(SubscriptionId::new("other")));
                            if eose {
                                replies.push(RelayMessage::eose(id));
                            }
                            replies
                        }
                        ClientMessage::Event(event) => {
                            // Even a positive OK for the wrong event must not count.
                            let other = test_event(Kind::Reaction).id;
                            let mut replies = vec![RelayMessage::ok(other, true, "")];
                            if let Some(accepted) = acknowledgement {
                                let reason = if accepted {
                                    ""
                                } else {
                                    "duplicate: already stored"
                                };
                                replies.push(RelayMessage::ok(event.id, accepted, reason));
                            }
                            replies
                        }
                        _ => Vec::new(),
                    };
                    for reply in replies {
                        ws.send(Message::Text(reply.as_json().into()))
                            .await
                            .unwrap();
                    }
                }
            });
            Self { url, task }
        }
    }

    fn test_event(kind: Kind) -> Event {
        EventBuilder::new(kind, "test")
            .sign_with_keys(&Keys::generate())
            .unwrap()
    }

    #[tokio::test]
    async fn stored_query_tracks_matching_eose_and_retains_partial_events() {
        let event = test_event(Kind::TextNote);
        let mut forged = event.clone();
        forged.content = "wrong signature".to_owned();
        let incomplete = TestRelay::spawn(
            vec![forged, event.clone(), test_event(Kind::Metadata)],
            false,
            None,
        )
        .await;
        let complete = TestRelay::spawn(vec![event.clone()], true, None).await;
        let empty = TestRelay::spawn(Vec::new(), true, None).await;
        let bus = RelayEventBus::new(
            [&incomplete.url, &complete.url, &empty.url],
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        let report = bus
            .query_to_eose(
                vec![
                    Filter::new().kind(Kind::TextNote),
                    Filter::new().kind(Kind::Reaction),
                ],
                QueryOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            report.completed_relays,
            [complete.url.clone(), empty.url.clone()]
        );
        assert_eq!(report.events.len(), 1);
        assert_eq!(report.events[0].event.as_event(), &event);
        assert_eq!(
            report.events[0].source,
            EventSource::relay(incomplete.url.clone())
        );
    }

    #[tokio::test]
    async fn confirmed_publish_counts_only_matching_positive_ack() {
        let accepts = TestRelay::spawn(Vec::new(), false, Some(true)).await;
        let rejects = TestRelay::spawn(Vec::new(), false, Some(false)).await;
        let silent = TestRelay::spawn(Vec::new(), false, None).await;
        let bus = RelayEventBus::new(
            [&accepts.url, &rejects.url, &silent.url],
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        let event = VerifiedEvent::try_from(test_event(Kind::TextNote)).unwrap();
        assert_eq!(
            bus.publish_confirmed(&event).await.unwrap(),
            std::slice::from_ref(&accepts.url)
        );
        let another_reject = TestRelay::spawn(Vec::new(), false, Some(false)).await;
        let no_accepts = RelayEventBus::new([&another_reject.url], Duration::from_secs(1))
            .await
            .unwrap();
        assert!(no_accepts.publish_confirmed(&event).await.is_err());
    }
}
