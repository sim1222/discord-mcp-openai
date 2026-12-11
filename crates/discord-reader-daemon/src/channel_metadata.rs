//! Channel metadata as the web client keeps it: the cache answers for a
//! known channel, and Discord is asked about an unknown channel only when
//! nothing has refused it recently.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use discord_api::{types::Channel, ApiError, DiscordRequest, RequestPriority, SharedDiscordClient};
use discord_store::{Store, StoreError};
use serde_json::Value;

use crate::cache_task;
use crate::credential::CredentialFailure;

/// Why a channel's metadata is not available.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ChannelLookupError {
    /// Discord refused the lookup, now or recently.
    #[error("Discord refused the channel lookup ({})", .0.code)]
    Discord(Box<ApiError>),
    /// Discord answered with something that is not this channel.
    #[error("Discord answered the channel lookup with another channel or no type")]
    InvalidResponse,
}

/// Where a channel's metadata came from.
#[derive(Debug)]
pub(crate) enum MetadataOrigin {
    Cache,
    /// Fetched from Discord now, with the outcome of caching it.
    Discord(Result<(), StoreError>),
}

/// A channel's metadata and its origin.
#[derive(Debug)]
pub(crate) struct ResolvedChannel {
    pub(crate) channel: Channel,
    pub(crate) origin: MetadataOrigin,
}

/// Resolves channel metadata: cache first, then one `GET /channels/{id}`.
///
/// Lookups of one unknown id wait for each other, so they send one request;
/// lookups of different ids never wait for each other. A fetched channel
/// lives in the cache only, so a channel the cache failed to keep is fetched
/// and saved again by the next lookup. A refusal that names the resource
/// (Discord codes 50001, 50013 and 20002, or `404` with 10003 Unknown
/// Channel) is remembered for `refusal_ttl`; any other failure is not.
pub(crate) struct ChannelDirectory {
    client: SharedDiscordClient,
    store: Arc<Store>,
    /// One turn per id being looked up; the map lock is never held across a request.
    turns: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    refusals: Mutex<RememberedRefusals>,
}

impl ChannelDirectory {
    pub(crate) fn new(
        client: SharedDiscordClient,
        store: Arc<Store>,
        refusal_ttl: Duration,
    ) -> Self {
        Self {
            client,
            store,
            turns: Mutex::new(HashMap::new()),
            refusals: Mutex::new(RememberedRefusals::new(refusal_ttl)),
        }
    }

    /// Metadata of `channel_id`, fetching it at `priority` only when the
    /// cache does not know it and Discord has not refused it recently.
    pub(crate) async fn channel(
        &self,
        channel_id: &str,
        priority: RequestPriority,
    ) -> Result<ResolvedChannel, ChannelLookupError> {
        if let Some(channel) = self.cached(channel_id).await {
            return Ok(ResolvedChannel {
                channel,
                origin: MetadataOrigin::Cache,
            });
        }
        let _turn = self.turn(channel_id).await;
        // A lookup that held the turn before this one may have settled it.
        if let Some(channel) = self.cached(channel_id).await {
            return Ok(ResolvedChannel {
                channel,
                origin: MetadataOrigin::Cache,
            });
        }
        if let Some(error) = self.refusals().get(channel_id, Instant::now()) {
            return Err(ChannelLookupError::Discord(Box::new(error)));
        }
        let request = DiscordRequest::GetChannel {
            channel_id: channel_id.to_owned(),
        };
        let answer = match priority {
            RequestPriority::Interactive => self.client.execute_for(&request).await,
            RequestPriority::Background => self.client.execute_for_background(&request).await,
        };
        let value = match answer {
            Ok(value) => value,
            Err(error) => {
                if is_definitive_refusal(&error) {
                    self.refusals()
                        .remember(channel_id, error.clone(), Instant::now());
                }
                return Err(ChannelLookupError::Discord(Box::new(error)));
            }
        };
        let channel = parse_channel(channel_id, value)?;
        let cached = channel.clone();
        let saved = cache_task::run(&self.store, cache_task::PERSIST_BUDGET, move |store| {
            store.upsert_channel(&cached)
        })
        .await;
        if let Err(error) = &saved {
            tracing::warn!(code = error.code(), "fetched channel metadata not cached");
        }
        Ok(ResolvedChannel {
            channel,
            origin: MetadataOrigin::Discord(saved),
        })
    }

    /// Wait for the turn to look up `channel_id`. Turns nobody holds or
    /// waits for any more are dropped here, under the map lock.
    async fn turn(&self, channel_id: &str) -> tokio::sync::OwnedMutexGuard<()> {
        let turn = {
            let mut turns = self.turns.lock().unwrap_or_else(PoisonError::into_inner);
            turns.retain(|_, turn| Arc::strong_count(turn) > 1);
            Arc::clone(turns.entry(channel_id.to_owned()).or_default())
        };
        turn.lock_owned().await
    }

    fn refusals(&self) -> std::sync::MutexGuard<'_, RememberedRefusals> {
        self.refusals.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn cached(&self, channel_id: &str) -> Option<Channel> {
        let id = channel_id.to_owned();
        match cache_task::run(&self.store, cache_task::INTERACTIVE_BUDGET, move |store| {
            store.cached_channel(&id)
        })
        .await
        {
            Ok(channel) => channel,
            Err(error) => {
                tracing::warn!(code = error.code(), "cached channel metadata unreadable");
                None
            }
        }
    }
}

/// Most refusals remembered at once; beyond it the oldest is forgotten first.
const MAX_REMEMBERED_REFUSALS: usize = 4096;

/// Definitive refusals by channel id, each forgotten after `ttl`.
struct RememberedRefusals {
    ttl: Duration,
    entries: HashMap<String, (ApiError, Instant)>,
}

impl RememberedRefusals {
    fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            entries: HashMap::new(),
        }
    }

    fn get(&mut self, channel_id: &str, now: Instant) -> Option<ApiError> {
        let (error, at) = self.entries.get(channel_id)?;
        if now.saturating_duration_since(*at) < self.ttl {
            return Some(error.clone());
        }
        self.entries.remove(channel_id);
        None
    }

    fn remember(&mut self, channel_id: &str, error: ApiError, now: Instant) {
        if self.entries.len() >= MAX_REMEMBERED_REFUSALS {
            let ttl = self.ttl;
            self.entries
                .retain(|_, (_, at)| now.saturating_duration_since(*at) < ttl);
        }
        if self.entries.len() >= MAX_REMEMBERED_REFUSALS {
            let oldest = self
                .entries
                .iter()
                .min_by_key(|(_, (_, at))| *at)
                .map(|(id, _)| id.clone());
            if let Some(oldest) = oldest {
                self.entries.remove(&oldest);
            }
        }
        self.entries.insert(channel_id.to_owned(), (error, now));
    }
}

/// Discord itself refusing this channel: a resource-scoped denial code, or
/// Unknown Channel. A credential failure or a bare `403` (for example from a
/// proxy) says nothing about the channel.
fn is_definitive_refusal(error: &ApiError) -> bool {
    if CredentialFailure::of(error).is_some() {
        return false;
    }
    let unknown_channel = error.http_status == Some(404) && error.discord_code == Some(10003);
    unknown_channel || discord_api::error::denies_resource(&serde_json::json!(error))
}

fn parse_channel(channel_id: &str, value: Value) -> Result<Channel, ChannelLookupError> {
    if value.get("type").and_then(Value::as_i64).is_none() {
        return Err(ChannelLookupError::InvalidResponse);
    }
    let channel: Channel =
        serde_json::from_value(value).map_err(|_| ChannelLookupError::InvalidResponse)?;
    if channel.id != channel_id {
        return Err(ChannelLookupError::InvalidResponse);
    }
    Ok(channel)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::tests::spawn_mock;
    use crate::traffic_policy::TrafficPolicy;
    use std::collections::VecDeque;

    fn directory(base: &str) -> (ChannelDirectory, Arc<Store>) {
        directory_remembering(base, TrafficPolicy::DEFAULT_INVENTORY_REFRESH_INTERVAL)
    }

    fn directory_remembering(
        base: &str,
        refusal_ttl: std::time::Duration,
    ) -> (ChannelDirectory, Arc<Store>) {
        let client = discord_api::DiscordClient::with_options(
            discord_api::Token::new("test-token").unwrap(),
            discord_api::TokenKind::User,
            base.to_string(),
            2,
        )
        .unwrap();
        let store = Arc::new(Store::open_in_memory().unwrap());
        (
            ChannelDirectory::new(Arc::new(client), Arc::clone(&store), refusal_ttl),
            store,
        )
    }

    fn channel_gets(requests: &[String]) -> usize {
        requests
            .iter()
            .filter(|line| line.starts_with("GET ") && line.contains("/channels/"))
            .count()
    }

    #[tokio::test]
    async fn a_known_channel_is_answered_from_the_cache_without_a_request() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (directory, store) = directory(&mock.base);
        store
            .upsert_channel(&Channel {
                id: "200".into(),
                guild_id: Some("42".into()),
                kind: 0,
                ..Channel::default()
            })
            .unwrap();
        for priority in [RequestPriority::Interactive, RequestPriority::Background] {
            let resolved = directory.channel("200", priority).await.unwrap();
            assert_eq!(resolved.channel.guild_id.as_deref(), Some("42"));
            assert!(matches!(resolved.origin, MetadataOrigin::Cache));
        }
        assert!(mock.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn an_unknown_channel_is_fetched_once_and_cached() {
        let mock = spawn_mock(VecDeque::from([(
            200,
            r#"{"id":"300","type":11,"guild_id":"42","parent_id":"200"}"#.to_string(),
        )]))
        .await;
        let (directory, store) = directory(&mock.base);
        let first = directory
            .channel("300", RequestPriority::Interactive)
            .await
            .unwrap();
        assert!(matches!(first.origin, MetadataOrigin::Discord(Ok(()))));
        assert_eq!(store.cached_channel("300").unwrap().unwrap().kind, 11);
        for _ in 0..3 {
            let again = directory
                .channel("300", RequestPriority::Background)
                .await
                .unwrap();
            assert_eq!(again.channel.parent_id.as_deref(), Some("200"));
        }
        assert_eq!(channel_gets(&mock.requests.lock().unwrap()), 1);
    }

    #[tokio::test]
    async fn concurrent_lookups_of_one_unknown_channel_send_one_request() {
        let mock = spawn_mock(VecDeque::from([(
            200,
            r#"{"id":"300","type":0,"guild_id":"42"}"#.to_string(),
        )]))
        .await;
        let (directory, _) = directory(&mock.base);
        let (a, b) = tokio::join!(
            directory.channel("300", RequestPriority::Interactive),
            directory.channel("300", RequestPriority::Interactive)
        );
        assert_eq!(a.unwrap().channel.id, "300");
        assert_eq!(b.unwrap().channel.id, "300");
        assert_eq!(channel_gets(&mock.requests.lock().unwrap()), 1);
    }

    #[tokio::test]
    async fn only_resource_refusals_are_remembered_and_retryable_failures_are_not() {
        let mock = spawn_mock(VecDeque::from([
            (
                404,
                r#"{"code":10003,"message":"Unknown Channel"}"#.to_string(),
            ),
            (
                403,
                r#"{"code":50001,"message":"Missing Access"}"#.to_string(),
            ),
            // A 403 without a Discord code, for example from a proxy.
            (403, r#"{"message":"Forbidden"}"#.to_string()),
            (200, r#"{"id":"420","type":0}"#.to_string()),
            (404, r#"{"message":"404: Not Found","code":0}"#.to_string()),
            (200, r#"{"id":"430","type":0}"#.to_string()),
            (500, r#"{"message":"oops"}"#.to_string()),
            (200, r#"{"id":"500","type":0}"#.to_string()),
        ]))
        .await;
        let (directory, _) = directory(&mock.base);
        for (id, status) in [("400", 404), ("410", 403)] {
            for _ in 0..2 {
                let Err(ChannelLookupError::Discord(error)) =
                    directory.channel(id, RequestPriority::Interactive).await
                else {
                    panic!("{status} expected");
                };
                assert_eq!(error.http_status, Some(status));
            }
        }
        for id in ["420", "430", "500"] {
            assert!(directory
                .channel(id, RequestPriority::Interactive)
                .await
                .is_err());
            directory
                .channel(id, RequestPriority::Interactive)
                .await
                .unwrap();
        }
        let requests = mock.requests.lock().unwrap().clone();
        assert_eq!(channel_gets(&requests), 8, "{requests:?}");
    }

    #[tokio::test]
    async fn a_remembered_refusal_is_asked_again_after_its_time() {
        let mock = spawn_mock(VecDeque::from([
            (
                403,
                r#"{"code":50001,"message":"Missing Access"}"#.to_string(),
            ),
            (200, r#"{"id":"400","type":0}"#.to_string()),
        ]))
        .await;
        let (directory, _) = directory_remembering(&mock.base, std::time::Duration::ZERO);
        assert!(directory
            .channel("400", RequestPriority::Interactive)
            .await
            .is_err());
        directory
            .channel("400", RequestPriority::Interactive)
            .await
            .unwrap();
        assert_eq!(channel_gets(&mock.requests.lock().unwrap()), 2);
    }

    #[tokio::test]
    async fn a_credential_failure_is_not_a_refusal_to_remember() {
        let mock = spawn_mock(VecDeque::from([(
            401,
            r#"{"code":0,"message":"401: Unauthorized"}"#.to_string(),
        )]))
        .await;
        let (directory, _) = directory(&mock.base);
        let Err(ChannelLookupError::Discord(error)) =
            directory.channel("400", RequestPriority::Interactive).await
        else {
            panic!("401 expected");
        };
        assert!(CredentialFailure::of(&error).is_some(), "{error:?}");
        assert!(!is_definitive_refusal(&error));
    }

    #[tokio::test]
    async fn a_slow_lookup_does_not_hold_up_another_channel() {
        let arrived = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let route: crate::api::tests::Route = {
            let (arrived, release) = (Arc::clone(&arrived), Arc::clone(&release));
            Arc::new(move |line: String| {
                let (arrived, release) = (Arc::clone(&arrived), Arc::clone(&release));
                Box::pin(async move {
                    if line.contains("/channels/300 ") {
                        arrived.notify_one();
                        release.notified().await;
                        (200, r#"{"id":"300","type":0}"#.to_string())
                    } else {
                        (200, r#"{"id":"400","type":0}"#.to_string())
                    }
                })
            })
        };
        let mock = crate::api::tests::spawn_routed_mock(route).await;
        let (directory, _) = directory(&mock.base);
        let directory = Arc::new(directory);
        let slow = tokio::spawn({
            let directory = Arc::clone(&directory);
            async move {
                directory
                    .channel("300", RequestPriority::Background)
                    .await
                    .map(|resolved| resolved.channel.id)
            }
        });
        arrived.notified().await;
        let other = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            directory.channel("400", RequestPriority::Interactive),
        )
        .await
        .expect("a lookup of 400 waited for the lookup of 300")
        .unwrap();
        assert_eq!(other.channel.id, "400");
        release.notify_one();
        assert_eq!(slow.await.unwrap().unwrap(), "300");
    }

    /// A mock whose first `GET /channels/300` waits for `release` and then
    /// answers `first`; later ones answer the channel at once.
    fn first_lookup_waits(
        arrived: &Arc<tokio::sync::Notify>,
        release: &Arc<tokio::sync::Notify>,
        first: &'static str,
    ) -> crate::api::tests::Route {
        let (arrived, release) = (Arc::clone(arrived), Arc::clone(release));
        let seen = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        Arc::new(move |_line: String| {
            let (arrived, release, seen) = (
                Arc::clone(&arrived),
                Arc::clone(&release),
                Arc::clone(&seen),
            );
            Box::pin(async move {
                if seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    arrived.notify_one();
                    release.notified().await;
                    (200, first.to_string())
                } else {
                    (200, r#"{"id":"300","type":0}"#.to_string())
                }
            })
        })
    }

    fn turns_held(directory: &ChannelDirectory) -> Vec<usize> {
        directory
            .turns
            .lock()
            .unwrap()
            .values()
            .map(|turn| Arc::strong_count(turn) - 1)
            .filter(|holders| *holders > 0)
            .collect()
    }

    #[tokio::test]
    async fn a_lookup_cancelled_while_holding_the_turn_gives_it_up() {
        let (arrived, release) = (
            Arc::new(tokio::sync::Notify::new()),
            Arc::new(tokio::sync::Notify::new()),
        );
        let mock = crate::api::tests::spawn_routed_mock(first_lookup_waits(
            &arrived,
            &release,
            r#"{"id":"300","type":0}"#,
        ))
        .await;
        let (directory, _) = directory(&mock.base);
        let directory = Arc::new(directory);
        let holding = tokio::spawn({
            let directory = Arc::clone(&directory);
            async move { directory.channel("300", RequestPriority::Background).await }
        });
        arrived.notified().await;
        holding.abort();
        assert!(holding.await.unwrap_err().is_cancelled());
        assert!(turns_held(&directory).is_empty());

        let next = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            directory.channel("300", RequestPriority::Interactive),
        )
        .await
        .expect("the cancelled lookup kept its turn")
        .unwrap();
        assert_eq!(next.channel.id, "300");
        assert!(matches!(next.origin, MetadataOrigin::Discord(Ok(()))));
        release.notify_one();
    }

    #[tokio::test]
    async fn a_lookup_cancelled_while_waiting_for_the_turn_leaves_it_to_the_others() {
        let (arrived, release) = (
            Arc::new(tokio::sync::Notify::new()),
            Arc::new(tokio::sync::Notify::new()),
        );
        // The first answer names another channel, so nothing is cached or remembered.
        let mock = crate::api::tests::spawn_routed_mock(first_lookup_waits(
            &arrived,
            &release,
            r#"{"id":"999","type":0}"#,
        ))
        .await;
        let (directory, _) = directory(&mock.base);
        let directory = Arc::new(directory);
        let lookup = |priority| {
            let directory = Arc::clone(&directory);
            tokio::spawn(async move { directory.channel("300", priority).await })
        };
        let holding = lookup(RequestPriority::Background);
        arrived.notified().await;
        let waiting = lookup(RequestPriority::Interactive);
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while turns_held(&directory) != [2] {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the second lookup never waited for the turn");
        waiting.abort();
        assert!(waiting.await.unwrap_err().is_cancelled());
        assert_eq!(turns_held(&directory), [1]);

        release.notify_one();
        assert!(matches!(
            holding.await.unwrap(),
            Err(ChannelLookupError::InvalidResponse)
        ));
        let next = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            directory.channel("300", RequestPriority::Interactive),
        )
        .await
        .expect("the turn was lost with the cancelled waiter")
        .unwrap();
        assert_eq!(next.channel.id, "300");
        assert_eq!(channel_gets(&mock.requests.lock().unwrap()), 2);
    }

    fn refusal() -> ApiError {
        ApiError::from_discord_error(
            &discord_api::DiscordError::Api {
                status: 403,
                body: r#"{"code":50001,"message":"Missing Access"}"#.into(),
            },
            None,
        )
    }

    #[test]
    fn a_full_memo_forgets_expired_refusals_before_the_oldest_fresh_one() {
        let start = Instant::now();
        let ttl = Duration::from_secs(100);
        let mut memo = RememberedRefusals::new(ttl);
        for n in 0..10 {
            memo.remember(&format!("old{n}"), refusal(), start);
        }
        for n in 10..MAX_REMEMBERED_REFUSALS {
            memo.remember(
                &format!("fresh{n}"),
                refusal(),
                start + Duration::from_secs(200),
            );
        }
        assert_eq!(memo.entries.len(), MAX_REMEMBERED_REFUSALS);

        let now = start + Duration::from_secs(250);
        memo.remember("new", refusal(), now);
        assert_eq!(memo.entries.len(), MAX_REMEMBERED_REFUSALS - 9);
        assert!(memo.get("fresh10", now).is_some());
        assert!(memo.get("new", now).is_some());
    }

    #[test]
    fn a_full_memo_of_fresh_refusals_forgets_the_oldest() {
        let start = Instant::now();
        let mut memo = RememberedRefusals::new(Duration::from_secs(3600));
        for n in 0..MAX_REMEMBERED_REFUSALS {
            memo.remember(
                &format!("c{n}"),
                refusal(),
                start + Duration::from_millis(n as u64),
            );
        }
        let now = start + Duration::from_secs(5);
        memo.remember("new", refusal(), now);
        assert_eq!(memo.entries.len(), MAX_REMEMBERED_REFUSALS);
        assert!(memo.get("c0", now).is_none());
        assert!(memo.get("c1", now).is_some());
        assert!(memo.get("new", now).is_some());
    }

    #[tokio::test]
    async fn a_channel_the_cache_did_not_keep_is_saved_by_the_next_lookup() {
        let mock = spawn_mock(VecDeque::from([
            (
                200,
                r#"{"id":"300","type":11,"parent_id":"200"}"#.to_string(),
            ),
            (
                200,
                r#"{"id":"300","type":11,"parent_id":"200"}"#.to_string(),
            ),
        ]))
        .await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite");
        let store = Arc::new(Store::open(&path).unwrap());
        let raw = rusqlite::Connection::open(&path).unwrap();
        raw.execute_batch(
            "CREATE TRIGGER refuse_channels BEFORE INSERT ON channels BEGIN SELECT RAISE(ABORT,'refused'); END;",
        )
        .unwrap();
        let client = discord_api::DiscordClient::with_options(
            discord_api::Token::new("test-token").unwrap(),
            discord_api::TokenKind::User,
            mock.base.clone(),
            2,
        )
        .unwrap();
        let directory = ChannelDirectory::new(
            Arc::new(client),
            Arc::clone(&store),
            TrafficPolicy::DEFAULT_INVENTORY_REFRESH_INTERVAL,
        );
        let first = directory
            .channel("300", RequestPriority::Interactive)
            .await
            .unwrap();
        assert!(matches!(first.origin, MetadataOrigin::Discord(Err(_))));
        raw.execute_batch("DROP TRIGGER refuse_channels;").unwrap();
        let second = directory
            .channel("300", RequestPriority::Interactive)
            .await
            .unwrap();
        assert!(matches!(second.origin, MetadataOrigin::Discord(Ok(()))));
        assert_eq!(store.cached_channel("300").unwrap().unwrap().kind, 11);
        let third = directory
            .channel("300", RequestPriority::Interactive)
            .await
            .unwrap();
        assert!(matches!(third.origin, MetadataOrigin::Cache));
        assert_eq!(channel_gets(&mock.requests.lock().unwrap()), 2);
    }

    #[tokio::test]
    async fn an_answer_for_another_channel_or_without_a_type_is_invalid() {
        let mock = spawn_mock(VecDeque::from([
            (200, r#"{"id":"999","type":0}"#.to_string()),
            (200, r#"{"id":"300"}"#.to_string()),
        ]))
        .await;
        let (directory, store) = directory(&mock.base);
        for _ in 0..2 {
            assert!(matches!(
                directory.channel("300", RequestPriority::Interactive).await,
                Err(ChannelLookupError::InvalidResponse)
            ));
        }
        assert!(store.cached_channel("300").unwrap().is_none());
    }
}
