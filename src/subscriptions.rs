use std::{
    collections::{BTreeMap, VecDeque},
    convert::Infallible,
    sync::Arc,
    time::Duration,
};

use axum::{
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{
        IntoResponse, Response, Sse,
        sse::{Event as SseEvent, KeepAlive},
    },
};
use hmac::{Hmac, Mac};
use jieba_rs::Jieba;
use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, params};
use sha2::Sha256;
use tokio::sync::{Notify, broadcast, watch};

use crate::{
    AppState,
    config::{random_hex, validate_env_name},
    db::Db,
    error::{Error, Result},
    inbox::{
        EVENT_COLUMNS, check_account, check_chat_type, check_limit, check_policy, check_source,
        latest, now_ms, segment, validate_key,
    },
    types::{
        DELIVERY_STATUSES, DeliveriesQuery, InboxEvent, InboxQuery, NewSubscription, StreamQuery,
        Subscription, SubscriptionDelivery, SubscriptionPatch,
    },
};

const MAX_PUSH_ATTEMPTS: i64 = 8;

#[derive(Clone, Debug)]
struct FilterSpec {
    source: Option<String>,
    account: Option<String>,
    conversation_id: Option<String>,
    chat_type: Option<String>,
    policy: Option<String>,
    exclude_policy: Option<String>,
    keyword: Option<String>,
}

impl FilterSpec {
    fn matches(&self, event: &InboxEvent, jieba: Option<&Jieba>) -> bool {
        if let Some(source) = &self.source
            && event.source != *source
        {
            return false;
        }
        if let Some(account) = &self.account
            && event.account.as_deref().unwrap_or("") != account
        {
            return false;
        }
        if let Some(cid) = &self.conversation_id
            && event.event.conversation_id.as_deref() != Some(cid.as_str())
        {
            return false;
        }
        if let Some(chat_type) = &self.chat_type
            && event.event.chat_type != *chat_type
        {
            return false;
        }
        if let Some(policy) = &self.policy
            && event.policy != *policy
        {
            return false;
        }
        if let Some(exclude) = &self.exclude_policy
            && event.policy == *exclude
        {
            return false;
        }
        if let Some(keyword) = self
            .keyword
            .as_deref()
            .map(str::trim)
            .filter(|k| !k.is_empty())
        {
            let haystack = [
                event.event.title.as_deref(),
                Some(event.event.body.as_str()),
                event.event.conversation_title.as_deref(),
                event.conversation_alias.as_deref(),
                event.display_title.as_deref(),
                event.event.sender_name.as_deref(),
            ]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>()
            .join("\n")
            .to_lowercase();
            let needle = keyword.to_lowercase();
            if haystack.contains(&needle) {
                return true;
            }
            if let Some(jieba) = jieba {
                let tokens = segment(jieba, keyword, false);
                if !tokens.is_empty()
                    && tokens
                        .iter()
                        .all(|token| haystack.contains(&token.to_lowercase()))
                {
                    return true;
                }
            }
            return false;
        }
        true
    }
}

pub(crate) fn enqueue_matching_deliveries(
    tx: &Connection,
    event: &InboxEvent,
    now: i64,
) -> rusqlite::Result<usize> {
    let mut stmt = tx.prepare_cached(
        "SELECT id, source, account, conversation_id, chat_type, policy, exclude_policy, keyword
         FROM subscriptions WHERE enabled = 1 ORDER BY id",
    )?;
    let rows = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                FilterSpec {
                    source: row.get(1)?,
                    account: row.get(2)?,
                    conversation_id: row.get(3)?,
                    chat_type: row.get(4)?,
                    policy: row.get(5)?,
                    exclude_policy: row.get(6)?,
                    keyword: row.get(7)?,
                },
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut enqueued = 0;
    for (sub_id, spec) in rows {
        if spec.matches(event, None) {
            enqueued += tx.execute(
                "INSERT OR IGNORE INTO subscription_deliveries (
                   subscription_id, event_id, status, attempts, next_retry_at_ms,
                   created_at_ms, updated_at_ms
                 ) VALUES (?1, ?2, 'pending', 0, 0, ?3, ?3)",
                params![sub_id, event.id, now],
            )?;
        }
    }
    Ok(enqueued)
}

fn validate_target_url(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    let url = reqwest::Url::parse(trimmed)
        .map_err(|_| Error::bad_request("target_url must be a valid URL"))?;
    let loopback = url.host_str().is_some_and(|host| {
        host == "localhost"
            || host
                .trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
    });
    let allowed_scheme = url.scheme() == "https" || (url.scheme() == "http" && loopback);
    if !allowed_scheme
        || url.host_str().is_none()
        || url.port() == Some(0)
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(Error::bad_request(
            "target_url must use HTTPS or loopback HTTP without credentials or fragment",
        ));
    }
    Ok(trimmed.to_owned())
}

fn validate_subscription_name(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 128 || trimmed.chars().any(char::is_control) {
        return Err(Error::bad_request(
            "name must be nonempty, at most 128 bytes, and contain no control characters",
        ));
    }
    Ok(trimmed.to_owned())
}

fn validate_bearer_token(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || !trimmed
            .bytes()
            .all(|byte| byte.is_ascii_graphic() && byte != b',')
    {
        return Err(Error::bad_request(
            "bearer_token must be a single HTTP Bearer credential",
        ));
    }
    Ok(trimmed.to_owned())
}

fn validate_signing_secret(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 512 || trimmed.chars().any(char::is_control) {
        return Err(Error::bad_request(
            "signing_secret must be nonempty, at most 512 bytes, and contain no control characters",
        ));
    }
    Ok(trimmed.to_owned())
}

fn validate_secret_pair(label: &str, direct: Option<&str>, env_name: Option<&str>) -> Result<()> {
    if direct.is_some() && env_name.is_some() {
        return Err(Error::bad_request(format!(
            "Specify either {label} or {label}_env, not both"
        )));
    }
    if let Some(env) = env_name {
        validate_env_name(env).map_err(Error::bad_request)?;
    }
    Ok(())
}

fn validate_filters(
    source: Option<&str>,
    account: Option<&str>,
    conversation_id: Option<&str>,
    chat_type: Option<&str>,
    policy: Option<&str>,
    exclude_policy: Option<&str>,
    keyword: Option<&str>,
) -> Result<()> {
    if let Some(source) = source {
        check_source(source)?;
    }
    if let Some(account) = account {
        check_account(account)?;
    }
    if let Some(cid) = conversation_id {
        validate_key("conversation_id", cid)?;
    }
    if let Some(chat_type) = chat_type {
        check_chat_type(chat_type)?;
    }
    if let Some(policy) = policy {
        check_policy(policy)?;
    }
    if let Some(exclude_policy) = exclude_policy {
        check_policy(exclude_policy)?;
    }
    if let Some(keyword) = keyword
        && (keyword.trim().is_empty()
            || keyword.len() > 1024
            || keyword.chars().any(char::is_control))
    {
        return Err(Error::bad_request(
            "keyword must be nonempty, at most 1024 bytes, and contain no control characters",
        ));
    }
    Ok(())
}

const SUBSCRIPTION_SELECT: &str = "
SELECT
  s.id, s.name, s.enabled, s.target_url,
  s.bearer_token IS NOT NULL, s.bearer_token_env,
  s.signing_secret IS NOT NULL, s.signing_secret_env,
  s.source, s.account, s.conversation_id, s.chat_type,
  s.policy, s.exclude_policy, s.keyword, s.last_event_id,
  (SELECT COUNT(*) FROM subscription_deliveries d WHERE d.subscription_id = s.id AND d.status = 'pending'),
  (SELECT COUNT(*) FROM subscription_deliveries d WHERE d.subscription_id = s.id AND d.status = 'dead_letter'),
  s.created_at_ms, s.updated_at_ms
FROM subscriptions s";

fn subscription_row(row: &Row<'_>) -> rusqlite::Result<Subscription> {
    let has_direct_bearer: bool = row.get(4)?;
    let bearer_token_env: Option<String> = row.get(5)?;
    let has_direct_signing: bool = row.get(6)?;
    let signing_secret_env: Option<String> = row.get(7)?;
    Ok(Subscription {
        id: row.get(0)?,
        name: row.get(1)?,
        enabled: row.get::<_, i64>(2)? != 0,
        target_url: row.get(3)?,
        has_bearer_token: has_direct_bearer || bearer_token_env.is_some(),
        bearer_token_env,
        has_signing_secret: has_direct_signing || signing_secret_env.is_some(),
        signing_secret_env,
        source: row.get(8)?,
        account: row.get(9)?,
        conversation_id: row.get(10)?,
        chat_type: row.get(11)?,
        policy: row.get(12)?,
        exclude_policy: row.get(13)?,
        keyword: row.get(14)?,
        last_event_id: row.get(15)?,
        pending_count: row.get(16)?,
        dead_letter_count: row.get(17)?,
        created_at_ms: row.get(18)?,
        updated_at_ms: row.get(19)?,
    })
}

fn find_subscription_id(conn: &Connection, id_or_name: &str) -> Result<String> {
    conn.prepare_cached("SELECT id FROM subscriptions WHERE id = ?1 OR name = ?1")?
        .query_row([id_or_name], |row| row.get(0))
        .optional()?
        .ok_or_else(|| Error::not_found("Subscription not found"))
}

fn load_subscription(conn: &Connection, id: &str) -> Result<Subscription> {
    conn.prepare_cached(&format!("{SUBSCRIPTION_SELECT} WHERE s.id = ?"))?
        .query_row([id], subscription_row)
        .optional()?
        .ok_or_else(|| Error::not_found("Subscription not found"))
}

impl Db {
    pub async fn create_subscription(&self, input: NewSubscription) -> Result<Subscription> {
        let name = validate_subscription_name(&input.name)?;
        let target_url = validate_target_url(&input.target_url)?;
        let bearer_token = input
            .bearer_token
            .as_deref()
            .map(validate_bearer_token)
            .transpose()?;
        let signing_secret = input
            .signing_secret
            .as_deref()
            .map(validate_signing_secret)
            .transpose()?;
        validate_secret_pair(
            "bearer_token",
            bearer_token.as_deref(),
            input.bearer_token_env.as_deref(),
        )?;
        validate_secret_pair(
            "signing_secret",
            signing_secret.as_deref(),
            input.signing_secret_env.as_deref(),
        )?;
        validate_filters(
            input.source.as_deref(),
            input.account.as_deref(),
            input.conversation_id.as_deref(),
            input.chat_type.as_deref(),
            input.policy.as_deref(),
            input.exclude_policy.as_deref(),
            input.keyword.as_deref(),
        )?;
        let id = format!("sub_{}", random_hex(12).map_err(Error::internal)?);
        let enabled = i64::from(input.enabled.unwrap_or(true));
        let now = now_ms();
        self.run(move |conn, _| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let cursor = latest(&tx)?;
            let inserted = tx.execute(
                "INSERT INTO subscriptions (
                   id, name, enabled, target_url, bearer_token, bearer_token_env,
                   signing_secret, signing_secret_env, source, account, conversation_id,
                   chat_type, policy, exclude_policy, keyword, last_event_id,
                   created_at_ms, updated_at_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?17)",
                params![
                    id,
                    name,
                    enabled,
                    target_url,
                    bearer_token,
                    input.bearer_token_env,
                    signing_secret,
                    input.signing_secret_env,
                    input.source,
                    input.account,
                    input.conversation_id,
                    input.chat_type,
                    input.policy,
                    input.exclude_policy,
                    input.keyword.map(|k| k.trim().to_owned()),
                    cursor,
                    now,
                ],
            );
            if let Err(err) = inserted {
                if matches!(
                    err.sqlite_error_code(),
                    Some(rusqlite::ErrorCode::ConstraintViolation)
                ) {
                    return Err(Error::new(
                        StatusCode::CONFLICT,
                        "subscription_exists",
                        "Subscription name already exists",
                    ));
                }
                return Err(err.into());
            }
            let created = load_subscription(&tx, &id)?;
            tx.commit()?;
            Ok(created)
        })
        .await
    }

    pub async fn list_subscriptions(&self) -> Result<Vec<Subscription>> {
        self.run(|conn, _| {
            let mut stmt = conn.prepare_cached(&format!(
                "{SUBSCRIPTION_SELECT} ORDER BY s.created_at_ms ASC, s.id ASC"
            ))?;
            let rows = stmt.query_map([], subscription_row)?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    pub async fn get_subscription(&self, id_or_name: String) -> Result<Subscription> {
        validate_key("subscription", &id_or_name)?;
        self.run(move |conn, _| {
            let id = find_subscription_id(conn, &id_or_name)?;
            load_subscription(conn, &id)
        })
        .await
    }

    pub async fn patch_subscription(
        &self,
        id_or_name: String,
        patch: SubscriptionPatch,
    ) -> Result<Subscription> {
        validate_key("subscription", &id_or_name)?;
        let target_url = patch
            .target_url
            .as_deref()
            .map(validate_target_url)
            .transpose()?;
        let bearer_token = match patch.bearer_token {
            None => None,
            Some(None) => Some(None),
            Some(Some(val)) => Some(Some(validate_bearer_token(&val)?)),
        };
        let signing_secret = match patch.signing_secret {
            None => None,
            Some(None) => Some(None),
            Some(Some(val)) => Some(Some(validate_signing_secret(&val)?)),
        };
        if let Some(Some(env)) = &patch.bearer_token_env {
            validate_env_name(env).map_err(Error::bad_request)?;
        }
        if let Some(Some(env)) = &patch.signing_secret_env {
            validate_env_name(env).map_err(Error::bad_request)?;
        }
        validate_filters(
            patch.source.as_ref().and_then(|v| v.as_deref()),
            patch.account.as_ref().and_then(|v| v.as_deref()),
            patch.conversation_id.as_ref().and_then(|v| v.as_deref()),
            patch.chat_type.as_ref().and_then(|v| v.as_deref()),
            patch.policy.as_ref().and_then(|v| v.as_deref()),
            patch.exclude_policy.as_ref().and_then(|v| v.as_deref()),
            patch.keyword.as_ref().and_then(|v| v.as_deref()),
        )?;
        let now = now_ms();
        self.run(move |conn, _| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let id = find_subscription_id(&tx, &id_or_name)?;
            let (cur_bt, cur_bt_env, cur_ss, cur_ss_env): (
                Option<String>,
                Option<String>,
                Option<String>,
                Option<String>,
            ) = tx.query_row(
                "SELECT bearer_token, bearer_token_env, signing_secret, signing_secret_env
                 FROM subscriptions WHERE id = ?",
                [&id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )?;
            let next_bt = bearer_token.unwrap_or(cur_bt);
            let next_bt_env = patch.bearer_token_env.unwrap_or(cur_bt_env);
            let next_ss = signing_secret.unwrap_or(cur_ss);
            let next_ss_env = patch.signing_secret_env.unwrap_or(cur_ss_env);
            validate_secret_pair("bearer_token", next_bt.as_deref(), next_bt_env.as_deref())?;
            validate_secret_pair("signing_secret", next_ss.as_deref(), next_ss_env.as_deref())?;

            tx.execute(
                "UPDATE subscriptions SET
                   enabled = COALESCE(?1, enabled),
                   target_url = COALESCE(?2, target_url),
                   bearer_token = ?3,
                   bearer_token_env = ?4,
                   signing_secret = ?5,
                   signing_secret_env = ?6,
                   source = CASE WHEN ?7 THEN ?8 ELSE source END,
                   account = CASE WHEN ?9 THEN ?10 ELSE account END,
                   conversation_id = CASE WHEN ?11 THEN ?12 ELSE conversation_id END,
                   chat_type = CASE WHEN ?13 THEN ?14 ELSE chat_type END,
                   policy = CASE WHEN ?15 THEN ?16 ELSE policy END,
                   exclude_policy = CASE WHEN ?17 THEN ?18 ELSE exclude_policy END,
                   keyword = CASE WHEN ?19 THEN ?20 ELSE keyword END,
                   updated_at_ms = MAX(?21, updated_at_ms)
                 WHERE id = ?22",
                params![
                    patch.enabled.map(i64::from),
                    target_url,
                    next_bt,
                    next_bt_env,
                    next_ss,
                    next_ss_env,
                    patch.source.is_some(),
                    patch.source.flatten(),
                    patch.account.is_some(),
                    patch.account.flatten(),
                    patch.conversation_id.is_some(),
                    patch.conversation_id.flatten(),
                    patch.chat_type.is_some(),
                    patch.chat_type.flatten(),
                    patch.policy.is_some(),
                    patch.policy.flatten(),
                    patch.exclude_policy.is_some(),
                    patch.exclude_policy.flatten(),
                    patch.keyword.is_some(),
                    patch.keyword.flatten().map(|k| k.trim().to_owned()),
                    now,
                    id,
                ],
            )?;
            let updated = load_subscription(&tx, &id)?;
            tx.commit()?;
            Ok(updated)
        })
        .await
    }

    pub async fn delete_subscription(&self, id_or_name: String) -> Result<()> {
        validate_key("subscription", &id_or_name)?;
        self.run(move |conn, _| {
            let id = find_subscription_id(conn, &id_or_name)?;
            conn.execute("DELETE FROM subscriptions WHERE id = ?", [&id])?;
            Ok(())
        })
        .await
    }

    pub async fn subscription_deliveries(
        &self,
        id_or_name: String,
        query: DeliveriesQuery,
    ) -> Result<Vec<SubscriptionDelivery>> {
        validate_key("subscription", &id_or_name)?;
        let limit = check_limit(query.limit, 50)?;
        if let Some(status) = &query.status
            && !DELIVERY_STATUSES.contains(&status.as_str())
        {
            return Err(Error::bad_request("Unknown delivery status"));
        }
        self.run(move |conn, _| {
            let id = find_subscription_id(conn, &id_or_name)?;
            let sql = if query.status.is_some() {
                "SELECT id, subscription_id, event_id, status, attempts, next_retry_at_ms,
                        last_http_status, last_error, created_at_ms, updated_at_ms
                 FROM subscription_deliveries
                 WHERE subscription_id = ?1 AND status = ?2
                 ORDER BY id DESC LIMIT ?3"
            } else {
                "SELECT id, subscription_id, event_id, status, attempts, next_retry_at_ms,
                        last_http_status, last_error, created_at_ms, updated_at_ms
                 FROM subscription_deliveries
                 WHERE subscription_id = ?1
                 ORDER BY id DESC LIMIT ?2"
            };
            let mut stmt = conn.prepare_cached(sql)?;
            let map_row = |row: &Row<'_>| {
                Ok(SubscriptionDelivery {
                    id: row.get(0)?,
                    subscription_id: row.get(1)?,
                    event_id: row.get(2)?,
                    status: row.get(3)?,
                    attempts: row.get(4)?,
                    next_retry_at_ms: row.get(5)?,
                    last_http_status: row.get(6)?,
                    last_error: row.get(7)?,
                    created_at_ms: row.get(8)?,
                    updated_at_ms: row.get(9)?,
                })
            };
            let rows = if let Some(status) = query.status {
                stmt.query_map(params![id, status, limit as i64], map_row)?
                    .collect::<rusqlite::Result<Vec<_>>>()?
            } else {
                stmt.query_map(params![id, limit as i64], map_row)?
                    .collect::<rusqlite::Result<Vec<_>>>()?
            };
            Ok(rows)
        })
        .await
    }

    pub async fn replay_subscription(&self, id_or_name: String) -> Result<usize> {
        validate_key("subscription", &id_or_name)?;
        let now = now_ms();
        self.run(move |conn, _| {
            let id = find_subscription_id(conn, &id_or_name)?;
            let updated = conn.execute(
                "UPDATE subscription_deliveries
                 SET status = 'pending', attempts = 0, next_retry_at_ms = 0,
                     last_http_status = NULL, last_error = NULL, updated_at_ms = ?1
                 WHERE subscription_id = ?2 AND status = 'dead_letter'",
                params![now, id],
            )?;
            Ok(updated)
        })
        .await
    }
}

struct DueDelivery {
    delivery_id: i64,
    subscription_id: String,
    subscription_name: String,
    target_url: String,
    bearer_token: Option<String>,
    bearer_token_env: Option<String>,
    signing_secret: Option<String>,
    signing_secret_env: Option<String>,
    attempts: i64,
    event: InboxEvent,
}

async fn next_due_delivery(db: &Db, now: i64) -> Result<Option<DueDelivery>> {
    db.run(move |conn, _| {
        let sql = format!(
            "SELECT d.id, d.subscription_id, s.name, s.target_url,
                    s.bearer_token, s.bearer_token_env,
                    s.signing_secret, s.signing_secret_env, d.attempts,
                    {EVENT_COLUMNS}
             FROM subscription_deliveries d
             JOIN subscriptions s ON s.id = d.subscription_id
             JOIN inbox_events i ON i.id = d.event_id
             LEFT JOIN conversations c
               ON c.source = i.source AND c.account = i.account AND c.conversation_id = i.conversation_id
             WHERE d.status = 'pending' AND s.enabled = 1 AND d.next_retry_at_ms <= ?
             ORDER BY d.next_retry_at_ms ASC, d.id ASC
             LIMIT 1"
        );
        conn.prepare_cached(&sql)?
            .query_row([now], |row| {
                Ok(DueDelivery {
                    delivery_id: row.get(0)?,
                    subscription_id: row.get(1)?,
                    subscription_name: row.get(2)?,
                    target_url: row.get(3)?,
                    bearer_token: row.get(4)?,
                    bearer_token_env: row.get(5)?,
                    signing_secret: row.get(6)?,
                    signing_secret_env: row.get(7)?,
                    attempts: row.get(8)?,
                    event: event_row_offset(row, 9)?,
                })
            })
            .optional()
            .map_err(Into::into)
    })
    .await
}

fn event_row_offset(row: &Row<'_>, offset: usize) -> rusqlite::Result<InboxEvent> {
    let meta_str = row.get_ref(offset + 13)?.as_str()?;
    let meta = serde_json::from_str(meta_str).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(
            offset + 13,
            rusqlite::types::Type::Text,
            Box::new(error),
        )
    })?;
    Ok(InboxEvent {
        id: row.get(offset)?,
        source: row.get(offset + 1)?,
        account: crate::inbox::account_opt(row.get(offset + 2)?),
        event: crate::types::NewEvent {
            external_id: row.get(offset + 3)?,
            conversation_id: row.get(offset + 4)?,
            chat_type: row.get(offset + 5)?,
            conversation_title: row.get(offset + 6)?,
            sender_id: row.get(offset + 7)?,
            sender_name: row.get(offset + 8)?,
            title: row.get(offset + 9)?,
            body: row.get(offset + 10)?,
            occurred_at_ms: row.get(offset + 11)?,
            meta,
        },
        received_at_ms: row.get(offset + 12)?,
        conversation_alias: row.get(offset + 14)?,
        display_title: row.get(offset + 15)?,
        policy: row.get(offset + 16)?,
        raw_json: None,
    })
}

async fn next_retry_time(db: &Db) -> Result<Option<i64>> {
    db.run(|conn, _| {
        conn.prepare_cached(
            "SELECT MIN(d.next_retry_at_ms)
             FROM subscription_deliveries d
             JOIN subscriptions s ON s.id = d.subscription_id
             WHERE d.status = 'pending' AND s.enabled = 1",
        )?
        .query_row([], |row| row.get(0))
        .map_err(Into::into)
    })
    .await
}

async fn mark_delivered(
    db: &Db,
    delivery_id: i64,
    subscription_id: String,
    event_id: i64,
    status: i64,
) -> Result<()> {
    let now = now_ms();
    db.run(move |conn, _| {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE subscription_deliveries
             SET status = 'delivered', attempts = attempts + 1,
                 last_http_status = ?1, last_error = NULL, updated_at_ms = ?2
             WHERE id = ?3",
            params![status, now, delivery_id],
        )?;
        tx.execute(
            "UPDATE subscriptions
             SET last_event_id = MAX(last_event_id, ?1), updated_at_ms = MAX(updated_at_ms, ?2)
             WHERE id = ?3",
            params![event_id, now, subscription_id],
        )?;
        tx.commit()?;
        Ok(())
    })
    .await
}

async fn mark_failed(
    db: &Db,
    delivery_id: i64,
    attempts: i64,
    http_status: Option<i64>,
    error: String,
    permanent: bool,
) -> Result<()> {
    let now = now_ms();
    let next_attempts = attempts + 1;
    let dead = permanent || next_attempts >= MAX_PUSH_ATTEMPTS;
    let (status, retry_at) = if dead {
        ("dead_letter", now)
    } else {
        let shift = (next_attempts.saturating_sub(1)).min(7) as u32;
        let delay = (1000_i64 << shift).min(120_000);
        ("pending", now + delay)
    };
    db.run(move |conn, _| {
        conn.execute(
            "UPDATE subscription_deliveries
             SET status = ?1, attempts = ?2, next_retry_at_ms = ?3,
                 last_http_status = ?4, last_error = ?5, updated_at_ms = ?6
             WHERE id = ?7",
            params![
                status,
                next_attempts,
                retry_at,
                http_status,
                error,
                now,
                delivery_id
            ],
        )?;
        Ok(())
    })
    .await
}

fn resolve_secret(
    direct: Option<&str>,
    env_name: Option<&str>,
    secrets: &BTreeMap<String, String>,
) -> std::result::Result<Option<String>, String> {
    if let Some(value) = direct {
        return Ok(Some(value.to_owned()));
    }
    let Some(name) = env_name else {
        return Ok(None);
    };
    if let Some(value) = std::env::var(name).ok().filter(|v| !v.trim().is_empty()) {
        return Ok(Some(value));
    }
    if let Some(value) = secrets.get(name).filter(|v| !v.trim().is_empty()) {
        return Ok(Some(value.clone()));
    }
    Err(format!(
        "Missing secret {name} in environment or secrets.env"
    ))
}

pub fn spawn_push_dispatcher(
    db: Db,
    secrets: Arc<BTreeMap<String, String>>,
    notify: Arc<Notify>,
    mut stopping: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(10))
        .build()
        .expect("push HTTP client");
    tokio::spawn(async move {
        loop {
            if *stopping.borrow() {
                break;
            }
            match next_due_delivery(&db, now_ms()).await {
                Ok(Some(job)) => {
                    deliver_one(&db, &client, &secrets, job).await;
                    continue;
                }
                Ok(None) => {}
                Err(err) => {
                    tracing::error!(error = %err, "Failed reading due subscription delivery");
                    tokio::select! {
                        _ = stopping.changed() => break,
                        _ = tokio::time::sleep(Duration::from_secs(2)) => continue,
                    }
                }
            }
            let wait = match next_retry_time(&db).await {
                Ok(Some(at_ms)) => {
                    let delta = (at_ms - now_ms()).max(50) as u64;
                    Duration::from_millis(delta.min(30_000))
                }
                _ => Duration::from_secs(30),
            };
            tokio::select! {
                _ = stopping.changed() => break,
                _ = notify.notified() => {}
                _ = tokio::time::sleep(wait) => {}
            }
        }
    })
}

async fn deliver_one(
    db: &Db,
    client: &reqwest::Client,
    secrets: &BTreeMap<String, String>,
    job: DueDelivery,
) {
    let bearer = match resolve_secret(
        job.bearer_token.as_deref(),
        job.bearer_token_env.as_deref(),
        secrets,
    ) {
        Ok(val) => val,
        Err(msg) => {
            let _ = mark_failed(db, job.delivery_id, job.attempts, None, msg, false).await;
            return;
        }
    };
    let signing = match resolve_secret(
        job.signing_secret.as_deref(),
        job.signing_secret_env.as_deref(),
        secrets,
    ) {
        Ok(val) => val,
        Err(msg) => {
            let _ = mark_failed(db, job.delivery_id, job.attempts, None, msg, false).await;
            return;
        }
    };
    let payload = match serde_json::to_vec(&job.event) {
        Ok(bytes) => bytes,
        Err(err) => {
            let _ = mark_failed(
                db,
                job.delivery_id,
                job.attempts,
                None,
                format!("serialize event: {err}"),
                true,
            )
            .await;
            return;
        }
    };
    let mut request = client
        .post(&job.target_url)
        .header("content-type", "application/json; charset=utf-8")
        .header("user-agent", "aumn-hub-push/0.1")
        .header(
            "idempotency-key",
            format!("aumn-hub:{}:{}", job.subscription_id, job.event.id),
        )
        .header("x-aumn-hub-event-id", job.event.id.to_string())
        .header("x-aumn-hub-subscription", &job.subscription_name);
    if let Some(token) = bearer {
        request = request.bearer_auth(token);
    }
    if let Some(secret) = signing {
        let ts = (now_ms() / 1000).to_string();
        if let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(secret.as_bytes()) {
            mac.update(ts.as_bytes());
            mac.update(b":");
            mac.update(&payload);
            let sig = format!("v1={}", hex::encode(mac.finalize().into_bytes()));
            request = request
                .header("x-aumn-hub-timestamp", ts)
                .header("x-aumn-hub-signature", sig);
        }
    }
    match request.body(payload).send().await {
        Ok(response) => {
            let code = response.status().as_u16() as i64;
            if response.status().is_success() {
                let _ =
                    mark_delivered(db, job.delivery_id, job.subscription_id, job.event.id, code)
                        .await;
            } else {
                let permanent = matches!(code, 400 | 401 | 403 | 404 | 405 | 410 | 413 | 422);
                let _ = mark_failed(
                    db,
                    job.delivery_id,
                    job.attempts,
                    Some(code),
                    format!("HTTP {code}"),
                    permanent,
                )
                .await;
            }
        }
        Err(err) => {
            let _ = mark_failed(
                db,
                job.delivery_id,
                job.attempts,
                None,
                err.without_url().to_string(),
                false,
            )
            .await;
        }
    }
}

struct StreamState {
    db: Db,
    query: InboxQuery,
    filter: FilterSpec,
    rx: broadcast::Receiver<Arc<InboxEvent>>,
    stopping: watch::Receiver<bool>,
    last_sent_id: i64,
    pending: VecDeque<InboxEvent>,
    needs_catchup: bool,
}

pub(crate) async fn stream_inbox(
    app: AppState,
    headers: HeaderMap,
    query: StreamQuery,
) -> Result<Response> {
    if query.after_id.is_some_and(|id| id < 0) {
        return Err(Error::bad_request("after_id must be nonnegative"));
    }
    if let Some(consumer) = &query.consumer {
        validate_key("consumer", consumer)?;
    }
    validate_filters(
        query.source.as_deref(),
        query.account.as_deref(),
        query.conversation_id.as_deref(),
        query.chat_type.as_deref(),
        query.policy.as_deref(),
        query.exclude_policy.as_deref(),
        query.q.as_deref(),
    )?;
    if let Some(text) = query.q.as_deref().map(str::trim).filter(|t| !t.is_empty())
        && segment(&app.db.jieba, text, false).is_empty()
    {
        return Err(Error::bad_request("q must contain searchable text"));
    }
    let last_header_id = headers
        .get("last-event-id")
        .map(|val| {
            val.to_str()
                .ok()
                .and_then(|s| s.trim().parse::<i64>().ok())
                .filter(|id| *id >= 0)
                .ok_or_else(|| Error::bad_request("Last-Event-ID must be a nonnegative integer"))
        })
        .transpose()?;

    // Subscribe BEFORE querying SQLite so live events emitted during catch-up are never lost.
    let rx = app.events.subscribe();
    let stopping = app.stopping.subscribe();

    let start_cursor = match (last_header_id, query.after_id, &query.consumer) {
        (Some(id), _, _) => Some(id),
        (None, Some(id), _) => Some(id),
        (None, None, Some(consumer)) => {
            Some(app.db.consumer(consumer.clone()).await?.last_event_id)
        }
        (None, None, None) => None,
    };

    let (last_sent_id, needs_catchup) = match start_cursor {
        Some(cursor) => (cursor, true),
        None => (app.db.latest_event_id().await?, false),
    };

    let filter = FilterSpec {
        source: query.source.clone(),
        account: query.account.clone(),
        conversation_id: query.conversation_id.clone(),
        chat_type: query.chat_type.clone(),
        policy: query.policy.clone(),
        exclude_policy: query.exclude_policy.clone(),
        keyword: query.q.clone(),
    };
    let inbox_query = InboxQuery {
        source: query.source,
        account: query.account,
        conversation_id: query.conversation_id,
        chat_type: query.chat_type,
        policy: query.policy,
        exclude_policy: query.exclude_policy,
        q: query.q,
        limit: Some(50),
        ..InboxQuery::default()
    };

    let state = StreamState {
        db: app.db,
        query: inbox_query,
        filter,
        rx,
        stopping,
        last_sent_id,
        pending: VecDeque::new(),
        needs_catchup,
    };

    let stream = futures_util::stream::unfold(state, |mut st| async move {
        loop {
            if *st.stopping.borrow() {
                return None;
            }
            if let Some(ev) = st.pending.pop_front() {
                if ev.id > st.last_sent_id {
                    st.last_sent_id = ev.id;
                    if let Ok(data) = serde_json::to_string(&ev) {
                        let frame = SseEvent::default()
                            .event("message")
                            .id(ev.id.to_string())
                            .data(data);
                        return Some((Ok::<_, Infallible>(frame), st));
                    }
                }
                continue;
            }
            if st.needs_catchup {
                let mut q = st.query.clone();
                q.after_id = Some(st.last_sent_id);
                match st.db.inbox(q).await {
                    Ok(page) => {
                        st.needs_catchup = page.has_more;
                        if page.events.is_empty() {
                            st.last_sent_id = st.last_sent_id.max(page.latest_event_id);
                            st.needs_catchup = false;
                        } else {
                            st.pending.extend(page.events);
                            continue;
                        }
                    }
                    Err(err) => {
                        tracing::error!(error = %err, "SSE catch-up query failed");
                        return None;
                    }
                }
            }
            tokio::select! {
                biased;
                _ = st.stopping.changed() => return None,
                received = st.rx.recv() => match received {
                    Ok(ev) => {
                        if ev.id > st.last_sent_id && st.filter.matches(&ev, Some(&st.db.jieba)) {
                            st.last_sent_id = ev.id;
                            if let Ok(data) = serde_json::to_string(&*ev) {
                                let frame = SseEvent::default()
                                    .event("message")
                                    .id(ev.id.to_string())
                                    .data(data);
                                return Some((Ok::<_, Infallible>(frame), st));
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        st.needs_catchup = true;
                    }
                    Err(broadcast::error::RecvError::Closed) => return None,
                }
            }
        }
    });

    let mut response = Sse::new(stream)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response();
    response
        .headers_mut()
        .insert("x-accel-buffering", HeaderValue::from_static("no"));
    Ok(response)
}
