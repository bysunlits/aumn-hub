use std::collections::BTreeMap;

use axum::http::StatusCode;
use jieba_rs::Jieba;
use rusqlite::{
    Connection, OptionalExtension, Row, TransactionBehavior, params, params_from_iter,
    types::{Type, Value as SqlValue},
};

use crate::{
    db::Db,
    error::{Error, Result},
    types::{
        AccountSummary, CHAT_TYPES, ConsumerBacklog, ConsumerCursor, ContextQuery, Conversation,
        ConversationPatch, ConversationsQuery, CursorUpdate, EventContext, EventPage, InboxEvent,
        InboxQuery, MAX_LIMIT, NewEvent, POLICIES, SOURCES, SourceBacklog, WriteReceipt,
        validate_account_name,
    },
};

pub(crate) const EVENT_COLUMNS: &str =
    "i.id, i.source, i.account, i.external_id, i.conversation_id,
    i.chat_type, i.conversation_title, i.sender_id, i.sender_name, i.title, i.body,
    i.occurred_at_ms, i.received_at_ms, i.meta_json, c.alias,
    COALESCE(c.alias, i.conversation_title, c.title), COALESCE(c.policy, 'normal')";
pub(crate) const EVENT_FROM: &str = " FROM inbox_events i LEFT JOIN conversations c
    ON c.source = i.source AND c.account = i.account AND c.conversation_id = i.conversation_id";
const CONVERSATION_COLUMNS: &str = "source, account, conversation_id, chat_type, title, alias,
    policy, last_event_id, updated_at_ms";

pub struct IngestOutcome {
    pub receipt: WriteReceipt,
    pub event: Option<InboxEvent>,
    pub enqueued_deliveries: usize,
}

pub(crate) fn now_ms() -> i64 {
    jiff::Timestamp::now().as_millisecond()
}

pub(crate) fn account_opt(raw: String) -> Option<String> {
    (!raw.is_empty()).then_some(raw)
}

impl Db {
    pub async fn latest_event_id(&self) -> Result<i64> {
        self.run(|conn, _| Ok(latest(conn)?)).await
    }

    pub async fn ingest(
        &self,
        source: String,
        event: NewEvent,
        raw_json: String,
    ) -> Result<WriteReceipt> {
        Ok(self
            .ingest_for_account(source, String::new(), event, raw_json)
            .await?
            .receipt)
    }

    pub async fn ingest_for_account(
        &self,
        source: String,
        account: String,
        event: NewEvent,
        raw_json: String,
    ) -> Result<IngestOutcome> {
        check_source(&source)?;
        if !account.is_empty() {
            validate_account_name(&account).map_err(Error::invalid)?;
        }
        if !CHAT_TYPES.contains(&event.chat_type.as_str()) {
            return Err(Error::invalid("Unknown chat_type"));
        }
        for (label, value) in [
            ("external_id", event.external_id.as_deref()),
            ("conversation_id", event.conversation_id.as_deref()),
        ] {
            if let Some(value) = value {
                validate_key(label, value).map_err(|error| Error::invalid(error.message))?;
            }
        }
        let received_at = now_ms();
        self.run(move |conn, jieba| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            if let Some(key) = &event.external_id {
                let existing = tx.query_row(
                    "SELECT id FROM inbox_events WHERE source = ? AND account = ? AND external_id = ?",
                    params![source, account, key],
                    |row| row.get(0),
                ).optional()?;
                if let Some(id) = existing {
                    return Ok(IngestOutcome {
                        receipt: WriteReceipt {
                            ok: true,
                            id,
                            duplicate: true,
                            account: account_opt(account),
                        },
                        event: None,
                        enqueued_deliveries: 0,
                    });
                }
            }

            let text = [
                event.title.as_deref(),
                Some(event.body.as_str()),
                event.conversation_title.as_deref(),
                event.sender_name.as_deref(),
            ]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>()
            .join("\n");
            let segmented = segment(jieba, &text, true).join(" ");
            tx.execute(
                "INSERT INTO inbox_events (
                   source, account, external_id, conversation_id, chat_type, conversation_title,
                   sender_id, sender_name, title, body, segmented_text, occurred_at_ms,
                   received_at_ms, meta_json, raw_json
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
                params![
                    source,
                    account,
                    event.external_id,
                    event.conversation_id,
                    event.chat_type,
                    event.conversation_title,
                    event.sender_id,
                    event.sender_name,
                    event.title,
                    event.body,
                    segmented,
                    event.occurred_at_ms,
                    received_at,
                    serde_json::to_string(&event.meta).map_err(Error::internal)?,
                    raw_json
                ],
            )?;
            let id = tx.last_insert_rowid();
            if let Some(cid) = &event.conversation_id {
                tx.execute(
                    "INSERT INTO conversations (source, account, conversation_id, chat_type, title, last_event_id, updated_at_ms)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                     ON CONFLICT(source, account, conversation_id) DO UPDATE SET
                       chat_type = COALESCE(NULLIF(excluded.chat_type, 'unknown'), conversations.chat_type),
                       title = COALESCE(excluded.title, conversations.title),
                       last_event_id = excluded.last_event_id,
                       updated_at_ms = MAX(excluded.updated_at_ms, conversations.updated_at_ms)",
                    params![
                        source,
                        account,
                        cid,
                        event.chat_type,
                        event.conversation_title.as_ref().filter(|title| !title.is_empty()),
                        id,
                        received_at
                    ],
                )?;
            }
            let full_event = tx
                .prepare_cached(&format!("SELECT {EVENT_COLUMNS}{EVENT_FROM} WHERE i.id = ?"))?
                .query_row([id], |row| event_row(row, false))?;
            let enqueued_deliveries =
                crate::subscriptions::enqueue_matching_deliveries(&tx, &full_event, received_at)?;
            tx.commit()?;
            Ok(IngestOutcome {
                receipt: WriteReceipt {
                    ok: true,
                    id,
                    duplicate: false,
                    account: account_opt(account),
                },
                event: Some(full_event),
                enqueued_deliveries,
            })
        })
        .await
    }

    pub async fn event(&self, id: i64, include_raw: bool) -> Result<InboxEvent> {
        if id <= 0 {
            return Err(Error::bad_request("id must be positive"));
        }
        self.run(move |conn, _| {
            let raw = if include_raw { ", i.raw_json" } else { "" };
            let sql = format!("SELECT {EVENT_COLUMNS}{raw}{EVENT_FROM} WHERE i.id = ?");
            conn.prepare_cached(&sql)?
                .query_row([id], |row| event_row(row, include_raw))
                .optional()?
                .ok_or_else(|| Error::not_found("Inbox event not found"))
        })
        .await
    }

    pub async fn inbox(&self, query: InboxQuery) -> Result<EventPage> {
        let limit = check_limit(query.limit, 50)?;
        for (name, id) in [("after_id", query.after_id), ("to_id", query.to_id)] {
            if id.is_some_and(|id| id < 0) {
                return Err(Error::bad_request(format!("{name} must be nonnegative")));
            }
        }
        if let Some(consumer) = &query.consumer {
            validate_key("consumer", consumer)?;
        }
        if let Some(cid) = &query.conversation_id {
            validate_key("conversation_id", cid)?;
        }
        if let Some(source) = &query.source {
            check_source(source)?;
        }
        if let Some(account) = &query.account {
            check_account(account)?;
        }
        if let Some(chat_type) = &query.chat_type {
            check_chat_type(chat_type)?;
        }
        for policy in [&query.policy, &query.exclude_policy].into_iter().flatten() {
            check_policy(policy)?;
        }
        if query.q.as_ref().is_some_and(|text| text.len() > 1024) {
            return Err(Error::bad_request("q must be at most 1024 bytes"));
        }

        self.run(move |conn, jieba| {
            let latest = latest(conn)?;
            let after = match (query.after_id, query.consumer) {
                (None, Some(consumer)) => Some(cursor(conn, consumer)?.last_event_id),
                (after, _) => after,
            };
            let mut sql = format!("SELECT {EVENT_COLUMNS}{EVENT_FROM} WHERE 1");
            let mut bindings = Vec::new();
            filter(&mut sql, &mut bindings, " AND i.id > ?", after);
            filter(
                &mut sql,
                &mut bindings,
                " AND i.id <= ?",
                Some(query.to_id.unwrap_or(latest).min(latest)),
            );
            filter(&mut sql, &mut bindings, " AND i.source = ?", query.source);
            filter(&mut sql, &mut bindings, " AND i.account = ?", query.account);
            filter(
                &mut sql,
                &mut bindings,
                " AND i.conversation_id = ?",
                query.conversation_id,
            );
            filter(
                &mut sql,
                &mut bindings,
                " AND i.chat_type = ?",
                query.chat_type,
            );
            filter(
                &mut sql,
                &mut bindings,
                " AND COALESCE(c.policy, 'normal') = ?",
                query.policy,
            );
            filter(
                &mut sql,
                &mut bindings,
                " AND COALESCE(c.policy, 'normal') != ?",
                query.exclude_policy,
            );
            if let Some(text) = query.q.as_deref().map(str::trim).filter(|text| !text.is_empty()) {
                let tokens = segment(jieba, text, false);
                if tokens.is_empty() {
                    return Err(Error::bad_request("q must contain searchable text"));
                }
                let expression = tokens
                    .iter()
                    .map(|token| format!("\"{}\"", token.replace('"', "\"\"")))
                    .collect::<Vec<_>>()
                    .join(" AND ");
                sql.push_str(
                    " AND (i.id IN (SELECT rowid FROM inbox_events_fts WHERE inbox_events_fts MATCH ?)
                    OR instr(lower(c.alias), lower(?)) > 0)",
                );
                bindings.extend([expression.into(), text.to_owned().into()]);
            }
            sql.push_str(if after.is_some() {
                " ORDER BY i.id ASC"
            } else {
                " ORDER BY i.id DESC"
            });
            sql.push_str(" LIMIT ?");
            bindings.push((limit as i64 + 1).into());
            let mut events = read_events(conn, &sql, params_from_iter(bindings))?;
            let has_more = events.len() > limit;
            events.truncate(limit);
            let next_cursor = if after.is_some() {
                events.last()
            } else {
                events.first()
            }
            .map_or(after.unwrap_or_default(), |event| event.id);
            Ok(EventPage {
                events,
                next_cursor,
                latest_event_id: latest,
                has_more,
            })
        })
        .await
    }

    pub async fn context(&self, query: ContextQuery) -> Result<EventContext> {
        check_source(&query.source)?;
        if let Some(account) = &query.account {
            check_account(account)?;
        }
        validate_key("conversation_id", &query.conversation_id)?;
        let limit = check_limit(query.limit, 15)?;
        if query.around_id <= 0 {
            return Err(Error::bad_request("around_id must be positive"));
        }
        self.run(move |conn, _| {
            let anchor = match &query.account {
                Some(account) => conn
                    .prepare_cached(&format!(
                        "SELECT {EVENT_COLUMNS}{EVENT_FROM} WHERE i.source = ? AND i.account = ? AND i.conversation_id = ? AND i.id = ?"
                    ))?
                    .query_row(
                        params![query.source, account, query.conversation_id, query.around_id],
                        |row| event_row(row, false),
                    )
                    .optional()?,
                None => conn
                    .prepare_cached(&format!(
                        "SELECT {EVENT_COLUMNS}{EVENT_FROM} WHERE i.source = ? AND i.conversation_id = ? AND i.id = ?"
                    ))?
                    .query_row(
                        params![query.source, query.conversation_id, query.around_id],
                        |row| event_row(row, false),
                    )
                    .optional()?,
            }
            .ok_or_else(|| Error::not_found("Anchor event not found in conversation"))?;
            let anchor_account = anchor.account.as_deref().unwrap_or("");
            let base = format!(
                "SELECT {EVENT_COLUMNS}{EVENT_FROM} WHERE i.source = ? AND i.account = ? AND i.conversation_id = ?"
            );
            let neighbors = limit - 1;
            let args = params![
                query.source,
                anchor_account,
                query.conversation_id,
                query.around_id,
                neighbors
            ];
            let mut before = read_events(
                conn,
                &format!("{base} AND i.id < ? ORDER BY i.id DESC LIMIT ?"),
                args,
            )?;
            let mut after = read_events(
                conn,
                &format!("{base} AND i.id > ? ORDER BY i.id ASC LIMIT ?"),
                args,
            )?;
            let preceding = (neighbors / 2)
                .min(before.len())
                .max(neighbors.saturating_sub(after.len()).min(before.len()));
            before.truncate(preceding);
            after.truncate(neighbors - preceding);
            before.reverse();
            before.push(anchor);
            before.extend(after);
            Ok(EventContext {
                around_id: query.around_id,
                events: before,
            })
        })
        .await
    }

    pub async fn conversations(&self, query: ConversationsQuery) -> Result<Vec<Conversation>> {
        let limit = check_limit(query.limit, 50)?;
        if let Some(source) = &query.source {
            check_source(source)?;
        }
        if let Some(account) = &query.account {
            check_account(account)?;
        }
        if let Some(policy) = &query.policy {
            check_policy(policy)?;
        }
        self.run(move |conn, _| {
            let mut sql = format!("SELECT {CONVERSATION_COLUMNS} FROM conversations WHERE 1");
            let mut bindings = Vec::new();
            filter(&mut sql, &mut bindings, " AND source = ?", query.source);
            filter(&mut sql, &mut bindings, " AND account = ?", query.account);
            filter(&mut sql, &mut bindings, " AND policy = ?", query.policy);
            sql.push_str(
                " ORDER BY last_event_id DESC, source, account, conversation_id LIMIT ? OFFSET ?",
            );
            bindings.extend([
                (limit as i64).into(),
                i64::from(query.offset.unwrap_or(0)).into(),
            ]);
            let mut stmt = conn.prepare_cached(&sql)?;
            let rows = stmt.query_map(params_from_iter(bindings), conversation_row)?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    pub async fn patch_conversation(
        &self,
        source: String,
        cid: String,
        patch: ConversationPatch,
    ) -> Result<Conversation> {
        self.patch_conversation_for_account(source, String::new(), cid, patch)
            .await
    }

    pub async fn patch_conversation_for_account(
        &self,
        source: String,
        account: String,
        cid: String,
        patch: ConversationPatch,
    ) -> Result<Conversation> {
        check_source(&source)?;
        if !account.is_empty() {
            check_account(&account)?;
        }
        validate_key("conversation_id", &cid)?;
        if let Some(policy) = &patch.policy {
            check_policy(policy)?;
        }
        if let Some(Some(alias)) = &patch.alias {
            validate_key("alias", alias)?;
        }
        if patch.alias.is_none() && patch.policy.is_none() {
            return Err(Error::bad_request("Provide alias or policy"));
        }
        self.run(move |conn, _| {
            let sql = format!(
                "UPDATE conversations SET
                    alias = CASE WHEN ?1 THEN ?2 ELSE alias END,
                    policy = COALESCE(?3, policy), updated_at_ms = MAX(?4, updated_at_ms)
                WHERE source = ?5 AND account = ?6 AND conversation_id = ?7 RETURNING {CONVERSATION_COLUMNS}"
            );
            conn.prepare_cached(&sql)?
                .query_row(
                    params![
                        patch.alias.is_some(),
                        patch.alias.flatten(),
                        patch.policy,
                        now_ms(),
                        source,
                        account,
                        cid
                    ],
                    conversation_row,
                )
                .optional()?
                .ok_or_else(|| Error::not_found("Conversation not found"))
        })
        .await
    }

    pub async fn accounts(&self, configured: Vec<(String, String)>) -> Result<Vec<AccountSummary>> {
        self.run(move |conn, _| {
            let tx = conn.transaction()?;
            let mut map: BTreeMap<(String, String), AccountSummary> = BTreeMap::new();
            for (source, account) in configured {
                map.entry((source.clone(), account.clone()))
                    .or_insert(AccountSummary {
                        source,
                        account,
                        configured: true,
                        event_count: 0,
                        conversation_count: 0,
                        last_event_id: None,
                    });
            }
            {
                let mut stmt = tx.prepare_cached(
                    "SELECT source, account, COUNT(*), MAX(id)
                     FROM inbox_events WHERE account != ''
                     GROUP BY source, account",
                )?;
                let rows = stmt.query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, Option<i64>>(3)?,
                    ))
                })?;
                for row in rows {
                    let (source, account, count, last_id) = row?;
                    let entry =
                        map.entry((source.clone(), account.clone()))
                            .or_insert(AccountSummary {
                                source,
                                account,
                                configured: false,
                                event_count: 0,
                                conversation_count: 0,
                                last_event_id: None,
                            });
                    entry.event_count = count;
                    entry.last_event_id = last_id;
                }
            }
            {
                let mut stmt = tx.prepare_cached(
                    "SELECT source, account, COUNT(*)
                     FROM conversations WHERE account != ''
                     GROUP BY source, account",
                )?;
                let rows = stmt.query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                })?;
                for row in rows {
                    let (source, account, count) = row?;
                    let entry =
                        map.entry((source.clone(), account.clone()))
                            .or_insert(AccountSummary {
                                source,
                                account,
                                configured: false,
                                event_count: 0,
                                conversation_count: 0,
                                last_event_id: None,
                            });
                    entry.conversation_count = count;
                }
            }
            tx.commit()?;
            Ok(map.into_values().collect())
        })
        .await
    }

    pub async fn consumer(&self, consumer: String) -> Result<ConsumerCursor> {
        validate_key("consumer", &consumer)?;
        self.run(move |conn, _| Ok(cursor(conn, consumer)?)).await
    }

    pub async fn backlog(&self, consumer_id: String) -> Result<ConsumerBacklog> {
        validate_key("consumer", &consumer_id)?;
        self.run(move |conn, _| {
            // Read the cursor, high-water mark and counts from one WAL snapshot.
            let tx = conn.transaction()?;
            let last_event_id: i64 = tx
                .query_row(
                    "SELECT last_event_id FROM consumer_cursors WHERE consumer_id = ?",
                    [&consumer_id],
                    |row| row.get(0),
                )
                .optional()?
                .unwrap_or(0);
            let latest_event_id = latest(&tx)?;
            // IDs can have gaps. Pair each minimum ID with its own timestamp:
            // received_at_ms need not increase with insertion order.
            let by_source = tx
                .prepare_cached(
                    "WITH pending AS (
                         SELECT source, COUNT(*) AS unread_count, MIN(id) AS oldest_id
                         FROM inbox_events WHERE id > ? GROUP BY source
                     )
                     SELECT p.source, p.unread_count, p.oldest_id, i.received_at_ms
                     FROM pending p JOIN inbox_events i ON i.id = p.oldest_id
                     ORDER BY p.source",
                )?
                .query_map([last_event_id], |row| {
                    Ok(SourceBacklog {
                        source: row.get(0)?,
                        unread_count: row.get(1)?,
                        oldest_event_id: row.get(2)?,
                        oldest_received_at_ms: row.get(3)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            tx.commit()?;
            let oldest = by_source.iter().min_by_key(|item| item.oldest_event_id);
            Ok(ConsumerBacklog {
                consumer_id,
                last_event_id,
                latest_event_id,
                unread_count: by_source.iter().map(|item| item.unread_count).sum(),
                oldest_event_id: oldest.map(|item| item.oldest_event_id),
                oldest_received_at_ms: oldest.map(|item| item.oldest_received_at_ms),
                by_source,
            })
        })
        .await
    }

    pub async fn update_cursor(
        &self,
        consumer: String,
        update: CursorUpdate,
        is_ack: bool,
    ) -> Result<ConsumerCursor> {
        validate_key("consumer", &consumer)?;
        if update.id < 0 || (is_ack && update.rewind) {
            return Err(Error::bad_request(
                "ACK requires a nonnegative ID and cannot rewind",
            ));
        }
        self.run(move |conn, _| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let mut current = cursor(&tx, consumer)?;
            if update.id > latest(&tx)? {
                return Err(Error::new(
                    StatusCode::CONFLICT,
                    "cursor_ahead",
                    "Cursor exceeds latest_event_id",
                ));
            }
            if update.id < current.last_event_id && !update.rewind {
                if is_ack {
                    return Ok(current);
                }
                return Err(Error::new(
                    StatusCode::CONFLICT,
                    "rewind_required",
                    "Set rewind=true to move the cursor back",
                ));
            }
            if let Some(meta) = update.meta {
                current.meta_json = meta;
            } else if update.id == current.last_event_id && current.updated_at_ms != 0 {
                return Ok(current);
            }
            current.last_event_id = update.id;
            current.updated_at_ms = now_ms().max(current.updated_at_ms);
            tx.execute(
                "INSERT INTO consumer_cursors (consumer_id, last_event_id, updated_at_ms, meta_json)
                 VALUES (?1, ?2, ?3, ?4) ON CONFLICT(consumer_id) DO UPDATE SET
                    last_event_id = excluded.last_event_id, updated_at_ms = excluded.updated_at_ms,
                    meta_json = excluded.meta_json",
                params![current.consumer_id, current.last_event_id, current.updated_at_ms,
                    serde_json::to_string(&current.meta_json).map_err(Error::internal)?],
            )?;
            tx.commit()?;
            Ok(current)
        })
        .await
    }
}

fn filter(
    sql: &mut String,
    bindings: &mut Vec<SqlValue>,
    clause: &str,
    value: Option<impl Into<SqlValue>>,
) {
    if let Some(value) = value {
        sql.push_str(clause);
        bindings.push(value.into());
    }
}

pub(crate) fn segment<'a>(jieba: &Jieba, text: &'a str, for_index: bool) -> Vec<&'a str> {
    let tokens = if for_index {
        jieba.cut_for_search(text, true)
    } else {
        jieba.cut(text, true)
    };
    tokens
        .into_iter()
        .map(|token| token.word)
        .filter(|word| word.chars().any(char::is_alphanumeric))
        .collect()
}

pub(crate) fn check_limit(limit: Option<u32>, default: u32) -> Result<usize> {
    let value = limit.unwrap_or(default);
    if !(1..=MAX_LIMIT).contains(&value) {
        return Err(Error::bad_request(format!(
            "limit must be between 1 and {MAX_LIMIT}"
        )));
    }
    Ok(value as usize)
}

pub(crate) fn check_source(source: &str) -> Result<()> {
    if SOURCES.contains(&source) {
        Ok(())
    } else {
        Err(Error::bad_request("Unknown source"))
    }
}

pub(crate) fn check_account(account: &str) -> Result<()> {
    validate_account_name(account)
        .map(|_| ())
        .map_err(Error::bad_request)
}

pub(crate) fn check_chat_type(chat_type: &str) -> Result<()> {
    if CHAT_TYPES.contains(&chat_type) {
        Ok(())
    } else {
        Err(Error::bad_request("Unknown chat_type"))
    }
}

pub(crate) fn check_policy(policy: &str) -> Result<()> {
    if POLICIES.contains(&policy) {
        Ok(())
    } else {
        Err(Error::bad_request("Unknown conversation policy"))
    }
}

pub(crate) fn validate_key(name: &str, value: &str) -> Result<()> {
    if value.trim().is_empty() || value.len() > 1024 || value.chars().any(char::is_control) {
        return Err(Error::bad_request(format!(
            "{name} must be nonempty, at most 1024 bytes, and contain no control characters"
        )));
    }
    Ok(())
}

pub(crate) fn latest(conn: &Connection) -> rusqlite::Result<i64> {
    conn.query_row("SELECT COALESCE(MAX(id), 0) FROM inbox_events", [], |row| {
        row.get(0)
    })
}

fn cursor(conn: &Connection, consumer: String) -> rusqlite::Result<ConsumerCursor> {
    conn.prepare_cached(
        "SELECT last_event_id, updated_at_ms, meta_json FROM consumer_cursors WHERE consumer_id = ?",
    )?
    .query_row([&consumer], |row| {
        Ok(ConsumerCursor {
            consumer_id: consumer.clone(),
            last_event_id: row.get(0)?,
            updated_at_ms: row.get(1)?,
            meta_json: read_meta(row, 2)?,
        })
    })
    .optional()
    .map(|cursor| {
        cursor.unwrap_or(ConsumerCursor {
            consumer_id: consumer,
            last_event_id: 0,
            updated_at_ms: 0,
            meta_json: Default::default(),
        })
    })
}

fn read_meta(row: &Row<'_>, index: usize) -> rusqlite::Result<crate::types::Metadata> {
    serde_json::from_str(row.get_ref(index)?.as_str()?).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(index, Type::Text, Box::new(error))
    })
}

fn read_events(
    conn: &Connection,
    sql: &str,
    params: impl rusqlite::Params,
) -> rusqlite::Result<Vec<InboxEvent>> {
    let mut stmt = conn.prepare_cached(sql)?;
    stmt.query_map(params, |row| event_row(row, false))?
        .collect()
}

pub(crate) fn event_row(row: &Row<'_>, include_raw: bool) -> rusqlite::Result<InboxEvent> {
    Ok(InboxEvent {
        id: row.get(0)?,
        source: row.get(1)?,
        account: account_opt(row.get(2)?),
        event: NewEvent {
            external_id: row.get(3)?,
            conversation_id: row.get(4)?,
            chat_type: row.get(5)?,
            conversation_title: row.get(6)?,
            sender_id: row.get(7)?,
            sender_name: row.get(8)?,
            title: row.get(9)?,
            body: row.get(10)?,
            occurred_at_ms: row.get(11)?,
            meta: read_meta(row, 13)?,
        },
        received_at_ms: row.get(12)?,
        conversation_alias: row.get(14)?,
        display_title: row.get(15)?,
        policy: row.get(16)?,
        raw_json: if include_raw {
            Some(row.get(17)?)
        } else {
            None
        },
    })
}

fn conversation_row(row: &Row<'_>) -> rusqlite::Result<Conversation> {
    Ok(Conversation {
        source: row.get(0)?,
        account: account_opt(row.get(1)?),
        conversation_id: row.get(2)?,
        chat_type: row.get(3)?,
        title: row.get(4)?,
        alias: row.get(5)?,
        policy: row.get(6)?,
        last_event_id: row.get(7)?,
        updated_at_ms: row.get(8)?,
    })
}
