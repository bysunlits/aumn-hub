-- 1. Scope conversations by (source, account, conversation_id).
CREATE TABLE conversations_v2 (
  source          TEXT NOT NULL,
  account         TEXT NOT NULL DEFAULT '',
  conversation_id TEXT NOT NULL,
  chat_type       TEXT NOT NULL DEFAULT 'unknown'
                  CHECK (chat_type IN ('single', 'group', 'channel', 'system', 'unknown')),
  title           TEXT,
  alias           TEXT,
  policy          TEXT NOT NULL DEFAULT 'normal'
                  CHECK (policy IN ('mute', 'digest_only', 'normal', 'priority')),
  last_event_id   INTEGER,
  updated_at_ms   INTEGER NOT NULL,
  PRIMARY KEY (source, account, conversation_id)
);

INSERT INTO conversations_v2 (
  source, account, conversation_id, chat_type, title, alias, policy, last_event_id, updated_at_ms
)
SELECT
  source, '', conversation_id, chat_type, title, alias, policy, last_event_id, updated_at_ms
FROM conversations;

DROP TABLE conversations;
ALTER TABLE conversations_v2 RENAME TO conversations;

-- 2. Add account column to inbox_events and scope idempotency/conversation indexes by account.
ALTER TABLE inbox_events ADD COLUMN account TEXT NOT NULL DEFAULT '';

DROP INDEX IF EXISTS idx_inbox_idempotent;
DROP INDEX IF EXISTS idx_inbox_conv_id;

CREATE UNIQUE INDEX idx_inbox_idempotent
  ON inbox_events(source, account, external_id)
  WHERE external_id IS NOT NULL;
CREATE INDEX idx_inbox_conv_id
  ON inbox_events(source, account, conversation_id, id DESC)
  WHERE conversation_id IS NOT NULL;
CREATE INDEX idx_inbox_source_account
  ON inbox_events(source, account, id DESC);

-- 3. Persistent real-time webhook push subscriptions and durable delivery outbox.
CREATE TABLE subscriptions (
  id                  TEXT PRIMARY KEY,
  name                TEXT NOT NULL UNIQUE,
  enabled             INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
  target_url          TEXT NOT NULL,
  bearer_token        TEXT,
  bearer_token_env    TEXT,
  signing_secret      TEXT,
  signing_secret_env  TEXT,
  source              TEXT,
  account             TEXT,
  conversation_id     TEXT,
  chat_type           TEXT
                      CHECK (chat_type IS NULL OR chat_type IN ('single', 'group', 'channel', 'system', 'unknown')),
  policy              TEXT
                      CHECK (policy IS NULL OR policy IN ('mute', 'digest_only', 'normal', 'priority')),
  exclude_policy      TEXT
                      CHECK (exclude_policy IS NULL OR exclude_policy IN ('mute', 'digest_only', 'normal', 'priority')),
  keyword             TEXT,
  last_event_id       INTEGER NOT NULL DEFAULT 0 CHECK (last_event_id >= 0),
  created_at_ms       INTEGER NOT NULL,
  updated_at_ms       INTEGER NOT NULL
);

CREATE TABLE subscription_deliveries (
  id                INTEGER PRIMARY KEY AUTOINCREMENT,
  subscription_id   TEXT NOT NULL REFERENCES subscriptions(id) ON DELETE CASCADE,
  event_id          INTEGER NOT NULL REFERENCES inbox_events(id) ON DELETE CASCADE,
  status            TEXT NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'delivered', 'dead_letter')),
  attempts          INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  next_retry_at_ms  INTEGER NOT NULL DEFAULT 0,
  last_http_status  INTEGER,
  last_error        TEXT,
  created_at_ms     INTEGER NOT NULL,
  updated_at_ms     INTEGER NOT NULL,
  UNIQUE (subscription_id, event_id)
);

CREATE INDEX idx_sub_deliveries_due
  ON subscription_deliveries(status, next_retry_at_ms ASC, id ASC)
  WHERE status = 'pending';
CREATE INDEX idx_sub_deliveries_sub
  ON subscription_deliveries(subscription_id, id DESC);
