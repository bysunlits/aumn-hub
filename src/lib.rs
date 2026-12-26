pub mod auth;
pub mod config;
pub mod db;
pub mod error;
pub mod inbox;
pub mod subscriptions;
pub mod types;

mod connectors;
mod mcp;

use std::{collections::BTreeMap, sync::Arc};

use axum::{
    Extension, Json, Router,
    body::{Body, Bytes},
    extract::{
        Path, Query, State,
        rejection::{JsonRejection, PathRejection, QueryRejection},
    },
    http::{HeaderMap, HeaderValue, StatusCode, header},
    middleware::map_response,
    response::Response,
    routing::{any, get, patch, post, put},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{Notify, broadcast, watch};

use auth::{Auth, ClientAuth, LocalSocket};
use config::Config;
use db::Db;
use error::{Error, Result};
use types::{
    AccountSummary, ConsumerBacklog, ConsumerCursor, ContextQuery, Conversation, ConversationPatch,
    ConversationsQuery, CursorUpdate, DeliveriesQuery, EventContext, EventPage, InboxEvent,
    InboxQuery, NewSubscription, StreamQuery, Subscription, SubscriptionDelivery,
    SubscriptionPatch,
};

const EVENT_BROADCAST_CAPACITY: usize = 1024;

#[derive(Clone)]
pub struct AppState {
    pub db: Db,
    pub auth: Auth,
    pub mcp_allowed_origins: Arc<[String]>,
    pub secrets: Arc<BTreeMap<String, String>>,
    pub events: broadcast::Sender<Arc<InboxEvent>>,
    pub push_notify: Arc<Notify>,
    pub stopping: watch::Sender<bool>,
}

impl AppState {
    pub fn new(db: Db, auth: Auth, mcp_allowed_origins: Vec<String>) -> Self {
        let (events, _) = broadcast::channel(EVENT_BROADCAST_CAPACITY);
        let (stopping, _) = watch::channel(false);
        Self {
            db,
            auth,
            mcp_allowed_origins: mcp_allowed_origins.into(),
            secrets: Arc::new(BTreeMap::new()),
            events,
            push_notify: Arc::new(Notify::new()),
            stopping,
        }
    }

    pub fn from_config(config: &Config) -> std::result::Result<Self, Box<dyn std::error::Error>> {
        let mut state = Self::new(
            Db::open(&config.db_path)?,
            Auth::from_config(config)?,
            config.mcp_allowed_origins.clone(),
        );
        state.secrets = Arc::new(config.secrets.clone());
        Ok(state)
    }

    pub fn spawn_push_dispatcher(&self) -> tokio::task::JoinHandle<()> {
        subscriptions::spawn_push_dispatcher(
            self.db.clone(),
            self.secrets.clone(),
            self.push_notify.clone(),
            self.stopping.subscribe(),
        )
    }
}

pub fn router(state: AppState, unix_socket: bool) -> Router {
    let mut app = Router::new()
        .route("/healthz", get(health))
        .route("/webhooks/{source}", post(connectors::webhook))
        .route(
            "/webhooks/{source}/{account}",
            post(connectors::webhook_account),
        )
        .route("/v1/accounts", get(accounts))
        .route("/v1/inbox", get(inbox))
        .route("/v1/inbox/stream", get(stream))
        .route("/v1/inbox/context", get(context))
        .route("/v1/inbox/{id}", get(detail))
        .route("/v1/conversations", get(conversations))
        .route(
            "/v1/conversations/{source}/{cid}",
            patch(patch_conversation),
        )
        .route(
            "/v1/conversations/{source}/{account}/{cid}",
            patch(patch_conversation_account),
        )
        .route("/v1/consumers/{id}", get(consumer))
        .route("/v1/consumers/{id}/backlog", get(backlog))
        .route("/v1/consumers/{id}/ack", post(ack))
        .route("/v1/consumers/{id}/cursor", put(set_cursor))
        .route(
            "/v1/subscriptions",
            get(list_subscriptions).post(create_subscription),
        )
        .route(
            "/v1/subscriptions/{id}",
            get(get_subscription)
                .patch(patch_subscription)
                .delete(delete_subscription),
        )
        .route(
            "/v1/subscriptions/{id}/deliveries",
            get(subscription_deliveries),
        )
        .route("/v1/subscriptions/{id}/replay", post(replay_subscription))
        .route("/mcp", any(mcp::handle))
        .method_not_allowed_fallback(|| async {
            Error::new(
                StatusCode::METHOD_NOT_ALLOWED,
                "method_not_allowed",
                "Method not allowed",
            )
        })
        .fallback(|| async { Error::not_found("Route not found") });
    if unix_socket {
        app = app.layer(Extension(LocalSocket));
    }
    app.layer(map_response(|mut response: Response| async {
        response
            .headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        response
    }))
    .with_state(state)
}

pub(crate) async fn read_body(body: Body, limit: usize) -> Result<Bytes> {
    axum::body::to_bytes(body, limit).await.map_err(|err| {
        if std::error::Error::source(&err)
            .is_some_and(|cause| cause.is::<http_body_util::LengthLimitError>())
        {
            Error::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "payload_too_large",
                format!("Body exceeds {limit} bytes"),
            )
        } else {
            Error::bad_request("Could not read request body")
        }
    })
}

async fn health(State(app): State<AppState>) -> Result<Json<Value>> {
    Ok(Json(
        json!({"ok": true, "service": "aumn-hub", "latest_event_id": app.db.latest_event_id().await?}),
    ))
}

type RestQuery<T> = std::result::Result<Query<T>, QueryRejection>;
type RestPath<T> = std::result::Result<Path<T>, PathRejection>;
type RestJson<T> = std::result::Result<Json<T>, JsonRejection>;

fn query<T>(input: RestQuery<T>) -> Result<T> {
    input
        .map(|Query(value)| value)
        .map_err(|err| Error::bad_request(err.body_text()))
}

fn path<T>(input: RestPath<T>) -> Result<T> {
    input
        .map(|Path(value)| value)
        .map_err(|err| Error::bad_request(err.body_text()))
}

fn json_body<T>(input: RestJson<T>) -> Result<T> {
    input.map(|Json(value)| value).map_err(|err| {
        let code = match err.status() {
            StatusCode::UNSUPPORTED_MEDIA_TYPE => "unsupported_media_type",
            StatusCode::PAYLOAD_TOO_LARGE => "payload_too_large",
            StatusCode::UNPROCESSABLE_ENTITY => "invalid_payload",
            _ => "bad_request",
        };
        Error::new(err.status(), code, err.body_text())
    })
}

#[derive(Serialize)]
struct AccountList {
    accounts: Vec<AccountSummary>,
}

async fn accounts(auth: ClientAuth, State(app): State<AppState>) -> Result<Json<AccountList>> {
    auth.require_read()?;
    let configured = app.auth.configured_accounts();
    Ok(Json(AccountList {
        accounts: app.db.accounts(configured).await?,
    }))
}

async fn inbox(
    auth: ClientAuth,
    State(app): State<AppState>,
    input: RestQuery<InboxQuery>,
) -> Result<Json<EventPage>> {
    auth.require_read()?;
    Ok(Json(app.db.inbox(query(input)?).await?))
}

async fn stream(
    auth: ClientAuth,
    State(app): State<AppState>,
    headers: HeaderMap,
    input: RestQuery<StreamQuery>,
) -> Result<Response> {
    auth.require_read()?;
    subscriptions::stream_inbox(app, headers, query(input)?).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DetailQuery {
    include_raw: Option<String>,
}

async fn detail(
    auth: ClientAuth,
    State(app): State<AppState>,
    id: RestPath<i64>,
    input: RestQuery<DetailQuery>,
) -> Result<Json<InboxEvent>> {
    auth.require_read()?;
    let include_raw = match query(input)?.include_raw.as_deref() {
        None | Some("0" | "false") => false,
        Some("1" | "true") => true,
        _ => {
            return Err(Error::bad_request(
                "include_raw must be 0, 1, false or true",
            ));
        }
    };
    Ok(Json(app.db.event(path(id)?, include_raw).await?))
}

async fn context(
    auth: ClientAuth,
    State(app): State<AppState>,
    input: RestQuery<ContextQuery>,
) -> Result<Json<EventContext>> {
    auth.require_read()?;
    Ok(Json(app.db.context(query(input)?).await?))
}

#[derive(Serialize)]
struct ConversationList {
    conversations: Vec<Conversation>,
}

async fn conversations(
    auth: ClientAuth,
    State(app): State<AppState>,
    input: RestQuery<ConversationsQuery>,
) -> Result<Json<ConversationList>> {
    auth.require_read()?;
    Ok(Json(ConversationList {
        conversations: app.db.conversations(query(input)?).await?,
    }))
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct AccountQuery {
    account: Option<String>,
}

async fn patch_conversation(
    auth: ClientAuth,
    State(app): State<AppState>,
    keys: RestPath<(String, String)>,
    acct: RestQuery<AccountQuery>,
    input: RestJson<ConversationPatch>,
) -> Result<Json<Conversation>> {
    auth.require_conversations_write()?;
    let (source, cid) = path(keys)?;
    let account = query(acct)?.account.unwrap_or_default();
    Ok(Json(
        app.db
            .patch_conversation_for_account(source, account, cid, json_body(input)?)
            .await?,
    ))
}

async fn patch_conversation_account(
    auth: ClientAuth,
    State(app): State<AppState>,
    keys: RestPath<(String, String, String)>,
    input: RestJson<ConversationPatch>,
) -> Result<Json<Conversation>> {
    auth.require_conversations_write()?;
    let (source, account, cid) = path(keys)?;
    Ok(Json(
        app.db
            .patch_conversation_for_account(source, account, cid, json_body(input)?)
            .await?,
    ))
}

async fn consumer(
    auth: ClientAuth,
    State(app): State<AppState>,
    id: RestPath<String>,
) -> Result<Json<ConsumerCursor>> {
    auth.require_read()?;
    Ok(Json(app.db.consumer(path(id)?).await?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BacklogQuery {}

async fn backlog(
    auth: ClientAuth,
    State(app): State<AppState>,
    id: RestPath<String>,
    input: RestQuery<BacklogQuery>,
) -> Result<Json<ConsumerBacklog>> {
    auth.require_read()?;
    query(input)?;
    Ok(Json(app.db.backlog(path(id)?).await?))
}

async fn ack(
    auth: ClientAuth,
    State(app): State<AppState>,
    id: RestPath<String>,
    input: RestJson<CursorUpdate>,
) -> Result<Json<ConsumerCursor>> {
    update_cursor(auth, app, id, input, true).await
}

async fn set_cursor(
    auth: ClientAuth,
    State(app): State<AppState>,
    id: RestPath<String>,
    input: RestJson<CursorUpdate>,
) -> Result<Json<ConsumerCursor>> {
    update_cursor(auth, app, id, input, false).await
}

async fn update_cursor(
    auth: ClientAuth,
    app: AppState,
    id: RestPath<String>,
    input: RestJson<CursorUpdate>,
    is_ack: bool,
) -> Result<Json<ConsumerCursor>> {
    auth.require_cursors_write()?;
    Ok(Json(
        app.db
            .update_cursor(path(id)?, json_body(input)?, is_ack)
            .await?,
    ))
}

#[derive(Serialize)]
struct SubscriptionList {
    subscriptions: Vec<Subscription>,
}

async fn list_subscriptions(
    auth: ClientAuth,
    State(app): State<AppState>,
) -> Result<Json<SubscriptionList>> {
    auth.require_read()?;
    Ok(Json(SubscriptionList {
        subscriptions: app.db.list_subscriptions().await?,
    }))
}

async fn create_subscription(
    auth: ClientAuth,
    State(app): State<AppState>,
    input: RestJson<NewSubscription>,
) -> Result<(StatusCode, Json<Subscription>)> {
    auth.require_subscriptions_write()?;
    let created = app.db.create_subscription(json_body(input)?).await?;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn get_subscription(
    auth: ClientAuth,
    State(app): State<AppState>,
    id: RestPath<String>,
) -> Result<Json<Subscription>> {
    auth.require_read()?;
    Ok(Json(app.db.get_subscription(path(id)?).await?))
}

async fn patch_subscription(
    auth: ClientAuth,
    State(app): State<AppState>,
    id: RestPath<String>,
    input: RestJson<SubscriptionPatch>,
) -> Result<Json<Subscription>> {
    auth.require_subscriptions_write()?;
    let updated = app
        .db
        .patch_subscription(path(id)?, json_body(input)?)
        .await?;
    if updated.enabled {
        app.push_notify.notify_one();
    }
    Ok(Json(updated))
}

async fn delete_subscription(
    auth: ClientAuth,
    State(app): State<AppState>,
    id: RestPath<String>,
) -> Result<StatusCode> {
    auth.require_subscriptions_write()?;
    app.db.delete_subscription(path(id)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Serialize)]
struct DeliveryList {
    deliveries: Vec<SubscriptionDelivery>,
}

async fn subscription_deliveries(
    auth: ClientAuth,
    State(app): State<AppState>,
    id: RestPath<String>,
    input: RestQuery<DeliveriesQuery>,
) -> Result<Json<DeliveryList>> {
    auth.require_read()?;
    Ok(Json(DeliveryList {
        deliveries: app
            .db
            .subscription_deliveries(path(id)?, query(input)?)
            .await?,
    }))
}

async fn replay_subscription(
    auth: ClientAuth,
    State(app): State<AppState>,
    id: RestPath<String>,
) -> Result<Json<Value>> {
    auth.require_subscriptions_write()?;
    let replayed = app.db.replay_subscription(path(id)?).await?;
    if replayed > 0 {
        app.push_notify.notify_one();
    }
    Ok(Json(json!({"ok": true, "replayed": replayed})))
}
