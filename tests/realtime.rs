use std::{
    io::{BufRead, BufReader},
    net::SocketAddr,
    process::{Command, Stdio},
    sync::{Arc, Mutex},
    time::Duration,
};

use aumn_hub::{
    AppState,
    auth::{Auth, Permissions, Scope},
    db::Db,
    router,
};
use axum::{
    Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::post,
};
use hmac::{Hmac, Mac};
use reqwest::Client;
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::net::TcpListener;

const BIN: &str = env!("CARGO_BIN_EXE_aumn-hub");

#[derive(Clone, Debug)]
struct CapturedPush {
    headers: Vec<(String, String)>,
    body: Bytes,
}

#[derive(Clone)]
struct ReceiverState {
    status: Arc<Mutex<StatusCode>>,
    received: Arc<Mutex<Vec<CapturedPush>>>,
}

async fn receive_push(
    State(state): State<ReceiverState>,
    headers: HeaderMap,
    body: Bytes,
) -> StatusCode {
    let header_pairs = headers
        .iter()
        .filter_map(|(k, v)| Some((k.as_str().to_owned(), v.to_str().ok()?.to_owned())))
        .collect();
    state.received.lock().unwrap().push(CapturedPush {
        headers: header_pairs,
        body,
    });
    *state.status.lock().unwrap()
}

async fn spawn_hub(state: AppState) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, router(state, false)).await.unwrap();
    });
    (addr, handle)
}

async fn wait_for_pushes(
    received: &Arc<Mutex<Vec<CapturedPush>>>,
    expected: usize,
) -> Vec<CapturedPush> {
    for _ in 0..100 {
        let items = received.lock().unwrap().clone();
        if items.len() >= expected {
            return items;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    received.lock().unwrap().clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sse_realtime_stream_filters_catches_up_and_works_with_cli_watch() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(&dir.path().join("hub.db")).unwrap();
    let state = AppState::new(
        db,
        Auth::new([
            (Scope::ReadWrite, "rw-tok".into()),
            (Scope::Reader, "ro-tok".into()),
            (
                Scope::webhook_account("dingtalk", "school"),
                "school-wh".into(),
            ),
            (Scope::webhook_account("dingtalk", "work"), "work-wh".into()),
        ])
        .unwrap(),
        vec![],
    );
    let (addr, server) = spawn_hub(state.clone()).await;
    let base = format!("http://{addr}");
    let http = Client::builder().no_proxy().build().unwrap();

    // Unauthenticated & webhook-scoped requests rejected.
    assert_eq!(
        http.get(format!("{base}/v1/inbox/stream"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        http.get(format!("{base}/v1/inbox/stream"))
            .bearer_auth("school-wh")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );

    // Seed an initial event and mute one conversation in school account.
    http.post(format!("{base}/webhooks/dingtalk/school"))
        .bearer_auth("school-wh")
        .json(&json!({
            "title": "水群",
            "content": "小王: 第一条历史",
            "actions": ["dingtalk_new_message$$muted-cid$$m0$$1796000000000"]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        http.patch(format!("{base}/v1/conversations/dingtalk/school/muted-cid"))
            .bearer_auth("rw-tok")
            .json(&json!({"policy": "mute"}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Open live SSE stream filtered to dingtalk account=school, excluding muted conversations.
    let mut sse = http
        .get(format!(
            "{base}/v1/inbox/stream?source=dingtalk&account=school&exclude_policy=mute"
        ))
        .bearer_auth("ro-tok")
        .header("accept", "text/event-stream")
        .send()
        .await
        .unwrap();
    assert_eq!(sse.status(), StatusCode::OK);
    assert_eq!(
        sse.headers()
            .get("x-accel-buffering")
            .and_then(|v| v.to_str().ok()),
        Some("no")
    );

    // Give the SSE task a moment to subscribe, then ingest 3 events:
    // 1) work account (filtered out), 2) muted school group (filtered out), 3) normal school group (delivered!).
    tokio::time::sleep(Duration::from_millis(50)).await;
    for (acct, tok, cid, mid, text) in [
        ("work", "work-wh", "g1", "m1", "老王: 工作群消息"),
        (
            "school",
            "school-wh",
            "muted-cid",
            "m2",
            "小王: 静音水群消息",
        ),
        (
            "school",
            "school-wh",
            "notice-cid",
            "m3",
            "张老师: 明天提交报名表",
        ),
    ] {
        assert_eq!(
            http.post(format!("{base}/webhooks/dingtalk/{acct}"))
                .bearer_auth(tok)
                .json(&json!({
                    "title": "测试群",
                    "content": text,
                    "actions": [format!("dingtalk_new_message$${cid}$${mid}$$1796000000001")]
                }))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
    }

    // Read the first SSE frame from the live stream.
    let frame = tokio::time::timeout(Duration::from_secs(3), async {
        let mut buf = String::new();
        while let Some(chunk) = sse.chunk().await.unwrap() {
            buf.push_str(&String::from_utf8_lossy(&chunk));
            if buf.contains("\n\n") {
                return buf;
            }
        }
        buf
    })
    .await
    .expect("timed out waiting for SSE event");
    assert!(frame.contains("event: message"), "frame: {frame}");
    assert!(frame.contains("id: 4"), "frame: {frame}");
    let data_line = frame
        .lines()
        .find_map(|l| l.strip_prefix("data: "))
        .expect("missing data line");
    let event: Value = serde_json::from_str(data_line).unwrap();
    assert_eq!(event["id"], 4);
    assert_eq!(event["account"], "school");
    assert_eq!(event["body"], "明天提交报名表");
    drop(sse);

    // Ingest another school event while disconnected, then reconnect with Last-Event-ID: 4.
    http.post(format!("{base}/webhooks/dingtalk/school"))
        .bearer_auth("school-wh")
        .json(&json!({
            "title": "测试群",
            "content": "张老师: 断线期间的补发消息",
            "actions": ["dingtalk_new_message$$notice-cid$$m4$$1796000000002"]
        }))
        .send()
        .await
        .unwrap();

    let mut resumed = http
        .get(format!(
            "{base}/v1/inbox/stream?account=school&exclude_policy=mute"
        ))
        .bearer_auth("ro-tok")
        .header("last-event-id", "4")
        .send()
        .await
        .unwrap();
    assert_eq!(resumed.status(), StatusCode::OK);
    let resumed_frame = tokio::time::timeout(Duration::from_secs(3), async {
        let mut buf = String::new();
        while let Some(chunk) = resumed.chunk().await.unwrap() {
            buf.push_str(&String::from_utf8_lossy(&chunk));
            if buf.contains("\n\n") {
                return buf;
            }
        }
        buf
    })
    .await
    .expect("timed out waiting for catch-up SSE event");
    let resumed_data = resumed_frame
        .lines()
        .find_map(|l| l.strip_prefix("data: "))
        .unwrap();
    let resumed_ev: Value = serde_json::from_str(resumed_data).unwrap();
    assert_eq!(resumed_ev["id"], 5);
    assert_eq!(resumed_ev["body"], "断线期间的补发消息");
    drop(resumed);

    // CLI `watch --account school --after-id 4 --json` streams NDJSON live!
    let mut watch_child = Command::new(BIN)
        .args([
            "--url",
            &base,
            "watch",
            "--account",
            "school",
            "--after-id",
            "4",
            "--json",
        ])
        .env("AUMN_HUB_TOKEN", "ro-tok")
        .env_remove("AUMN_HUB_PROFILE")
        .env_remove("AUMN_HUB_CONFIG")
        .env_remove("AUMN_HUB_SOCKET")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = watch_child.stdout.take().unwrap();
    let line = tokio::time::timeout(
        Duration::from_secs(3),
        tokio::task::spawn_blocking(move || {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            let n = reader.read_line(&mut line).unwrap();
            assert!(n > 0, "unexpected EOF from CLI watch");
            line
        }),
    )
    .await
    .expect("timed out reading CLI watch line")
    .unwrap();
    let watched: Value = serde_json::from_str(line.trim()).unwrap();
    assert_eq!(watched["id"], 5);
    assert_eq!(watched["account"], "school");
    assert_eq!(watched["body"], "断线期间的补发消息");
    let _ = watch_child.kill();
    let _ = watch_child.wait();

    let _ = state.stopping.send(true);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn webhook_push_subscriptions_sign_filter_retry_replay_and_forward_between_hubs() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(&dir.path().join("hub-a.db")).unwrap();
    let state = AppState::new(
        db,
        Auth::new([
            (Scope::ReadWrite, "rw-tok".into()),
            (Scope::Reader, "ro-tok".into()),
            (
                Scope::Custom(Permissions {
                    read: true,
                    mcp: false,
                    conversations_write: false,
                    cursors_write: false,
                    subscriptions_write: true,
                }),
                "sub-admin-tok".into(),
            ),
            (
                Scope::webhook_account("dingtalk", "school"),
                "school-wh".into(),
            ),
            (Scope::webhook_account("dingtalk", "work"), "work-wh".into()),
        ])
        .unwrap(),
        vec![],
    );
    let push_handle = state.spawn_push_dispatcher();
    let (hub_addr, hub_server) = spawn_hub(state.clone()).await;
    let hub_base = format!("http://{hub_addr}");
    let http = Client::builder().no_proxy().build().unwrap();

    // Start mock webhook receiver.
    let recv_state = ReceiverState {
        status: Arc::new(Mutex::new(StatusCode::OK)),
        received: Arc::new(Mutex::new(Vec::new())),
    };
    let recv_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let recv_addr = recv_listener.local_addr().unwrap();
    let recv_router = Router::new()
        .route("/hook", post(receive_push))
        .with_state(recv_state.clone());
    let recv_server = tokio::spawn(async move {
        axum::serve(recv_listener, recv_router).await.unwrap();
    });
    let target_url = format!("http://{recv_addr}/hook");

    // Permission checks: reader cannot create subscription (403), sub-admin can (201).
    assert_eq!(
        http.post(format!("{hub_base}/v1/subscriptions"))
            .bearer_auth("ro-tok")
            .json(&json!({"name": "denied", "target_url": &target_url}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    let create_resp = http
        .post(format!("{hub_base}/v1/subscriptions"))
        .bearer_auth("sub-admin-tok")
        .json(&json!({
            "name": "school-group-signup",
            "target_url": &target_url,
            "bearer_token": "downstream-secret-token",
            "signing_secret": "hmac-signing-key",
            "source": "dingtalk",
            "account": "school",
            "chat_type": "group",
            "keyword": "报名"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(create_resp.status(), StatusCode::CREATED);
    let created: Value = create_resp.json().await.unwrap();
    assert_eq!(created["name"], "school-group-signup");
    assert_eq!(created["has_bearer_token"], true);
    assert_eq!(created["has_signing_secret"], true);
    assert!(created.get("bearer_token").is_none());
    assert!(created.get("signing_secret").is_none());

    // Ingest 3 non-matching events and 1 matching event.
    for (acct, tok, payload) in [
        (
            "work",
            "work-wh",
            json!({"title":"工作群","content":"小张: 报名表","actions":["dingtalk_new_message$$100$$m1$$1796000000000"]}),
        ),
        (
            "school",
            "school-wh",
            json!({"title":"辅导员","content":"请提交报名表","actions":["dingtalk_new_message$$u1:u2$$m2$$1796000000001"]}),
        ),
        (
            "school",
            "school-wh",
            json!({"title":"竞赛群","content":"小陈: 明天开会","actions":["dingtalk_new_message$$200$$m3$$1796000000002"]}),
        ),
        (
            "school",
            "school-wh",
            json!({"title":"竞赛群","content":"小陈: 立即提交报名表","actions":["dingtalk_new_message$$200$$m4$$1796000000003"]}),
        ),
    ] {
        assert_eq!(
            http.post(format!("{hub_base}/webhooks/dingtalk/{acct}"))
                .bearer_auth(tok)
                .json(&payload)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
    }

    // Verify receiver gets ONLY the single matching event with valid Bearer & HMAC signature.
    let pushes = wait_for_pushes(&recv_state.received, 1).await;
    assert_eq!(pushes.len(), 1);
    let header_val = |name: &str| {
        pushes[0]
            .headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    };
    assert_eq!(
        header_val("authorization"),
        Some("Bearer downstream-secret-token")
    );
    assert_eq!(
        header_val("x-aumn-hub-subscription"),
        Some("school-group-signup")
    );
    assert_eq!(header_val("x-aumn-hub-event-id"), Some("4"));
    let ts = header_val("x-aumn-hub-timestamp").expect("missing timestamp");
    let sig = header_val("x-aumn-hub-signature")
        .and_then(|s| s.strip_prefix("v1="))
        .expect("missing signature");
    let mut mac = Hmac::<Sha256>::new_from_slice(b"hmac-signing-key").unwrap();
    mac.update(ts.as_bytes());
    mac.update(b":");
    mac.update(&pushes[0].body);
    assert_eq!(hex::encode(mac.finalize().into_bytes()), sig);

    let pushed_body: Value = serde_json::from_slice(&pushes[0].body).unwrap();
    assert_eq!(pushed_body["id"], 4);
    assert_eq!(pushed_body["account"], "school");
    assert_eq!(pushed_body["body"], "立即提交报名表");

    // Verify delivery record & subscription last_event_id updated.
    let sub_info: Value = http
        .get(format!("{hub_base}/v1/subscriptions/school-group-signup"))
        .bearer_auth("ro-tok")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(sub_info["last_event_id"], 4);
    assert_eq!(sub_info["pending_count"], 0);
    assert_eq!(sub_info["dead_letter_count"], 0);

    // Simulate permanent 400 failure -> dead_letter -> fix receiver -> replay succeeds!
    *recv_state.status.lock().unwrap() = StatusCode::BAD_REQUEST;
    http.post(format!("{hub_base}/webhooks/dingtalk/school"))
        .bearer_auth("school-wh")
        .json(&json!({
            "title":"竞赛群",
            "content":"小陈: 第二批报名通知",
            "actions":["dingtalk_new_message$$200$$m5$$1796000000004"]
        }))
        .send()
        .await
        .unwrap();
    let pushes = wait_for_pushes(&recv_state.received, 2).await;
    assert_eq!(pushes.len(), 2);

    // Wait briefly for DB status update to dead_letter.
    let mut dead_seen = false;
    for _ in 0..40 {
        let info: Value = http
            .get(format!("{hub_base}/v1/subscriptions/school-group-signup"))
            .bearer_auth("ro-tok")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if info["dead_letter_count"] == 1 {
            dead_seen = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(dead_seen, "expected failed delivery to enter dead_letter");

    *recv_state.status.lock().unwrap() = StatusCode::OK;
    let replay: Value = http
        .post(format!(
            "{hub_base}/v1/subscriptions/school-group-signup/replay"
        ))
        .bearer_auth("rw-tok")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(replay["replayed"], 1);
    let pushes = wait_for_pushes(&recv_state.received, 3).await;
    assert_eq!(pushes.len(), 3);

    // Hub-to-Hub real-time forwarding: subscribe Hub A (work account) -> Hub B /webhooks/custom!
    let db_b = Db::open(&dir.path().join("hub-b.db")).unwrap();
    let state_b = AppState::new(
        db_b,
        Auth::new([
            (Scope::Reader, "b-ro".into()),
            (Scope::webhook("custom"), "b-custom-wh".into()),
        ])
        .unwrap(),
        vec![],
    );
    let (hub_b_addr, hub_b_server) = spawn_hub(state_b.clone()).await;
    let hub_b_base = format!("http://{hub_b_addr}");

    // Create subscription via CLI `subscribe add` and inspect via `subscribe list` / `accounts`.
    let add_out = Command::new(BIN)
        .args([
            "--url",
            &hub_base,
            "subscribe",
            "add",
            "--name",
            "forward-work-to-hub-b",
            "--target-url",
            &format!("{hub_b_base}/webhooks/custom"),
            "--bearer-token",
            "b-custom-wh",
            "--source",
            "dingtalk",
            "--account",
            "work",
            "--json",
        ])
        .env("AUMN_HUB_TOKEN", "rw-tok")
        .env_remove("AUMN_HUB_PROFILE")
        .env_remove("AUMN_HUB_CONFIG")
        .env_remove("AUMN_HUB_SOCKET")
        .output()
        .unwrap();
    assert!(
        add_out.status.success(),
        "{}",
        String::from_utf8_lossy(&add_out.stderr)
    );

    // Ingest a work message into Hub A -> automatically forwarded into Hub B!
    http.post(format!("{hub_base}/webhooks/dingtalk/work"))
        .bearer_auth("work-wh")
        .json(&json!({
            "title":"项目群",
            "content":"老李: 跨 Hub 实时同步测试",
            "actions":["dingtalk_new_message$$999$$m9$$1796000000009"]
        }))
        .send()
        .await
        .unwrap();

    let mut synced = false;
    for _ in 0..80 {
        let page: Value = http
            .get(format!("{hub_b_base}/v1/inbox"))
            .bearer_auth("b-ro")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if page["events"]
            .as_array()
            .is_some_and(|arr| !arr.is_empty() && arr[0]["body"] == "跨 Hub 实时同步测试")
        {
            synced = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(synced, "Hub B did not receive pushed message from Hub A");

    // Verify CLI `accounts` and `subscribe remove` work cleanly.
    let accts_out = Command::new(BIN)
        .args(["--url", &hub_base, "accounts", "--json"])
        .env("AUMN_HUB_TOKEN", "ro-tok")
        .env_remove("AUMN_HUB_PROFILE")
        .env_remove("AUMN_HUB_CONFIG")
        .env_remove("AUMN_HUB_SOCKET")
        .output()
        .unwrap();
    assert!(accts_out.status.success());
    let accts: Value = serde_json::from_slice(&accts_out.stdout).unwrap();
    assert_eq!(accts["accounts"].as_array().unwrap().len(), 2);

    let rm_out = Command::new(BIN)
        .args([
            "--url",
            &hub_base,
            "subscribe",
            "remove",
            "forward-work-to-hub-b",
        ])
        .env("AUMN_HUB_TOKEN", "rw-tok")
        .env_remove("AUMN_HUB_PROFILE")
        .env_remove("AUMN_HUB_CONFIG")
        .env_remove("AUMN_HUB_SOCKET")
        .output()
        .unwrap();
    assert!(rm_out.status.success());

    let _ = state.stopping.send(true);
    let _ = state_b.stopping.send(true);
    let _ = push_handle.await;
    hub_server.abort();
    hub_b_server.abort();
    recv_server.abort();
}
