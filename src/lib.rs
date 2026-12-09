use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
    time::Duration,
};

use axum::{
    Router,
    body::{Body, Bytes, to_bytes},
    extract::{Request, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{any, get},
};
use reqwest::{Client, Url, redirect::Policy};
use serde_json::{Value, json};

mod audit;
mod catalog;
mod flow;
mod fsm;
mod paypal;
use flow::Flow;
use fsm::{Admission, CachedReply, MAX_ATTEMPTS, RecoveryState, Sessions};
pub use audit::{AuditRule, Llm};

const MAX_REQUEST_BYTES: usize = 2 * 1024 * 1024;

#[derive(Clone)]
pub struct Gateway {
    client: Client,
    upstream: Url,
    reply_timeout: Duration,
    retry: Option<RetryRule>,
    audits: Vec<AuditRule>,
    discover_audits: bool,
    llm: Option<Llm>,
    catalogs: catalog::Catalogs,
    paypal: Option<paypal::Sandbox>,
}

#[derive(Clone)]
struct RetryRule {
    tool: String,
    retention: Duration,
}

impl Gateway {
    pub fn new(upstream: Url, reply_timeout: Duration) -> Result<Self, reqwest::Error> {
        let paypal = (upstream.as_str() == paypal::MCP_ENDPOINT).then(|| {
            let sandbox = paypal::Sandbox::default();
            if std::env::var("ATIL_PAYPAL_DROP_NEXT_REPLY").is_ok_and(|value| value == "1") {
                sandbox.drop_reply.store(true, std::sync::atomic::Ordering::Release);
            }
            sandbox
        });
        Ok(Self {
            client: Client::builder()
                .redirect(Policy::none())
                .retry(reqwest::retry::never())
                .build()?,
            upstream,
            reply_timeout,
            retry: None,
            audits: Vec::new(),
            discover_audits: false,
            llm: None,
            catalogs: catalog::Catalogs::default(),
            paypal,
        })
    }

    fn mcp_headers(&self, incoming: &HeaderMap, recovery: bool) -> HeaderMap {
        let mut headers = if recovery { recovery_headers(incoming) } else { forwarded_headers(incoming) };
        if self.paypal.is_some() {
            if let Ok(token) = std::env::var("ATIL_PAYPAL_SANDBOX_MCP_TOKEN") {
                if let Ok(mut value) = axum::http::HeaderValue::from_str(&format!("Bearer {token}")) {
                    value.set_sensitive(true);
                    headers.insert(header::AUTHORIZATION, value);
                }
            }
        }
        headers
    }

    /// Enable replay for a tool whose provider guarantees deduplication for
    /// identical arguments, including the supplied idempotency key.
    pub fn with_retry_rule(mut self, tool: String, retention: Duration) -> Self {
        self.retry = Some(RetryRule { tool, retention });
        self
    }
    pub fn with_audits(mut self, audits: Vec<AuditRule>, llm: Option<Llm>) -> Self {
        self.audits = audits;
        self.llm = llm;
        self
    }

    pub fn with_audit_discovery(mut self, enabled: bool) -> Self {
        self.discover_audits = enabled;
        self
    }

}

#[derive(Clone)]
pub struct Routes {
    entries: Arc<RwLock<HashMap<String, Gateway>>>,
    flow: Flow,
    sessions: Sessions,
}

impl Routes {
    pub fn new(entries: HashMap<String, Gateway>) -> Self {
        Self {
            entries: Arc::new(RwLock::new(entries)),
            flow: Flow::default(),
            sessions: Sessions::new(Duration::from_secs(30)),
        }
    }

    pub fn replace(&self, entries: HashMap<String, Gateway>) {
        *self.entries.write().expect("route table lock poisoned") = entries;
    }

    pub fn with_session_retention(mut self, retention: Duration) -> Self {
        self.sessions = Sessions::new(retention);
        self
    }

    pub fn with_dashboard_params(mut self, enabled: bool) -> Self {
        self.flow.show_params = enabled;
        self
    }

    pub fn router(self) -> Router {
        Router::new()
            .route("/dashboard", get(flow::dashboard))
            .route("/dashboard/events", get(flow::events))
            .route("/dashboard/tree", get(flow::dashboard_tree))
            .route("/dashboard/app.js", get(flow::dashboard_script))
            .route("/dashboard/style.css", get(flow::dashboard_style))
            .fallback(any(route_request))
            .with_state(self)
    }
}

pub fn router(gateway: Gateway) -> Router {
    Routes::new(HashMap::from([("/hotel/mcp".into(), gateway)])).router()
}

async fn route_request(State(routes): State<Routes>, request: Request) -> Response {
    let gateway = routes
        .entries
        .read()
        .expect("route table lock poisoned")
        .get(request.uri().path())
        .cloned();

    match gateway {
        Some(gateway) => forward(gateway, request, routes.flow, routes.sessions).await,
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn forward(gateway: Gateway, request: Request, flow: Flow, sessions: Sessions) -> Response {
    let (parts, body) = request.into_parts();
    if !matches!(parts.method.as_str(), "GET" | "POST" | "DELETE") {
        return StatusCode::METHOD_NOT_ALLOWED.into_response();
    }

    let Ok(body) = to_bytes(body, MAX_REQUEST_BYTES).await else {
        return StatusCode::PAYLOAD_TOO_LARGE.into_response();
    };
    let message = serde_json::from_slice::<Value>(&body).ok();
    if let Some(call) = tool_call(&parts, message.as_ref()) {
        match sessions.enter(parts.uri.path(), &parts.headers, call) {
            Admission::Unscoped => {}
            Admission::Reject(reply) => return reply,
            Admission::Duplicate(reply) => return fsm::duplicate_reply(reply, &parts.headers, call).await,
            Admission::New(completion) => {
                let task = tokio::spawn(async move {
                    let reply = forward_once(gateway, parts, body, message, &flow).await;
                    completion.publish(&reply);
                    reply
                });
                return task.await.unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response());
            }
        }
    }
    forward_once(gateway, parts, body, message, &flow).await
}

fn tool_call<'a>(parts: &axum::http::request::Parts, message: Option<&'a Value>) -> Option<&'a Value> {
    message.filter(|message| {
        parts.method == axum::http::Method::POST
            && message["jsonrpc"] == "2.0"
            && message["method"] == "tools/call"
            && (message["id"].is_number() || message["id"].is_string())
    })
}

async fn forward_once(
    gateway: Gateway,
    parts: axum::http::request::Parts,
    body: Bytes,
    message: Option<Value>,
    flow: &Flow,
) -> Response {
    let tool_call = tool_call(&parts, message.as_ref());

    let operation = tool_call
        .and_then(|call| call["params"]["name"].as_str())
        .or_else(|| message.as_ref()?.get("method")?.as_str())
        .unwrap_or(parts.method.as_str());
    let trace = flow.start(parts.uri.path(), operation, &gateway.upstream);

    let send = || async {
        let reply = gateway
            .client
            .request(parts.method.clone(), gateway.upstream.clone())
            .headers(gateway.mcp_headers(&parts.headers, false))
            .body(body.clone())
            .send()
            .await?;
        Ok(reply)
    };

    let finish = |retained| trace.enter(if retained && parts.headers.contains_key("mcp-session-id") {
        RecoveryState::ClearSession
    } else {
        RecoveryState::Finished
    });

    trace.record_message("Request received", message.as_ref());
    trace.enter(RecoveryState::UpstreamResp);
    trace.record_message("Forwarded upstream", message.as_ref());
    if parts.method == axum::http::Method::GET {
        let response = send().await;
        if let Ok(reply) = &response {
            trace.observe_peer(reply);
        }
        let reply = upstream_response(response);
        trace.record(if reply.status().is_success() { "Upstream reply received" } else { "Upstream error" });
        finish(false);
        trace.record("Response returned");
        return reply;
    }

    if parts.method == axum::http::Method::DELETE {
        gateway.catalogs.invalidate(&parts.headers);
    }
    let started = tokio::time::Instant::now();
    let receive = async {
        let reply = send().await?;
        if let (Some(sandbox), Some(call)) = (&gateway.paypal, tool_call) {
            if reply.status().is_success() && sandbox.take_drop(call) {
                let _ = read_recovery_reply(reply, &call["id"]).await;
                trace.record("Sandbox payment reply discarded");
                return Ok::<_, reqwest::Error>(None);
            }
        }
        trace.observe_peer(&reply);
        let listing = message.as_ref().is_some_and(|message| message["method"] == "tools/list");
        let buffer_listing = listing
            && reply.content_length().is_some_and(|length| length <= MAX_REQUEST_BYTES as u64);
        if (tool_call.is_some() || buffer_listing) && reply.headers().get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.split(';').next() == Some("application/json"))
        {
            let status = reply.status();
            let headers = response_headers(reply.headers());
            let bytes = reply.bytes().await?;
            let captured: Option<Value> = (bytes.len() <= MAX_REQUEST_BYTES)
                .then(|| serde_json::from_slice(&bytes).ok()).flatten();
            if let (Some(call), Some(response)) = (tool_call, &captured) {
                if status.is_success() && response["jsonrpc"] == "2.0" && response["id"] != call["id"] {
                    trace.record("Unmatched upstream reply");
                    return Ok(None);
                }
            }
            if listing && status.is_success() {
                if let (Some(request), Some(response)) = (&message, &captured) {
                    if request["params"].get("cursor").is_none()
                        && request.get("id").is_some()
                        && response["id"] == request["id"]
                        && response["result"].get("nextCursor").is_none()
                    {
                        if let Some(tools) = response["result"]["tools"].as_array() {
                            gateway.catalogs.save(&parts.headers, tools.clone());
                        }
                    }
                }
            }
            let preview = captured.as_ref().map(|message| trace.preview(message));
            let response = if tool_call.is_some() && bytes.len() <= MAX_REQUEST_BYTES {
                CachedReply::new(status, headers, bytes).response()
            } else {
                (status, headers, bytes).into_response()
            };
            return Ok(Some((response, preview)));
        }
        let preview = json!({"http_status": reply.status().as_u16()});
        Ok(Some((upstream_response(Ok(reply)), Some(preview))))
    };
    match tokio::time::timeout(gateway.reply_timeout, receive).await {
        Ok(Ok(Some((reply, preview)))) => {
            let phase = if reply.status().is_success() { "Upstream reply received" } else { "Upstream error" };
            trace.record_preview(phase, preview.clone());
            finish(reply.extensions().get::<CachedReply>().is_some());
            trace.record_preview("Response returned", preview);
            return reply;
        }
        Ok(Ok(None)) => {}
        Ok(Err(_)) => trace.record("Upstream connection failed"),
        Err(_) => trace.record("Upstream reply timed out"),
    }

    let Some(call) = tool_call else {
        finish(false);
        trace.record("Return upstream connection error");
        return StatusCode::BAD_GATEWAY.into_response();
    };

    let mut attempts = 1;
    let mut state = RecoveryState::DecideReplay;
    let mut lookup = None;
    let mut candidates = Vec::new();
    let mut catalog = None;
    let mut learned_from_model = false;

    loop {
        trace.enter(state);
        state = match state {
            RecoveryState::Idle | RecoveryState::Finished => unreachable!("invalid recovery state"),
            RecoveryState::DecideReplay => {
                trace.record("Evaluate recovery rules");
                let can_retry = attempts < MAX_ATTEMPTS && gateway.retry.as_ref().is_some_and(|rule| {
                    call["params"]["name"] == rule.tool
                        && call["params"]["arguments"]["idempotency_key"].as_str().is_some_and(|key| !key.is_empty())
                        && rule.retention.saturating_sub(started.elapsed()) > gateway.reply_timeout
                });
                if can_retry {
                    RecoveryState::UpstreamResp
                } else if gateway.paypal.is_some() && call["params"]["name"] == "pay_order" {
                    RecoveryState::UpstreamAuditResp
                } else if let Some(rule) = gateway.catalogs.learned_audit(&parts.headers, call)
                    .filter(|rule| !gateway.audits.iter().any(|configured| {
                        !configured.llm_assisted && configured.write_tool == rule.write_tool
                    }))
                {
                    trace.record_preview("Using learned audit rule", Some(json!({"lookup_tool": rule.lookup_tool})));
                    lookup = Some(rule);
                    RecoveryState::UpstreamAuditResp
                } else {
                    RecoveryState::UpstreamToolsListResp
                }
            }
            RecoveryState::UpstreamResp => {
                attempts += 1;
                let mut retry = call.clone();
                retry["id"] = json!(format!("atil-retry-{}", next_retry_id()));
                trace.record_message("Idempotent retry started", Some(&retry));
                let exchange = async {
                    let reply = gateway.client.post(gateway.upstream.clone())
                        .headers(gateway.mcp_headers(&parts.headers, true)).json(&retry).send().await.ok()?;
                    trace.observe_peer(&reply);
                    read_recovery_reply(reply, &retry["id"]).await
                };
                match tokio::time::timeout(gateway.reply_timeout, exchange).await {
                    Ok(Some(mut reply)) if reply.get("result").is_some() && reply["result"]["isError"] != true => {
                        trace.record_message("Retry recovered result", Some(&reply));
                        reply["id"] = call["id"].clone();
                        finish(true);
                        trace.record_message("Recovered result returned", Some(&reply));
                        return CachedReply::json(&reply).response();
                    }
                    Err(_) => trace.record("Upstream reply timed out"),
                    _ => trace.record("Retry outcome inconclusive"),
                }
                RecoveryState::DecideReplay
            }
            RecoveryState::UpstreamToolsListResp => {
                match tokio::time::timeout(gateway.reply_timeout, gateway.recovery_catalog(&parts.headers, &trace)).await {
                    Ok(Some(tools)) => {
                        candidates = gateway.audit_candidates(call, &tools);
                        if let Some(rule) = candidates.iter().find(|rule| !rule.llm_assisted) {
                            lookup = Some((*rule).clone());
                            RecoveryState::UpstreamAuditResp
                        } else if gateway.llm.is_some() && (!candidates.is_empty() || gateway.discover_audits) {
                            catalog = Some(tools);
                            RecoveryState::LlmReply
                        } else {
                            trace.record("No approved lookup available");
                            RecoveryState::ClearSession
                        }
                    }
                    Err(_) => {
                        trace.record("Tool catalog timed out");
                        RecoveryState::ClearSession
                    }
                    Ok(None) => {
                        trace.record("Recovery catalog unavailable");
                        RecoveryState::ClearSession
                    }
                }
            }
            RecoveryState::LlmReply => {
                let tools = catalog.as_deref().unwrap_or_default();
                let select = async {
                    if candidates.is_empty() {
                        gateway.discover_audit(call, &trace, tools).await
                    } else {
                        gateway.choose_audit(&candidates, call, &trace, tools).await.cloned()
                    }
                };
                let timeout = gateway.llm.as_ref().and_then(|llm| llm.timeout)
                    .unwrap_or(gateway.reply_timeout);
                match tokio::time::timeout(timeout, select).await {
                    Ok(Some(rule)) => {
                        learned_from_model = candidates.is_empty();
                        lookup = Some(rule);
                        RecoveryState::UpstreamAuditResp
                    }
                    Err(_) => {
                        trace.record("LLM reply timed out");
                        RecoveryState::ClearSession
                    }
                    Ok(None) => RecoveryState::ClearSession,
                }
            }
            RecoveryState::UpstreamAuditResp => {
                let audit = async {
                    if let Some(rule) = &lookup {
                        gateway.audit(call, &parts.headers, &trace, rule).await
                    } else {
                        gateway.paypal_audit(call, &trace).await
                    }
                };
                match tokio::time::timeout(gateway.reply_timeout, audit).await {
                    Ok(Some(reply)) => {
                        trace.record("Audit confirmed outcome");
                        if learned_from_model
                            && let (Some(tools), Some(rule)) = (&catalog, &lookup)
                            && gateway.catalogs.remember_audit(&parts.headers, tools, rule)
                        {
                            trace.record_preview("Learned audit rule saved", Some(json!({
                                "write_tool": rule.write_tool, "lookup_tool": rule.lookup_tool
                            })));
                        }
                        finish(true);
                        trace.record_message("Recovered result returned", Some(&reply));
                        return CachedReply::json(&reply).response();
                    }
                    Err(_) => trace.record("Audit reply timed out"),
                    Ok(None) => trace.record("Audit outcome inconclusive"),
                }
                RecoveryState::ClearSession
            }
            RecoveryState::ClearSession => break,
        };
    }

    let unresolved = json!({
        "jsonrpc": "2.0",
        "id": call["id"],
        "result": {
            "isError": true,
            "content": [{"type": "text", "text": "Outcome unresolved. The upstream write may have completed."}],
            "_meta": {"atil/outcome": "unresolved"}
        }
    });
    finish(true);
    trace.record_message("Outcome unresolved", Some(&unresolved));
    CachedReply::json(&unresolved).response()
}

fn next_retry_id() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

async fn read_recovery_reply(mut reply: reqwest::Response, id: &Value) -> Option<Value> {
    if !reply.status().is_success() {
        return None;
    }
    let streaming = reply.headers().get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with("text/event-stream"));
    let mut data = Vec::new();
    let mut consumed = 0;
    let mut event_data = Vec::new();
    while let Some(chunk) = reply.chunk().await.ok()? {
        if data.len() + chunk.len() > MAX_REQUEST_BYTES {
            return None;
        }
        data.extend_from_slice(&chunk);
        if streaming {
            while let Some(end) = data[consumed..].iter().position(|byte| *byte == b'\n') {
                let line = &data[consumed..consumed + end];
                consumed += end + 1;
                let line = line.strip_suffix(b"\r").unwrap_or(line);
                if let Some(value) = line.strip_prefix(b"data:") {
                    event_data.extend_from_slice(value.strip_prefix(b" ").unwrap_or(value));
                    event_data.push(b'\n');
                } else if line.is_empty() && !event_data.is_empty() {
                    if let Ok(message) = serde_json::from_slice::<Value>(&event_data) {
                        if message["id"] == *id {
                            return Some(message);
                        }
                    }
                    event_data.clear();
                }
            }
        }
    }
    let message: Value = serde_json::from_slice(&data).ok()?;
    (message["id"] == *id).then_some(message)
}

fn recovery_headers(headers: &HeaderMap) -> HeaderMap {
    let mut headers = forwarded_headers(headers);
    headers.remove("last-event-id");
    headers.insert(header::ACCEPT, axum::http::HeaderValue::from_static("application/json, text/event-stream"));
    headers.insert(header::CONTENT_TYPE, axum::http::HeaderValue::from_static("application/json"));
    headers
}

fn forwarded_headers(headers: &HeaderMap) -> HeaderMap {
    let mut forwarded = HeaderMap::new();
    for name in [
        "accept",
        "content-type",
        "mcp-protocol-version",
        "mcp-session-id",
        "last-event-id",
    ] {
        if let Some(value) = headers.get(name) {
            forwarded.insert(name, value.clone());
        }
    }
    forwarded
}

fn upstream_response(reply: Result<reqwest::Response, reqwest::Error>) -> Response {
    let Ok(reply) = reply else {
        return StatusCode::BAD_GATEWAY.into_response();
    };
    let status = reply.status();
    (status, response_headers(reply.headers()), Body::from_stream(reply.bytes_stream())).into_response()
}

fn response_headers(source: &HeaderMap) -> HeaderMap {
    let mut headers = forwarded_headers(source);
    for name in [header::CACHE_CONTROL, header::RETRY_AFTER, header::WWW_AUTHENTICATE] {
        if let Some(value) = source.get(&name) {
            headers.insert(name, value.clone());
        }
    }
    headers
}
