use std::{
    collections::HashMap,
    convert::Infallible,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    body::Bytes,
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response, Sse, sse::Event},
};
use futures_util::{StreamExt, stream};
use serde_json::{Value, json};
use tokio::{sync::watch, time::Instant};

pub(crate) const MAX_ATTEMPTS: u8 = 3;
const MAX_RETAINED_CALLS: usize = 256;

#[derive(Clone, Copy)]
pub(crate) enum RecoveryState {
    Idle,
    DecideReplay,
    UpstreamResp,
    UpstreamToolsListResp,
    LlmReply,
    UpstreamAuditResp,
    ClearSession,
    Finished,
}

impl RecoveryState {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Idle => "Idle",
            Self::DecideReplay => "DecideReplay",
            Self::UpstreamResp => "UpstreamResp",
            Self::UpstreamToolsListResp => "UpstreamToolsListResp",
            Self::LlmReply => "LLMReply",
            Self::UpstreamAuditResp => "UpstreamAuditResp",
            Self::ClearSession => "ClearSession",
            Self::Finished => "Finished",
        }
    }
}

#[derive(Clone)]
pub(crate) struct Sessions {
    inner: Arc<Mutex<HashMap<Key, Entry>>>,
    long_timeout: Duration,
}

impl Sessions {
    pub(crate) fn new(long_timeout: Duration) -> Self {
        Self { inner: Arc::default(), long_timeout }
    }

    pub(crate) fn enter(&self, route: &str, headers: &HeaderMap, request: &Value) -> Admission {
        let Some(session) = headers.get("mcp-session-id") else {
            return Admission::Unscoped;
        };
        let id = request["id"].clone();
        let key = Key {
            route: route.into(),
            session: session.clone(),
            authorization: headers.get("authorization").cloned(),
            id: id.to_string(),
        };
        let mut entries = self.inner.lock().expect("sessions lock poisoned");
        if let Some(entry) = entries.get(&key) {
            return if entry.request == *request {
                Admission::Duplicate(entry.reply.clone())
            } else {
                Admission::Reject(rpc_error(&id, -32600, "Request ID already belongs to a different call"))
            };
        }
        if entries.len() >= MAX_RETAINED_CALLS {
            return Admission::Reject(rpc_error(&id, -32000, "ATIL session capacity reached"));
        }

        let (sender, receiver) = watch::channel(None);
        entries.insert(key.clone(), Entry { request: request.clone(), reply: receiver });
        Admission::New(Completion { sessions: self.clone(), key, sender, id })
    }
}

#[derive(Clone, Eq, Hash, PartialEq)]
struct Key {
    route: String,
    session: HeaderValue,
    authorization: Option<HeaderValue>,
    id: String,
}

struct Entry {
    request: Value,
    reply: watch::Receiver<Option<CachedReply>>,
}

pub(crate) enum Admission {
    Unscoped,
    Duplicate(watch::Receiver<Option<CachedReply>>),
    New(Completion),
    Reject(Response),
}

pub(crate) struct Completion {
    sessions: Sessions,
    key: Key,
    sender: watch::Sender<Option<CachedReply>>,
    id: Value,
}

impl Completion {
    pub(crate) fn publish(&self, response: &Response) {
        if let Some(reply) = response.extensions().get::<CachedReply>() {
            self.sender.send_replace(Some(reply.clone()));
        }
    }
}

impl Drop for Completion {
    fn drop(&mut self) {
        // A response that cannot be replayed, or a task that exits early, still
        // consumes the request ID for the retention window.
        self.sender.send_if_modified(|slot| {
            if slot.is_some() {
                return false;
            }
            *slot = Some(CachedReply::json(&json!({
                "jsonrpc":"2.0","id":self.id,
                "error":{"code":-32000,"message":"The original response cannot be replayed"}
            })));
            true
        });
        let sessions = self.sessions.clone();
        let deadline = Instant::now() + sessions.long_timeout;
        let key = self.key.clone();
        tokio::spawn(async move {
            tokio::time::sleep_until(deadline).await;
            sessions.inner.lock().expect("sessions lock poisoned").remove(&key);
        });
    }
}

#[derive(Clone)]
pub(crate) struct CachedReply {
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
}

impl CachedReply {
    pub(crate) fn new(status: StatusCode, headers: HeaderMap, body: Bytes) -> Self {
        Self { status, headers, body }
    }

    pub(crate) fn json(value: &Value) -> Self {
        let mut headers = HeaderMap::new();
        headers.insert(axum::http::header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
        Self::new(StatusCode::OK, headers, Bytes::from(value.to_string()))
    }

    pub(crate) fn response(&self) -> Response {
        let mut response = (self.status, self.headers.clone(), self.body.clone()).into_response();
        response.extensions_mut().insert(self.clone());
        response
    }
}

pub(crate) async fn duplicate_reply(
    mut reply: watch::Receiver<Option<CachedReply>>,
    headers: &HeaderMap,
    call: &Value,
) -> Response {
    let token = call["params"]["_meta"].get("progressToken")
        .filter(|token| token.is_number() || token.is_string());
    let accepts_sse = headers.get(axum::http::header::ACCEPT)
        .and_then(|header| header.to_str().ok())
        .is_some_and(|accept| accept.split(',').any(|mime| mime.trim() == "text/event-stream"));

    if let Some(token) = token.filter(|_| accepts_sse && reply.borrow().is_none()) {
        let id = call["id"].clone();
        let progress = json!({"jsonrpc":"2.0","method":"notifications/progress",
            "params":{"progressToken":token,"progress":0,"message":"ATIL is waiting for the original call"}});
        let events = stream::once(async move {
            Ok::<_, Infallible>(Event::default().data(progress.to_string()))
        }).chain(stream::once(async move {
            let result = reply.wait_for(Option::is_some).await.ok()
                .and_then(|slot| slot.as_ref().cloned())
                .and_then(|cached| serde_json::from_slice::<Value>(&cached.body).ok())
                .unwrap_or_else(|| json!({"jsonrpc":"2.0","id":id,
                    "error":{"code":-32000,"message":"The original response cannot be replayed"}}));
            Ok(Event::default().data(result.to_string()))
        }));
        return Sse::new(events).into_response();
    }

    match reply.wait_for(Option::is_some).await {
        Ok(result) => result.as_ref().expect("completed reply").response(),
        Err(_) => StatusCode::BAD_GATEWAY.into_response(),
    }
}

fn rpc_error(id: &Value, code: i32, message: &str) -> Response {
    CachedReply::json(&json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}}))
        .response()
}
