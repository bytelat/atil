use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fmt::Write,
    net::IpAddr,
    sync::{Arc, Mutex},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use axum::{Json, extract::State, http::header, response::{Html, IntoResponse}};
use serde::Serialize;
use serde_json::{Map, Value, json};

use crate::{Routes, fsm::RecoveryState, next_retry_id};

const EVENT_LIMIT: usize = 500;

#[derive(Clone, Default)]
pub(crate) struct Flow {
    events: Arc<Mutex<VecDeque<Event>>>,
    pub(crate) show_params: bool,
}

#[derive(Clone, Serialize)]
struct Event {
    request: u64,
    route: String,
    operation: String,
    phase: &'static str,
    state: &'static str,
    time_ms: u128,
    elapsed_ms: u128,
    upstream_server: String,
    upstream_ip: Option<IpAddr>,
    message: Option<Value>,
}

pub(crate) struct Trace {
    flow: Flow,
    request: u64,
    route: String,
    operation: String,
    started: Instant,
    upstream_server: String,
    upstream_ip: Mutex<Option<IpAddr>>,
    state: Mutex<RecoveryState>,
}

impl Flow {
    pub(crate) fn start(&self, route: &str, operation: &str, upstream: &reqwest::Url) -> Trace {
        let mut server = upstream.clone();
        server.set_query(None);
        server.set_fragment(None);
        let _ = server.set_username("");
        let _ = server.set_password(None);
        Trace {
            flow: self.clone(),
            request: next_retry_id(),
            route: route.to_owned(),
            operation: operation.chars().take(128).collect(),
            started: Instant::now(),
            upstream_server: server.into(),
            upstream_ip: Mutex::new(None),
            state: Mutex::new(RecoveryState::Idle),
        }
    }
}

impl Trace {
    pub(crate) fn enter(&self, state: RecoveryState) {
        *self.state.lock().expect("trace state lock poisoned") = state;
    }

    pub(crate) fn observe_peer(&self, response: &reqwest::Response) {
        if let Some(address) = response.remote_addr() {
            *self.upstream_ip.lock().expect("peer address lock poisoned") = Some(address.ip());
        }
    }

    pub(crate) fn record(&self, phase: &'static str) {
        self.record_preview(phase, None);
    }

    pub(crate) fn record_message(&self, phase: &'static str, message: Option<&Value>) {
        self.record_preview(phase, message.map(|message| self.preview(message)));
    }

    pub(crate) fn record_llm_request(
        &self, phase: &'static str, provider: Option<&str>, body: &Value, context: &Value,
    ) {
        let mut preview = json!({
            "provider": provider,
            "model": body["model"],
            "write_tool": context["write_tool"],
            "catalog_tools": context["tool_catalog"].as_array().map_or(0, Vec::len)
        });
        if self.flow.show_params {
            let context = dashboard_values(context);
            preview["request"] = json!({
                "model": body["model"],
                "messages": [
                    body["messages"][0],
                    {"role": "user", "content": context.to_string()}
                ]
            });
        }
        self.record_preview(phase, Some(preview));
    }

    pub(crate) fn preview(&self, message: &Value) -> Value {
        let mut preview = message_preview(message);
        if !self.flow.show_params {
            return preview;
        }
        if message["method"] == "tools/call" {
            if let Some(arguments) = message["params"].get("arguments") {
                preview["params"]["arguments"] = dashboard_values(arguments);
            }
        }
        if let Some(data) = message["result"].get("structuredContent") {
            preview["result"]["structuredContent"] = dashboard_values(data);
        }
        if let Some(content) = message["result"].get("content") {
            let mut visible = dashboard_values(content);
            if let Some(blocks) = visible.as_array_mut() {
                for block in blocks {
                    let Some(text) = block["text"].as_str() else { continue };
                    let Ok(data) = serde_json::from_str::<Value>(text) else { continue };
                    let safe = redact_credentials(&data);
                    if safe != data {
                        block["text"] = json!(safe.to_string());
                    }
                }
            }
            preview["result"]["content"] = visible;
        }
        preview
    }

    pub(crate) fn record_preview(&self, phase: &'static str, message: Option<Value>) {
        let event = Event {
            request: self.request,
            route: self.route.clone(),
            operation: self.operation.clone(),
            phase,
            state: self.state.lock().expect("trace state lock poisoned").name(),
            time_ms: SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis(),
            elapsed_ms: self.started.elapsed().as_millis(),
            upstream_server: self.upstream_server.clone(),
            upstream_ip: *self.upstream_ip.lock().expect("peer address lock poisoned"),
            message,
        };
        let mut events = self.flow.events.lock().expect("flow event lock poisoned");
        if events.len() == EVENT_LIMIT {
            events.pop_front();
        }
        events.push_back(event);
    }
}

fn message_preview(message: &Value) -> Value {
    let mut preview = Map::new();
    if message["jsonrpc"] == "2.0" {
        preview.insert("jsonrpc".into(), json!("2.0"));
    }
    if let Some(id) = message.get("id") {
        preview.insert("id".into(), if id.is_number() || id.is_null() {
            id.clone()
        } else {
            json!("[string ID hidden]")
        });
    }
    if let Some(method) = message["method"].as_str() {
        preview.insert("method".into(), json!(short_label(method)));
    }
    if let Some(params) = message["params"].as_object() {
        let mut safe = Map::new();
        if let Some(name) = params.get("name").and_then(Value::as_str) {
            safe.insert("name".into(), json!(short_label(name)));
        }
        if let Some(arguments) = params.get("arguments").and_then(Value::as_object) {
            let names: Map<_, _> = arguments.keys().take(20)
                .map(|name| (short_label(name), json!("[redacted]"))).collect();
            safe.insert("arguments".into(), Value::Object(names));
        }
        for key in ["cursor", "_meta", "clientInfo", "capabilities"] {
            if params.contains_key(key) {
                safe.insert(key.into(), json!("[redacted]"));
            }
        }
        if !safe.is_empty() {
            preview.insert("params".into(), Value::Object(safe));
        }
    }
    if let Some(result) = message.get("result") {
        let mut safe = Map::new();
        if let Some(tools) = result["tools"].as_array() {
            safe.insert("tools".into(), json!(tools.iter().take(40)
                .filter_map(|tool| tool["name"].as_str())
                .map(|name| json!({"name": short_label(name)})).collect::<Vec<_>>()));
            if tools.len() > 40 {
                safe.insert("additionalToolCount".into(), json!(tools.len() - 40));
            }
        }
        if let Some(is_error) = result["isError"].as_bool() {
            safe.insert("isError".into(), json!(is_error));
        }
        if let Some(outcome @ ("confirmed" | "unresolved")) = result["_meta"]["atil/outcome"].as_str() {
            safe.insert("_meta".into(), json!({"atil/outcome": outcome}));
        }
        for key in ["content", "structuredContent", "nextCursor", "serverInfo", "capabilities"] {
            if result.get(key).is_some() {
                safe.insert(key.into(), json!("[redacted]"));
            }
        }
        preview.insert("result".into(), Value::Object(safe));
    }
    if let Some(error) = message.get("error") {
        preview.insert("error".into(), json!({
            "code": error["code"].as_i64(),
            "message": "[redacted]"
        }));
    }
    Value::Object(preview)
}

fn dashboard_values(arguments: &Value) -> Value {
    // The activity feed is bounded independently of request size.
    if serde_json::to_vec(arguments).map_or(true, |bytes| bytes.len() > 8 * 1024) {
        return json!("[values exceed 8 KiB preview limit]");
    }

    redact_credentials(arguments)
}

fn redact_credentials(arguments: &Value) -> Value {
    match arguments {
        Value::Object(fields) => Value::Object(fields.iter().map(|(name, value)| {
            let key = name.to_ascii_lowercase().replace(['_', '-', ' '], "");
            let secret = key.contains("token")
                || key.contains("password")
                || key.contains("secret")
                || key.contains("credential")
                || matches!(key.as_str(), "apikey" | "authorization" | "cookie" | "idempotencykey");
            (name.clone(), if secret { json!("[redacted]") } else { redact_credentials(value) })
        }).collect()),
        Value::Array(items) => Value::Array(items.iter().map(redact_credentials).collect()),
        _ => arguments.clone(),
    }
}

fn short_label(value: &str) -> String {
    value.chars().take(96).collect()
}

pub(crate) async fn dashboard(State(routes): State<Routes>) -> impl IntoResponse {
    let params = if routes.flow.show_params { "<span>Message values enabled</span>" } else { "" };
    let html = include_str!("dashboard.html")
        .replace("<!-- PARAMETER MODE -->", params)
        .replace("<!-- ACTIVITY -->", &request_tree(&routes.flow));
    ([(header::CACHE_CONTROL, "no-store")], Html(html))
}

pub(crate) async fn dashboard_tree(State(routes): State<Routes>) -> impl IntoResponse {
    ([(header::CACHE_CONTROL, "no-store")], Html(request_tree(&routes.flow)))
}

fn request_tree(flow: &Flow) -> String {
    let events = flow.events.lock().expect("flow event lock poisoned").clone();
    let mut requests: BTreeMap<u64, Vec<&Event>> = BTreeMap::new();
    for event in events.iter() {
        requests.entry(event.request).or_default().push(event);
    }
    if requests.is_empty() {
        return "<p>Waiting for MCP traffic.</p>".into();
    }

    let mut html = String::from("<ul class=\"request-tree\">");
    for (index, (id, steps)) in requests.iter().rev().enumerate() {
        let first = steps[0];
        let last = steps[steps.len() - 1];
        let outcome = match last.phase {
            "Outcome unresolved" => "unresolved",
            "Upstream error" => "error",
            "Response returned" if steps.iter().any(|event| event.phase == "Upstream error") => "error",
            _ => "active",
        };
        let ips: BTreeSet<_> = steps.iter().filter_map(|step| step.upstream_ip).collect();
        let peer = if ips.is_empty() {
            "Unavailable".into()
        } else {
            ips.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ")
        };
        let open = if index == 0 { " open" } else { "" };
        let _ = write!(
            html,
            "<li><details data-request=\"{id}\" data-outcome=\"{outcome}\"{open}>\
             <summary><span class=\"operation\">{}</span> \
             <span class=\"request-meta\">{} · Request {id}</span> \
             <span class=\"status\">{}</span> <span class=\"fsm-state\">Last state: {}</span></summary><div class=\"sequence\">\
             <dl class=\"upstream-details\"><dt>Upstream MCP server</dt><dd>{}</dd>\
             <dt>Connected IP</dt><dd>{peer}</dd></dl>\
             <div class=\"lanes\"><span>Client</span><span>ATIL</span>\
             <span>Upstream</span><span>LLM</span></div><ol class=\"steps\">",
            escape_text(&first.operation),
            escape_text(&first.route),
            escape_text(last.phase),
            last.state,
            escape_text(&first.upstream_server),
        );
        for (step_index, step) in steps.iter().enumerate() {
            render_message(&mut html, step, step_index);
        }
        html.push_str("</ol></div></details></li>");
    }
    html.push_str("</ul>");
    html
}

fn render_message(html: &mut String, event: &Event, step_index: usize) {
    let (from, to) = match event.phase {
        "Request received" => (1, 2),
        "Forwarded upstream" | "Read-only audit sent" | "Idempotent retry started" | "Recovery catalog requested" | "PayPal order audit requested" => (2, 3),
        "Upstream reply received" | "Retry recovered result" | "Audit lookup reply received" | "Recovery catalog received" | "PayPal order audit received" => (3, 2),
        "Response returned" | "Recovered result returned" | "Outcome unresolved" => (2, 1),
        "LLM lookup selection started" | "LLM audit discovery started" => (2, 4),
        "LLM selected approved lookup" | "LLM audit proposal validated" | "LLM audit proposal rejected"
        | "LLM found no audit" | "LLM reply did not match the audit proposal format"
        | "LLM endpoint returned an error" | "LLM response was not valid JSON"
        | "LLM response had no message content" => (4, 2),
        _ => (2, 2),
    };
    let (start, end, direction) = if from == to {
        (3, 6, "note")
    } else {
        (
            2 * from.min(to),
            2 * from.max(to),
            if from < to { "right" } else { "left" },
        )
    };
    let actor = |lane: usize| ["Client", "ATIL", "Upstream", "LLM"][lane - 1];
    let description = if from == to {
        actor(from).to_owned()
    } else {
        format!("{} to {}", actor(from), actor(to))
    };
    let _ = write!(
        html,
        "<li class=\"step\"><div class=\"message {direction} lanes-{start}-{end}\">\
         <span class=\"sr-only\">{description}. </span>\
         <span class=\"message-label\"><span class=\"fsm-state\">{}</span> {} <span class=\"timing\">+{} ms</span></span>\
         ",
        event.state,
        escape_text(event.phase),
        event.elapsed_ms,
    );
    if direction != "note" {
        let fallback = json!({"preview": "No JSON message captured for this step"});
        let preview = event.message.as_ref().unwrap_or(&fallback);
        let preview = serde_json::to_string_pretty(preview).unwrap_or_default();
        let tooltip_id = format!("message-{}-{step_index}", event.request);
        let _ = write!(
            html,
            "<span class=\"arrow-hit\"><button type=\"button\" class=\"arrow-preview\" aria-label=\"Inspect message\" aria-describedby=\"{tooltip_id}\">\
             <span class=\"arrow\" aria-hidden=\"true\"></span></button></span>\
             <pre class=\"message-preview\" id=\"{tooltip_id}\" role=\"tooltip\" hidden>{}</pre>",
            escape_text(&preview),
        );
    }
    html.push_str("</div></li>");
}

fn escape_text(text: &str) -> String {
    text.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;")
}

pub(crate) async fn dashboard_style() -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, "text/css; charset=utf-8"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        include_str!("dashboard.css"),
    )
}

pub(crate) async fn dashboard_script() -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, "text/javascript; charset=utf-8"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        include_str!("dashboard.js"),
    )
}

pub(crate) async fn events(State(routes): State<Routes>) -> impl IntoResponse {
    let events: Vec<_> = routes.flow.events.lock().expect("flow event lock poisoned")
        .iter().cloned().collect();
    ([(header::CACHE_CONTROL, "no-store")], Json(events))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn displays_structured_reply_only_in_parameter_mode() {
        let upstream = "http://localhost:3000/mcp".parse().unwrap();
        let response = json!({"jsonrpc":"2.0","id":1,"result":{
            "structuredContent":{"sum":5,"sessionToken":"hidden"},
            "content":[{"type":"text","text":"Reply text"},
                       {"type":"text","text":"{\"api_key\":\"hidden\",\"sum\":5}"}]
        }});
        let default = Flow::default().start("/mcp", "add", &upstream);
        assert_eq!(default.preview(&response)["result"]["structuredContent"], "[redacted]");

        let flow = Flow { show_params: true, ..Flow::default() };
        let trace = flow.start("/mcp", "add", &upstream);
        let result = trace.preview(&response);
        assert_eq!(result["result"]["structuredContent"], json!({"sum":5,"sessionToken":"[redacted]"}));
        assert_eq!(result["result"]["content"][0]["text"], "Reply text");
        assert_eq!(result["result"]["content"][1]["text"], r#"{"api_key":"[redacted]","sum":5}"#);
    }

    #[test]
    fn parameter_mode_keeps_values_and_hides_nested_secrets() {
        let args = json!({"account_id":42,"filters":{"limit":5,"api_key":"secret"},
                          "rows":[{"amount":1,"sessionToken":"hidden"}]});
        let safe = dashboard_values(&args);
        assert_eq!(safe["account_id"], 42);
        assert_eq!(safe["filters"]["limit"], 5);
        assert_eq!(safe["filters"]["api_key"], "[redacted]");
        assert_eq!(safe["rows"][0]["amount"], 1);
        assert_eq!(safe["rows"][0]["sessionToken"], "[redacted]");
    }
}
