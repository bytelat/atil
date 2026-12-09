use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use axum::http::{HeaderMap, HeaderValue};
use serde_json::{Value, json};

use crate::{AuditRule, Gateway, flow::Trace, next_retry_id};

const TTL: Duration = Duration::from_secs(300);
const MAX_SESSIONS: usize = 128;
const MAX_PAGES: usize = 10;

#[derive(Clone, Default)]
pub(crate) struct Catalogs {
    entries: Arc<Mutex<HashMap<Scope, Entry>>>,
}

#[derive(PartialEq, Eq, Hash)]
struct Scope {
    session: Option<HeaderValue>,
    version: Option<HeaderValue>,
    authorization: Option<HeaderValue>,
}

impl Scope {
    fn from_headers(headers: &HeaderMap) -> Self {
        Self {
            session: headers.get("mcp-session-id").cloned(),
            version: headers.get("mcp-protocol-version").cloned(),
            authorization: headers.get("authorization").cloned(),
        }
    }
}

struct Entry {
    saved: Instant,
    tools: Arc<[Value]>,
    learned_audits: HashMap<String, AuditRule>,
}

impl Catalogs {
    pub(crate) fn save(&self, headers: &HeaderMap, tools: Vec<Value>) -> Arc<[Value]> {
        let tools: Arc<[Value]> = tools.into();
        let mut entries = self.entries.lock().expect("catalog lock poisoned");
        entries.retain(|_, entry| entry.saved.elapsed() < TTL);
        let scope = Scope::from_headers(headers);
        if entries.len() < MAX_SESSIONS || entries.contains_key(&scope) {
            entries.insert(scope, Entry {
                saved: Instant::now(), tools: tools.clone(), learned_audits: HashMap::new(),
            });
        }
        tools
    }

    fn fresh(&self, headers: &HeaderMap) -> Option<Arc<[Value]>> {
        let entries = self.entries.lock().expect("catalog lock poisoned");
        let entry = entries.get(&Scope::from_headers(headers))?;
        (entry.saved.elapsed() < TTL).then(|| entry.tools.clone())
    }

    pub(crate) fn learned_audit(&self, headers: &HeaderMap, call: &Value) -> Option<AuditRule> {
        let tool = call["params"]["name"].as_str()?;
        let entries = self.entries.lock().expect("catalog lock poisoned");
        let entry = entries.get(&Scope::from_headers(headers))?;
        let rule = entry.learned_audits.get(tool)?;
        if entry.saved.elapsed() >= TTL || !call["params"]["arguments"][&rule.original_reference]
            .as_str().is_some_and(|reference| !reference.is_empty()) {
            return None;
        }
        Some(rule.clone())
    }

    pub(crate) fn remember_audit(&self, headers: &HeaderMap, tools: &Arc<[Value]>, rule: &AuditRule) -> bool {
        let mut entries = self.entries.lock().expect("catalog lock poisoned");
        let Some(entry) = entries.get_mut(&Scope::from_headers(headers)) else { return false };
        if entry.saved.elapsed() >= TTL || !Arc::ptr_eq(&entry.tools, tools)
            || !entry.tools.iter().any(|tool| tool["name"] == rule.write_tool)
        {
            return false;
        }
        entry.learned_audits.insert(rule.write_tool.clone(), rule.clone());
        true
    }

    pub(crate) fn invalidate(&self, headers: &HeaderMap) {
        self.entries.lock().expect("catalog lock poisoned")
            .remove(&Scope::from_headers(headers));
    }
}

impl Gateway {
    pub(crate) async fn recovery_catalog(&self, headers: &HeaderMap, trace: &Trace) -> Option<Arc<[Value]>> {
        if let Some(tools) = self.catalogs.fresh(headers) {
            trace.record("Using cached tool catalog");
            return Some(tools);
        }

        let mut tools = Vec::new();
        let mut cursor = None::<String>;
        let mut seen = HashSet::new();
        for _ in 0..MAX_PAGES {
            let id = json!(format!("atil-list-{}", next_retry_id()));
            let mut request = json!({"jsonrpc":"2.0", "id": id, "method":"tools/list"});
            if let Some(cursor) = &cursor {
                request["params"] = json!({"cursor":cursor});
            }
            trace.record_message("Recovery catalog requested", Some(&request));
            let reply = self.client.post(self.upstream.clone())
                .headers(self.mcp_headers(headers, true))
                .json(&request)
                .send().await.ok()?;
            trace.observe_peer(&reply);
            let reply = crate::read_recovery_reply(reply, &id).await?;
            trace.record_message("Recovery catalog received", Some(&reply));
            tools.extend(reply["result"]["tools"].as_array()?.iter().cloned());
            match reply["result"].get("nextCursor") {
                None => return Some(self.catalogs.save(headers, tools)),
                Some(value) => {
                    let next = value.as_str()?.to_owned();
                    if !seen.insert(next.clone()) {
                        return None;
                    }
                    cursor = Some(next);
                }
            }
        }
        None
    }
}
