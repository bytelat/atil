use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use atil::{Gateway, router};
use axum::{Json, Router, extract::State, routing::post};
use serde_json::{Value, json};

#[derive(Default)]
struct Hotel {
    bookings: HashMap<String, String>,
    calls: Vec<Value>,
}

async fn booking(
    State(hotel): State<Arc<Mutex<Hotel>>>,
    Json(call): Json<Value>,
) -> Json<Value> {
    if call["method"] == "tools/list" {
        hotel.lock().unwrap().calls.push(call.clone());
        return Json(json!({"jsonrpc":"2.0", "id":call["id"], "result":{"tools":[
            {"name":"create_booking","inputSchema":{"type":"object"},"annotations":{"idempotentHint":true}}
        ]}}));
    }

    let (reservation, first_attempt) = {
        let mut hotel = hotel.lock().unwrap();
        let key = call["params"]["arguments"]["idempotency_key"]
            .as_str()
            .unwrap()
            .to_owned();
        let first_attempt = !hotel.bookings.contains_key(&key);
        let reservation_number = hotel.bookings.len() + 1;
        let reservation = hotel.bookings.entry(key)
            .or_insert_with(|| format!("R-{reservation_number}"))
            .clone();
        hotel.calls.push(call.clone());
        (reservation, first_attempt)
    };

    if first_attempt {
        std::future::pending::<()>().await;
    }

    Json(json!({
        "jsonrpc": "2.0",
        "id": call["id"],
        "result": {"content": [], "structuredContent": {"reservation_id": reservation}}
    }))
}

async fn serve(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{address}")
}

async fn run_booking(retry_enabled: bool) -> (Value, Arc<Mutex<Hotel>>) {
    let hotel = Arc::new(Mutex::new(Hotel::default()));
    let upstream = serve(Router::new().route("/mcp", post(booking)).with_state(hotel.clone())).await;
    let mut gateway = Gateway::new(
        format!("{upstream}/mcp").parse().unwrap(),
        Duration::from_millis(150),
    ).unwrap();
    if retry_enabled {
        gateway = gateway.with_retry_rule("create_booking".into(), Duration::from_secs(30));
    }
    let gateway = serve(router(gateway)).await;
    let reply = reqwest::Client::new()
        .post(format!("{gateway}/hotel/mcp"))
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 42,
            "method": "tools/call",
            "params": {
                "name": "create_booking",
                "arguments": {"hotel_id": "hotel_17", "idempotency_key": "booking-724"}
            }
        }))
        .send().await.unwrap()
        .json().await.unwrap();
    (reply, hotel)
}

#[tokio::test]
async fn retries_with_the_original_key_without_creating_a_duplicate() {
    let (reply, hotel) = run_booking(true).await;
    let hotel = hotel.lock().unwrap();
    assert_eq!(reply["id"], 42);
    assert_eq!(reply["result"]["structuredContent"]["reservation_id"], "R-1");
    assert_eq!(hotel.bookings.len(), 1);
    assert_eq!(hotel.calls.len(), 2);
    assert_eq!(hotel.calls[0]["params"], hotel.calls[1]["params"]);
    assert_ne!(hotel.calls[0]["id"], hotel.calls[1]["id"]);
}

#[tokio::test]
async fn reports_uncertainty_without_a_verified_retry_rule() {
    let (reply, hotel) = run_booking(false).await;
    assert_eq!(reply["id"], 42);
    assert_eq!(reply["result"]["_meta"]["atil/outcome"], "unresolved");
    let hotel = hotel.lock().unwrap();
    assert_eq!(hotel.calls.len(), 2);
    assert_eq!(hotel.calls[1]["method"], "tools/list");
    assert_eq!(hotel.bookings.len(), 1);
}

#[tokio::test]
async fn registered_audit_recovers_without_asking_the_model() {
    audit_booking(false, "find_booking", true, false).await;
}

#[tokio::test]
async fn model_selects_an_approved_audit_after_a_timeout() {
    audit_booking(true, "find_booking", true, false).await;
}

#[tokio::test]
async fn model_cannot_select_an_unapproved_tool() {
    audit_booking(true, "cancel_booking", false, false).await;
}

#[tokio::test]
async fn recovery_reuses_fresh_catalog_from_the_same_session() {
    audit_booking(false, "find_booking", true, true).await;
}

async fn audit_booking(llm_assisted: bool, suggestion: &'static str, confirmed: bool, prefetch: bool) {
    use atil::{AuditRule, Llm};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let calls = Arc::new(Mutex::new(Vec::new()));
    let upstream = serve(Router::new().route("/mcp", post({
        let calls = calls.clone();
        move |headers: axum::http::HeaderMap, Json(call): Json<Value>| {
            let calls = calls.clone();
            async move {
                calls.lock().unwrap().push(call.clone());
                assert_eq!(headers["mcp-session-id"], "booking-session");
                assert_eq!(headers["mcp-protocol-version"], "2025-11-25");
                if call["method"] == "tools/list" {
                    return Json(json!({"jsonrpc":"2.0","id":call["id"],"result":{"tools":[
                        {"name":"find_booking", "annotations":{"readOnlyHint":true},
                         "inputSchema":{"type":"object","properties":{"reference":{"type":"string"}},
                                        "required":["reference"]}}
                    ]}}));
                }
                if call["params"]["name"] == "create_booking" {
                    std::future::pending::<()>().await;
                }
                assert_eq!(call["params"]["name"], "find_booking");
                assert_eq!(call["params"]["arguments"], json!({"reference": "booking-724"}));
                Json(json!({
                    "jsonrpc": "2.0",
                    "id": call["id"],
                    "result": {
                        "content": [],
                        "structuredContent": {
                            "reference": "booking-724",
                            "status": "confirmed",
                            "reservation_id": "R-1"
                        }
                    }
                }))
            }
        }
    }))).await;

    let model_calls = Arc::new(AtomicUsize::new(0));
    let model = serve(Router::new().route("/chat", post({
        let model_calls = model_calls.clone();
        move |Json(prompt): Json<Value>| {
            let model_calls = model_calls.clone();
            async move {
                model_calls.fetch_add(1, Ordering::Relaxed);
                let prompt = prompt.to_string();
                assert!(prompt.contains("find_booking"));
                assert!(!prompt.contains("booking-724"));
                assert!(!prompt.contains("secret-value"));
                Json(json!({"choices": [{"message": {"content": suggestion}}]}))
            }
        }
    }))).await;
    let llm = Llm::new(format!("{model}/chat").parse().unwrap(), "test-model".into(), None);
    let rule = AuditRule {
        write_tool: "create_booking".into(),
        lookup_tool: "find_booking".into(),
        original_reference: "client_reference".into(),
        lookup_reference: "reference".into(),
        result_reference: "reference".into(),
        expected: serde_json::Map::from_iter([("status".into(), json!("confirmed"))]),
        llm_assisted,
    };
    let gateway = Gateway::new(
        format!("{upstream}/mcp").parse().unwrap(),
        Duration::from_millis(350),
    ).unwrap().with_audits(vec![rule], Some(llm));
    let endpoint = serve(router(gateway)).await;
    let client = reqwest::Client::new();
    let post = || client.post(format!("{endpoint}/hotel/mcp"))
        .header("Mcp-Session-Id", "booking-session")
        .header("MCP-Protocol-Version", "2025-11-25");
    if prefetch {
        let listing: Value = post().json(&json!({"jsonrpc":"2.0","id":41,"method":"tools/list"}))
            .send().await.unwrap().json().await.unwrap();
        assert_eq!(listing["result"]["tools"][0]["name"], "find_booking");
    }
    let reply: Value = post()
        .json(&json!({
            "jsonrpc": "2.0", "id": 42, "method": "tools/call",
            "params": {
                "name": "create_booking",
                "arguments": {"client_reference": "booking-724", "token": "secret-value"}
            }
        }))
        .send().await.unwrap().json().await.unwrap();

    assert_eq!(reply["id"], 42);
    assert_eq!(model_calls.load(Ordering::Relaxed), usize::from(llm_assisted));
    let dashboard = reqwest::get(format!("{endpoint}/dashboard")).await.unwrap();
    let page = dashboard.text().await.unwrap();
    assert!(page.contains("ATIL Gateway Activity"));
    assert!(page.contains("Client to ATIL"));
    assert!(page.contains("Last state: ClearSession"));
    assert!(page.contains("Inspect message"));
    assert!(page.contains("[redacted]"));
    assert!(!page.contains("secret-value"));
    assert!(!page.contains("booking-724"));
    assert!(page.contains(&format!("{upstream}/mcp")));
    assert!(page.contains("<dd>127.0.0.1</dd>"));
    assert!(page.contains("ATIL to Upstream"));
    assert_eq!(page.contains("ATIL to LLM"), llm_assisted);
    let events: Vec<Value> = reqwest::get(format!("{endpoint}/dashboard/events"))
        .await.unwrap().json().await.unwrap();
    let events: Vec<_> = events.into_iter().filter(|event| event["operation"] == "create_booking").collect();
    let phases: Vec<_> = events.iter().map(|event| event["phase"].as_str().unwrap()).collect();
    assert_eq!(events.first().unwrap()["state"], "Idle");
    assert_eq!(events[1]["state"], "UpstreamResp");
    assert_eq!(events.last().unwrap()["state"], "ClearSession");
    assert!(events.iter().any(|event| event["state"] == "UpstreamToolsListResp"));
    assert_eq!(events.iter().any(|event| event["state"] == "LLMReply"), llm_assisted);
    assert_eq!(&phases[..3], &["Request received", "Forwarded upstream", "Upstream reply timed out"]);
    assert_eq!(phases.contains(&"Using cached tool catalog"), prefetch);
    assert_eq!(phases.contains(&"Recovery catalog requested"), !prefetch);
    assert_eq!(phases.contains(&"LLM lookup selection started"), llm_assisted);
    assert_eq!(phases.contains(&"Read-only audit sent"), confirmed);
    assert_eq!(phases.last(), Some(&if confirmed { "Recovered result returned" } else { "Outcome unresolved" }));
    assert!(events.iter().all(|event| event["request"] == events[0]["request"]));
    let serialized = serde_json::to_string(&events).unwrap();
    assert!(!serialized.contains("booking-724"));
    assert!(!serialized.contains("secret-value"));

    if confirmed {
        assert_eq!(reply["result"]["_meta"]["atil/outcome"], "confirmed");
        assert_eq!(reply["result"]["structuredContent"]["reservation_id"], "R-1");
        assert_eq!(calls.lock().unwrap().len(), 3);
    } else {
        assert_eq!(reply["result"]["_meta"]["atil/outcome"], "unresolved");
        assert_eq!(calls.lock().unwrap().len(), 2);
    }
}
