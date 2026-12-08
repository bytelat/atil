use std::{
    collections::HashMap,
    future::pending,
    io,
    sync::{Arc, Mutex},
    time::Duration,
};

use atil::{Gateway, Llm, Routes};
use axum::{Json, Router, extract::State, routing::post};
use serde_json::{Value, json};

const SCENARIOS: &[&str] = &[
    "success", "retry", "audit", "retry-limit", "unresolved", "audit-timeout", "duplicate", "llm",
];

type Error = Box<dyn std::error::Error + Send + Sync>;

#[derive(Default)]
struct Orders {
    writes: Vec<Value>,
    captures: usize,
}

#[derive(Clone)]
struct Fixture {
    scenario: String,
    orders: Arc<Mutex<Orders>>,
}

async fn upstream(State(fixture): State<Fixture>, Json(request): Json<Value>) -> Json<Value> {
    let id = &request["id"];
    let operation = request["params"]["name"].as_str();
    if request["method"] == "notifications/initialized" {
        return Json(json!({"jsonrpc":"2.0","id":null,"result":{}}));
    }
    let result = match (request["method"].as_str(), operation) {
        (Some("initialize"), _) => json!({"protocolVersion":"2025-11-25","capabilities":{"tools":{}},
                                          "serverInfo":{"name":"atil-cli-fixture","version":"1"}}),
        (Some("tools/list"), _) => json!({"tools":[{
            "name":"get_order","annotations":{"readOnlyHint":true},
            "inputSchema":{"type":"object","properties":{"order_id":{"type":"string"}},"required":["order_id"]}
        }]}),
        (_, Some("pay_order")) => {
            let attempt = {
                let mut orders = fixture.orders.lock().unwrap();
                orders.writes.push(request.clone());
                if orders.captures == 0 {
                    orders.captures = 1;
                }
                orders.writes.len()
            };
            if matches!(fixture.scenario.as_str(), "retry-limit" | "audit-timeout" | "unresolved" | "audit" | "llm" | "duplicate")
                || (fixture.scenario == "retry" && attempt == 1)
            {
                return pending().await;
            }
            payment_result()
        }
        (_, Some("get_order")) if fixture.scenario == "audit-timeout" => return pending().await,
        (_, Some("get_order")) => payment_result(),
        _ => return Json(json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"Unknown fixture operation"}})),
    };
    Json(json!({"jsonrpc":"2.0","id":id,"result":result}))
}

fn payment_result() -> Value {
    json!({"content":[],"structuredContent":{"id":"DEMOORDER1","status":"COMPLETED",
        "purchase_units":[{"payments":{"captures":[{"id":"DEMOCAPTURE1","status":"COMPLETED"}]}}]}})
}

async fn start(app: Router) -> io::Result<(String, tokio::task::JoinHandle<()>)> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let task = tokio::spawn(async move { axum::serve(listener, app).await.expect("serving fixture") });
    Ok((url, task))
}

fn check(condition: bool, message: &str) -> Result<(), Error> {
    if condition {
        Ok(())
    } else {
        Err(io::Error::other(message).into())
    }
}

async fn run(scenario: &str) -> Result<(), Error> {
    let orders = Arc::new(Mutex::new(Orders::default()));
    let fixture = Fixture { scenario: scenario.into(), orders: orders.clone() };
    let (upstream_url, upstream_server) =
        start(Router::new().route("/mcp", post(upstream)).with_state(fixture)).await?;
    let (model_url, model_server) = start(Router::new().route("/chat", post(|| async {
        Json(json!({"choices":[{"message":{"content":"get_order"}}]}))
    }))).await?;
    let mut gateway = Gateway::new(format!("{upstream_url}/mcp").parse()?, Duration::from_millis(300))?;
    if matches!(scenario, "retry" | "retry-limit") {
        gateway = gateway.with_retry_rule("pay_order".into(), Duration::from_secs(10));
    }
    if !matches!(scenario, "success" | "retry" | "unresolved") {
        let audit = serde_json::from_value(json!({
            "write_tool":"pay_order","lookup_tool":"get_order","original_reference":"order_id",
            "lookup_reference":"order_id","result_reference":"id","expected":{"status":"COMPLETED"},
            "llm_assisted": scenario == "llm"
        }))?;
        let llm = if scenario == "llm" {
            Some(Llm::new(format!("{model_url}/chat").parse()?, "fixture".into(), None))
        } else {
            None
        };
        gateway = gateway.with_audits(vec![audit], llm);
    }

    let routes = Routes::new(HashMap::from([("/paypal-mock/mcp".into(), gateway)]));
    let (base, atil_server) = start(routes.router()).await?;
    let client = reqwest::Client::builder().timeout(Duration::from_secs(8)).build()?;
    let arguments = json!({"order_id":"DEMOORDER1","idempotency_key":"demo-payment-key"});
    let payment = json!({"jsonrpc":"2.0","id":42,"method":"tools/call",
        "params":{"name":"pay_order","arguments":arguments,"_meta":{"progressToken":"demo-progress"}}});
    let send = |request: Value| {
        let http = client.post(format!("{base}/paypal-mock/mcp"))
            .header("Mcp-Session-Id", "cli-demo")
            .header("MCP-Protocol-Version", "2025-11-25")
            .json(&request);
        async move { http.send().await?.error_for_status()?.json::<Value>().await }
    };
    let hello = send(json!({"jsonrpc":"2.0","id":1,"method":"initialize",
        "params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"atil-cli","version":"1"}}})).await?;
    check(hello["result"]["protocolVersion"] == "2025-11-25", "MCP initialize failed")?;
    client.post(format!("{base}/paypal-mock/mcp"))
        .json(&json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
        .send().await?.error_for_status()?;

    let result = if scenario == "duplicate" {
        let duplicate = async {
            tokio::time::timeout(Duration::from_secs(2), async {
                while orders.lock().unwrap().writes.is_empty() {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }).await?;
            let reply = client.post(format!("{base}/paypal-mock/mcp"))
                .header("Mcp-Session-Id", "cli-demo")
                .header("MCP-Protocol-Version", "2025-11-25")
                .header("Accept", "application/json, text/event-stream")
                .json(&payment)
                .send().await?.error_for_status()?.text().await?;
            let messages = reply.lines().filter_map(|line| line.strip_prefix("data: "))
                .map(serde_json::from_str::<Value>).collect::<Result<Vec<_>, _>>()?;
            check(messages.first().is_some_and(|message| {
                message["method"] == "notifications/progress"
                    && message["params"]["progressToken"] == "demo-progress"
            }), "Concurrent duplicate did not receive MCP progress")?;
            messages.last().cloned().ok_or_else(|| Error::from(io::Error::other("Duplicate reply missing")))
        };
        let (first, duplicate) = tokio::join!(send(payment.clone()), duplicate);
        let first = first?;
        check(first == duplicate?, "Concurrent duplicate got a different reply")?;
        check(first == send(payment.clone()).await?, "Retained reply did not match")?;
        let mut conflict = payment.clone();
        conflict["params"]["arguments"]["order_id"] = json!("OTHERORDER");
        check(send(conflict).await?["error"]["code"] == -32600,
              "Different arguments with the same session and request ID were accepted")?;
        first
    } else {
        send(payment).await?
    };
    check(result["id"] == 42, "Downstream request ID changed")?;
    if matches!(scenario, "unresolved" | "audit-timeout") {
        check(result["result"]["_meta"]["atil/outcome"] == "unresolved", "Expected unresolved")?;
    } else {
        check(result["result"]["structuredContent"]["status"] == "COMPLETED", "Expected completed capture")?;
    }
    let events: Vec<Value> = client.get(format!("{base}/dashboard/events")).send().await?
        .error_for_status()?.json().await?;
    let phases: Vec<_> = events.iter().filter(|event| event["operation"] != "initialize"
        && event["operation"] != "notifications/initialized")
        .filter_map(|event| event["phase"].as_str()).collect();
    check(scenario != "retry-limit" || phases.contains(&"Audit confirmed outcome"),
          "Retry exhaustion skipped audit")?;
    check(scenario != "audit-timeout" || phases.contains(&"Audit reply timed out"),
          "Audit did not reach its own timeout")?;
    check(scenario != "llm" || phases.contains(&"LLM selected approved lookup"),
          "LLM proposal was not used")?;

    let orders = orders.lock().unwrap();
    let expected = match scenario { "retry" => 2, "retry-limit" => 3, _ => 1 };
    check(orders.writes.len() == expected, "Unexpected number of upstream writes")?;
    check(orders.captures == 1, "Expected one capture")?;
    check(orders.writes.iter().all(|call| call["params"]["arguments"] == arguments),
          "Replay modified the original arguments or key")?;
    println!("{scenario}: PASS · {expected} write attempt(s), one simulated capture");
    println!("  {}", phases.join(" → "));
    upstream_server.abort();
    model_server.abort();
    atil_server.abort();
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [] => {
            for scenario in SCENARIOS {
                run(scenario).await?;
            }
        }
        [choice] if choice == "all" => {
            for scenario in SCENARIOS {
                run(scenario).await?;
            }
        }
        [choice] if SCENARIOS.contains(&choice.as_str()) => run(choice).await?,
        [option] if option == "--help" || option == "-h" => {
            println!("Usage: atil-cli [all|{}]", SCENARIOS.join("|"));
        }
        _ => return Err(io::Error::other(format!("Use atil-cli [all|{}]", SCENARIOS.join("|"))).into()),
    }
    Ok(())
}
