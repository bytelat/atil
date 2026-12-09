use std::{
    collections::HashMap,
    env,
    future::pending,
    net::SocketAddr,
    sync::{Arc, Mutex},
};

use axum::{Json, Router, extract::State, http::StatusCode, response::{IntoResponse, Response}, routing::post};
use serde::Deserialize;
use serde_json::{Value, json};

const DEMO_ORDER: &str = "MOCKORDER0001";

#[derive(Clone, Copy, PartialEq, Eq)]
enum OrderStatus {
    Created,
    Approved,
    Completed,
}

struct Order {
    currency: String,
    cents: u64,
    status: OrderStatus,
}

struct Orders {
    entries: HashMap<String, Order>,
    next_id: u64,
    replies_to_drop: usize,
    pay_calls: usize,
}

#[derive(Deserialize)]
struct CreateOrder {
    currency: String,
    items: Vec<Item>,
}

#[derive(Deserialize)]
struct Item {
    name: String,
    quantity: u32,
    unit_price: f64,
}

impl Orders {
    fn new(replies_to_drop: usize) -> Self {
        Self {
            entries: HashMap::from([(DEMO_ORDER.into(), Order {
                currency: "USD".into(), cents: 100, status: OrderStatus::Approved,
            })]),
            next_id: 2,
            replies_to_drop,
            pay_calls: 0,
        }
    }

    fn create(&mut self, args: &Value) -> Result<Value, &'static str> {
        let order: CreateOrder = serde_json::from_value(args.clone())
            .map_err(|_| "INVALID_REQUEST")?;
        if !["USD", "EUR"].contains(&order.currency.as_str()) || order.items.is_empty() {
            return Err("INVALID_REQUEST");
        }
        let cents = order.items.iter().try_fold(0_u64, |total, item| {
            let cents = item.unit_price * 100.0;
            if item.name.trim().is_empty() || item.quantity == 0
                || !(1.0..=100_000_000.0).contains(&cents)
                || (cents.round() - cents).abs() > 0.000_01
            {
                return None;
            }
            total.checked_add((cents.round() as u64).checked_mul(u64::from(item.quantity))?)
        }).ok_or("INVALID_REQUEST")?;
        let id = format!("MOCKORDER{:04}", self.next_id);
        self.next_id += 1;
        let entry = Order { currency: order.currency, cents, status: OrderStatus::Created };
        let view = entry.view(&id);
        self.entries.insert(id, entry);
        Ok(view)
    }

    fn call(&mut self, name: &str, args: &Value) -> (Result<Value, &'static str>, bool) {
        if name == "create_order" {
            return (self.create(args), false);
        }
        let Some(id) = args["order_id"].as_str() else { return (Err("INVALID_REQUEST"), false) };
        let Some(order) = self.entries.get_mut(id) else { return (Err("RESOURCE_NOT_FOUND"), false) };
        match name {
            "get_order" => (Ok(order.view(id)), false),
            "mock_approve_order" if order.status == OrderStatus::Created => {
                order.status = OrderStatus::Approved;
                (Ok(order.view(id)), false)
            }
            "mock_approve_order" => (Err("ORDER_CANNOT_BE_APPROVED"), false),
            "pay_order" => {
                self.pay_calls += 1;
                match order.status {
                    OrderStatus::Created => (Err("ORDER_NOT_APPROVED"), false),
                    OrderStatus::Completed => (Err("ORDER_ALREADY_CAPTURED"), false),
                    OrderStatus::Approved => {
                        order.status = OrderStatus::Completed;
                        let drop_reply = self.replies_to_drop > 0;
                        self.replies_to_drop = self.replies_to_drop.saturating_sub(1);
                        (Ok(order.view(id)), drop_reply)
                    }
                }
            }
            _ => (Err("UNKNOWN_TOOL"), false),
        }
    }
}

impl Order {
    fn view(&self, id: &str) -> Value {
        let status = match self.status {
            OrderStatus::Created => "CREATED",
            OrderStatus::Approved => "APPROVED",
            OrderStatus::Completed => "COMPLETED",
        };
        let amount = json!({
            "currency_code": self.currency,
            "value": format!("{}.{:02}", self.cents / 100, self.cents % 100)
        });
        let mut unit = json!({"amount":amount});
        if self.status == OrderStatus::Completed {
            unit["payments"] = json!({"captures":[{
                "id":format!("CAPTURE{id}"),"status":"COMPLETED","amount":amount
            }]});
        }
        json!({"id":id,"status":status,"purchase_units":[unit]})
    }
}

fn tools() -> Value {
    let order_input = json!({"type":"object","properties":{"order_id":{"type":"string"}},"required":["order_id"]});
    json!([
        {"name":"create_order","description":"Create an in-memory test order.",
         "inputSchema":{"type":"object","properties":{
            "currency":{"type":"string","enum":["USD","EUR"]},
            "items":{"type":"array","items":{"type":"object","properties":{
                "name":{"type":"string"},"quantity":{"type":"integer","minimum":1},"unit_price":{"type":"number"}
            },"required":["name","quantity","unit_price"]}}
         },"required":["currency","items"]}},
        {"name":"get_order","description":"Read a test order and its captures.","inputSchema":order_input,
         "annotations":{"readOnlyHint":true},
         "outputSchema":{"type":"object","properties":{
            "id":{"type":"string","description":"The requested order ID."},
            "status":{"type":"string","enum":["CREATED","APPROVED","COMPLETED"],
                      "description":"COMPLETED means the test order's payment capture succeeded."}
         },"required":["id","status"]}},
        {"name":"pay_order","description":"Capture an approved test order once.","inputSchema":order_input},
        {"name":"mock_approve_order","description":"Simulate buyer approval locally.","inputSchema":order_input}
    ])
}

fn router(orders: Arc<Mutex<Orders>>) -> Router {
    Router::new().route("/mcp", post(handle)).with_state(orders)
}

async fn handle(State(orders): State<Arc<Mutex<Orders>>>, Json(message): Json<Value>) -> Response {
    let id = message["id"].clone();
    let outcome = match message["method"].as_str() {
        Some("initialize") => json!({
            "protocolVersion":"2025-11-25","capabilities":{"tools":{}},
            "serverInfo":{"name":"atil-paypal-mock","version":env!("CARGO_PKG_VERSION")}
        }),
        Some("notifications/initialized") => return StatusCode::ACCEPTED.into_response(),
        Some("tools/list") => json!({"tools":tools()}),
        Some("tools/call") => {
            let tool = message["params"]["name"].as_str().unwrap_or_default();
            if !matches!(tool, "create_order" | "get_order" | "pay_order" | "mock_approve_order") {
                return Json(json!({"jsonrpc":"2.0","id":id,
                    "error":{"code":-32602,"message":"Unknown mock tool"}})).into_response();
            }
            let (result, drop_reply) = orders.lock().expect("orders lock poisoned")
                .call(tool, &message["params"]["arguments"]);
            if drop_reply {
                // The capture is already committed and the state lock has been released.
                // Keep the socket silent until the gateway gives up on the response.
                eprintln!("Mock capture completed. Withholding the payment reply.");
                return pending::<Response>().await;
            }
            match result {
                Ok(data) => json!({"content":[{"type":"text","text":data.to_string()}],"structuredContent":data}),
                Err(code) => json!({"isError":true,"content":[{"type":"text","text":code}]}),
            }
        }
        _ => return Json(json!({"jsonrpc":"2.0","id":id,
            "error":{"code":-32601,"message":"Method not found"}})).into_response(),
    };
    Json(json!({"jsonrpc":"2.0","id":id,"result":outcome})).into_response()
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let bind: SocketAddr = env::var("ATIL_PAYPAL_MOCK_LISTEN")
        .unwrap_or_else(|_| "127.0.0.1:3001".into()).parse()?;
    if !bind.ip().is_loopback() {
        return Err("The local PayPal mock requires a loopback address".into());
    }
    let replies_to_drop = match env::var("ATIL_PAYPAL_MOCK_DROP_REPLIES") {
        Ok(count) => count.parse()?,
        Err(env::VarError::NotPresent) => usize::from(
            env::var("ATIL_PAYPAL_MOCK_DROP_FIRST_REPLY").is_ok_and(|value| value == "1")),
        Err(error) => return Err(error.into()),
    };
    let listener = tokio::net::TcpListener::bind(bind).await?;
    eprintln!("PayPal mock listening at http://{}/mcp", listener.local_addr()?);
    axum::serve(listener, router(Arc::new(Mutex::new(Orders::new(replies_to_drop))))).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn serve(router: Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn recovers_capture_through_atil_without_replay() {
        let orders = Arc::new(Mutex::new(Orders::new(2)));
        let upstream = serve(router(orders.clone())).await;
        let model = serve(Router::new().route("/chat/completions", post(|Json(request): Json<Value>| async move {
            let context: Value = serde_json::from_str(request["messages"][1]["content"].as_str().unwrap()).unwrap();
            assert_eq!(context["write_tool"], "pay_order");
            assert_eq!(context["original_argument_names"], json!(["order_id"]));
            assert!(context.get("approved_lookups").is_none());
            assert!(context["tool_catalog"].as_array().unwrap().iter().any(|tool| tool["name"] == "get_order"));
            assert!(!context.to_string().contains("MOCKORDER"));
            let proposal = json!({
                "lookup_tool":"get_order","original_reference":"order_id",
                "lookup_reference":"order_id","result_reference":"id",
                "status_field":"status","success_value":"COMPLETED"
            });
            Json(json!({"choices":[{"message":{"content":proposal.to_string()}}]}))
        }))).await;
        let llm = atil::Llm::new(format!("{model}/chat/completions").parse().unwrap(), "test-model".into(), None);
        let gateway = atil::Gateway::new(format!("{upstream}/mcp").parse().unwrap(),
            std::time::Duration::from_millis(300)).unwrap().with_audits(Vec::new(), Some(llm))
            .with_audit_discovery(true);
        let routes = atil::Routes::new(HashMap::from([("/paypal-mock/mcp".into(), gateway)]));
        let atil_url = serve(routes.with_dashboard_params(true).router()).await;
        let client = reqwest::Client::new();
        let endpoint = format!("{atil_url}/paypal-mock/mcp");
        let call = |id, name, arguments: Value| client.post(&endpoint)
            .header("Mcp-Session-Id", "two-lost-replies")
            .json(&json!({"jsonrpc":"2.0","id":id,"method":"tools/call",
                "params":{"name":name,"arguments":arguments}}))
            .send();
        for id in [40, 50] {
            let created: Value = call(id, "create_order", json!({
                "currency":"USD", "items":[{"name":"Demo item","quantity":2,"unit_price":12.50}]
            })).await.unwrap().json().await.unwrap();
            let order = &created["result"]["structuredContent"];
            let order_id = order["id"].as_str().unwrap();
            let amount = json!({"currency_code":"USD","value":"25.00"});
            assert_eq!(order["purchase_units"][0]["amount"], amount);
            let approved: Value = call(id + 1, "mock_approve_order", json!({"order_id":order_id}))
                .await.unwrap().json().await.unwrap();
            assert_eq!(approved["result"]["structuredContent"]["status"], "APPROVED");
            let response: Value = call(id + 2, "pay_order", json!({"order_id":order_id}))
                .await.unwrap().json().await.unwrap();
            assert_eq!(response["id"], id + 2);
            assert_eq!(response["result"]["_meta"]["atil/outcome"], "confirmed");
            let recovered = &response["result"]["structuredContent"];
            assert_eq!(recovered["id"], order_id);
            let captures = recovered["purchase_units"][0]["payments"]["captures"].as_array().unwrap();
            assert_eq!(captures.len(), 1);
            assert_eq!(captures[0]["amount"], amount);
        }
        assert_eq!(orders.lock().unwrap().pay_calls, 2);
        let events: Vec<Value> = client.get(format!("{atil_url}/dashboard/events"))
            .send().await.unwrap().json().await.unwrap();
        let sent = events.iter().find(|event| event["phase"] == "LLM audit discovery started").unwrap();
        let preview = &sent["message"];
        assert_eq!(preview["provider"], "127.0.0.1");
        assert_eq!(preview["request"]["model"], "test-model");
        assert!(preview["request"]["messages"][0]["content"].as_str().unwrap().contains("timed-out write"));
        let context: Value = serde_json::from_str(preview["request"]["messages"][1]["content"].as_str().unwrap()).unwrap();
        assert_eq!(context["tool_catalog"], tools());
        assert_eq!(context["original_argument_names"], json!(["order_id"]));
        assert!(events.iter().any(|event| event["state"] == "LLMReply"
            && event["phase"] == "LLM audit proposal validated"));
        let phases: Vec<_> = events.iter().filter(|event| event["operation"] == "pay_order")
            .map(|event| event["phase"].as_str().unwrap()).collect();
        assert_eq!(phases.iter().filter(|phase| **phase == "Upstream reply timed out").count(), 2);
        assert_eq!(phases.iter().filter(|phase| **phase == "Recovery catalog requested").count(), 1);
        assert_eq!(phases.iter().filter(|phase| **phase == "LLM audit discovery started").count(), 1);
        assert_eq!(phases.iter().filter(|phase| **phase == "Read-only audit sent").count(), 2);
        assert!(phases.iter().position(|phase| *phase == "Learned audit rule saved").unwrap()
            < phases.iter().position(|phase| *phase == "Using learned audit rule").unwrap());
    }
}
