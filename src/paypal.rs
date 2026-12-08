use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use serde_json::{Value, json};

use crate::{Gateway, flow::Trace};

pub(crate) const MCP_ENDPOINT: &str = "https://mcp.sandbox.paypal.com/mcp";
const API_ENDPOINT: &str = "https://api-m.sandbox.paypal.com";

#[derive(Clone, Default)]
pub(crate) struct Sandbox {
    pub(crate) drop_reply: Arc<AtomicBool>,
}

impl Sandbox {
    pub(crate) fn take_drop(&self, call: &Value) -> bool {
        call["params"]["name"] == "pay_order"
            && order_id(call).is_some()
            && self.drop_reply.swap(false, Ordering::AcqRel)
    }
}

fn order_id(call: &Value) -> Option<&str> {
    let arguments = &call["params"]["arguments"];
    let id = arguments["order_id"].as_str().or_else(|| arguments["id"].as_str())?;
    (!id.is_empty() && id.len() <= 64 && id.bytes().all(|byte| byte.is_ascii_alphanumeric()))
        .then_some(id)
}

fn confirmed(order: &Value, id: &str) -> bool {
    order["id"] == id && order["status"] == "COMPLETED"
        && order["purchase_units"].as_array().is_some_and(|units| {
            !units.is_empty() && units.iter().all(|unit| {
                unit["payments"]["captures"].as_array().is_some_and(|captures| {
                    !captures.is_empty() && captures.iter().all(|capture| capture["status"] == "COMPLETED")
                })
            })
        })
}

impl Gateway {
    pub(crate) async fn paypal_audit(&self, call: &Value, trace: &Trace) -> Option<Value> {
        self.paypal.as_ref()?;
        if call["params"]["name"] != "pay_order" {
            return None;
        }
        let id = order_id(call)?;
        let client_id = std::env::var("ATIL_PAYPAL_SANDBOX_CLIENT_ID").ok()?;
        let secret = std::env::var("ATIL_PAYPAL_SANDBOX_CLIENT_SECRET").ok()?;

        let token = self.client.post(format!("{API_ENDPOINT}/v1/oauth2/token"))
            .basic_auth(client_id, Some(secret))
            .form(&[("grant_type", "client_credentials")])
            .send().await.ok()?.error_for_status().ok()?.json::<Value>().await.ok()?;
        trace.record_preview("PayPal order audit requested", Some(json!({
            "method":"GET", "path":"/v2/checkout/orders/{order_id}", "order_id":id
        })));
        let order = self.client.get(format!("{API_ENDPOINT}/v2/checkout/orders/{id}"))
            .bearer_auth(token["access_token"].as_str()?)
            .send().await.ok()?.error_for_status().ok()?.json::<Value>().await.ok()?;
        trace.record_preview("PayPal order audit received", Some(json!({
            "order_id":order["id"], "status":order["status"]
        })));
        if !confirmed(&order, id) {
            return None;
        }

        let captures: Vec<_> = order["purchase_units"].as_array()?.iter()
            .flat_map(|unit| unit["payments"]["captures"].as_array().into_iter().flatten())
            .map(|capture| json!({"id":capture["id"],"status":capture["status"],"amount":capture["amount"]}))
            .collect();
        Some(json!({
            "jsonrpc":"2.0", "id":call["id"], "result":{
                "content":[{"type":"text","text":"PayPal Sandbox confirmed the original order capture."}],
                "structuredContent":{"id":id,"status":"COMPLETED","captures":captures},
                "_meta":{"atil/outcome":"confirmed"}
            }
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sandbox_fault_is_one_shot_and_requires_a_payment() {
        let sandbox = Sandbox::default();
        sandbox.drop_reply.store(true, Ordering::Release);
        assert!(!sandbox.take_drop(&json!({"params":{"name":"create_order"}})));
        let call = json!({"params":{"name":"pay_order","arguments":{"order_id":"ORDER1"}}});
        assert!(sandbox.take_drop(&call));
        assert!(!sandbox.take_drop(&call));
    }

    #[test]
    fn requires_completed_capture_on_the_original_order() {
        let order = json!({"id":"ORDER1","status":"COMPLETED","purchase_units":[
            {"payments":{"captures":[{"status":"COMPLETED"}]}}]});
        assert!(confirmed(&order, "ORDER1"));
        assert!(!confirmed(&order, "ORDER2"));
        assert!(!confirmed(&json!({"id":"ORDER1","status":"COMPLETED"}), "ORDER1"));
    }
}
