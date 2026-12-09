# ATIL

ATIL (Agent Transaction Integrity Layer) is a Rust MCP gateway for recovering ambiguous tool outcomes. When a write succeeds but its reply is lost, an automatic retry can create a duplicate. ATIL uses provider guarantees to decide whether replay is safe.

## Run and reload upstream routes

```sh
cargo run
```

ATIL reads `servers.json` by default. Set `ATIL_CONFIG` to use another file. Each entry maps a local MCP endpoint path to an upstream URL. The example routes are `/hotel/mcp` and `/docs/mcp`. Set `ATIL_LISTEN` to change the default `127.0.0.1:8080` listener or `ATIL_TIMEOUT_MS` to change the 3000 ms reply deadline.

Save changes to the file to add, replace, or remove routes. ATIL watches the file’s parent directory for changes, including atomic replacements, and swaps in the complete table after validation. Invalid edits leave the last valid routes active. Requests already in progress finish against their selected upstream. If you replace an upstream, reconnect any client with an existing MCP session on that route.

For a verified retry rule, add a `retry` object to the relevant server entry, for example `"retry": {"tool": "create_booking", "retention_secs": 86400}`. Enable it only when the provider guarantees deduplication for the original and replayed calls with identical arguments and a fresh `idempotency_key`.

The original single-upstream mode is still available by setting `ATIL_UPSTREAM` without `ATIL_CONFIG`. It serves `/hotel/mcp` and uses the optional `ATIL_RETRY_TOOL` and `ATIL_RETRY_RETENTION_SECS` variables.

## Audit a lost reply

The hotel entry in `servers.json` maps `create_booking` to a read-only `find_booking`. The upstream must accept the configured lookup argument, echo the same reference in `structuredContent`, and return the configured confirmation fields. Enable a contract only when the provider guarantees that a matching reference identifies the original write and the lookup data is suitable for the original tool result.

During timeout recovery, ATIL attempts verified idempotent replay first. If replay is unavailable or inconclusive, ATIL checks a fresh cached catalog or sends `tools/list` (following cursors), then checks that an approved audit tool is exposed and can accept the configured reference. Discovery and audit use the original upstream MCP session and protocol version. A fresh tool catalog is retained for five minutes and refreshed on the next recovery that needs it. The original request stays open during these checks. If verified evidence is still unavailable when recovery finishes or reaches its deadline, ATIL returns `unresolved`.

A direct audit runs without a model. To enable LLM selection for an unfamiliar write, add approved audit candidates for that write with `"llm_assisted": true` and no direct rule. Configure `ATIL_LLM_URL` with a Chat Completions-compatible endpoint, `ATIL_LLM_MODEL` with its model name, and `ATIL_LLM_API_KEY` if it requires bearer authentication. ATIL sends tool and field names to the model. It keeps values and credentials from the original request local, and runs only an approved MCP lookup on the same upstream. If the model fails, selects an unknown tool, or the lookup cannot confirm the write, the outcome is unresolved.

```sh
cargo test
```

The integration test uses a provider that creates the booking, withholds the reply, and deduplicates the replay. A second test exercises the same failure without a retry rule.

This initial slice assumes a trusted local client and an upstream that returns JSON tool results for recovery. SSE is relayed, but timeouts inside an established SSE stream are outside the current recovery path. Background catalog refresh, discovering lookup contracts from provider docs, REST audits, and grouped compensation are subsequent milestones.

## Live activity dashboard

With `ATIL_DASHBOARD_PARAMS=1`, hover or focus the ATIL → LLM arrow to inspect the Chat Completions request body and provider hostname. The preview uses the same credential redaction and 8 KiB context limit as other message previews. HTTP authorization headers stay out of the activity feed.

Open `http://127.0.0.1:8080/dashboard` while ATIL runs. It refreshes once a second and shows a collapsible message sequence chart for recent forwarding, timeout, retry, LLM selection, and audit events. ATIL keeps up to 500 events in memory with tool names, route paths, upstream URLs without query strings or credentials, and the peer IP observed on upstream replies. Hover or focus an arrow to inspect a redacted message preview. By default, ATIL leaves argument values, provider payloads, full prompts, and credentials out of the activity log. Start with `ATIL_DASHBOARD_PARAMS=1` to show tool argument values, MCP content blocks, and structured results on request and reply arrows for new calls. Named credential fields are still redacted, and each value preview is capped at 8 KiB. Plain text is displayed as sent and can contain sensitive information. Use this setting with test data and private dashboard access. The dashboard shares the gateway listener and its trusted-local deployment assumptions.

## PayPal Sandbox reply-loss demo

`/paypal-sandbox/mcp` connects directly to the official PayPal sandbox MCP endpoint. Provide an authorized sandbox MCP bearer token in `ATIL_PAYPAL_SANDBOX_MCP_TOKEN`. Set `ATIL_PAYPAL_SANDBOX_CLIENT_ID` and `ATIL_PAYPAL_SANDBOX_CLIENT_SECRET` for the same sandbox merchant so ATIL can use the sandbox Orders API to verify payment. Keep these values in the process environment.

Start with `ATIL_PAYPAL_DROP_NEXT_REPLY=1` to discard the reply to the next `pay_order` call on the sandbox route. Use an approved sandbox order and save its order ID before capture. After reply loss, ATIL uses that original ID to retrieve the order. It returns a recovered result only when PayPal shows completed captures on the matching order. The internal audit uses a read-only GET and never replays the payment.

## Local PayPal MCP demo

Run the mock and ATIL from the repo in separate terminals:

```sh
ATIL_PAYPAL_MOCK_DROP_REPLIES=2 cargo run --bin paypal-mock
cargo run --bin atil
```

The mock listens at `http://127.0.0.1:3001/mcp`. Point a Streamable HTTP MCP client at ATIL's `http://127.0.0.1:8080/paypal-mock/mcp`. Set `ATIL_LLM_URL` to your provider's Chat Completions endpoint, `ATIL_LLM_MODEL` to its model name, and `ATIL_LLM_API_KEY` if required before starting ATIL. Set `ATIL_LLM_TIMEOUT_MS` to give the model its own deadline. If omitted, it uses `ATIL_TIMEOUT_MS`.

1. Call `create_order` with `{"currency":"USD","items":[{"name":"Demo item","quantity":2,"unit_price":12.50}]}`. The order reply shows a total of USD 25.00 in `structuredContent.purchase_units[0].amount`.
2. Pass the returned `structuredContent.id` as `order_id` to `mock_approve_order` to simulate buyer approval.
3. Call `pay_order` with the same `order_id`. The mock commits the capture in memory and withholds its reply. ATIL times out and sends the MCP catalog, write tool name, and available reference field names to the LLM. ATIL validates the proposed read-only lookup against the catalog and uses the original order ID locally to audit the capture. Expand the `pay_order` trace at `/dashboard` to see `LLMReply` and the audit. If no model is configured or its proposal is unusable, ATIL returns an unresolved outcome.
4. Repeat with a new order and new JSON-RPC request IDs in the same MCP session. The mock withholds this reply too. After the first audit confirms the write, ATIL stores the learned audit rule with the upstream catalog. The second request reuses that rule and goes directly to the audit. Look for **Learned audit rule saved** in the first trace and **Using learned audit rule** in the second.

The mock route enables `discover_audits` in `servers.json`. Enable this option only for trusted upstreams whose tool descriptions, read-only annotations, and output schemas you rely on. A learned rule stores the lookup and field mapping in memory for the same upstream route, MCP session, protocol version, and authorization scope. The catalog TTL limits reuse to five minutes, and replacing the catalog, reloading the routes, or restarting ATIL clears the rule.

The mock implements a small PayPal-style subset for test orders. It includes `create_order`, `get_order`, and `pay_order` with documented order fields. The preapproved order `MOCKORDER0001` represents $1 USD in test data. Use the mock-only `mock_approve_order` tool to approve a newly created order. Restart the mock to reset its in-memory orders and rearm the reply drop. It requires no credentials and makes no calls to PayPal.

## Run the FSM scenarios

```sh
cargo run --bin atil-cli -- all
cargo run --bin atil-cli -- retry-limit
cargo run --bin atil-cli -- --help
```

The CLI starts an isolated ATIL gateway and payment fixture on ephemeral loopback ports. It prints the observed flow, checks the client result and upstream write count, and exits with an error if a check fails. No provider or model credentials are needed. Scenarios cover success, idempotent replay, read-only audit, audit after the third write attempt, unresolved recovery, audit timeout, duplicate requests, and lookup selection using a mock model.

ATIL counts the original write as attempt one and allows up to two replays when a verified rule applies. Catalog discovery, LLM selection, and audit each get a separate reply deadline. The catalog deadline covers all pages. When a write attempt expires its HTTP wait is dropped, so a reply to that attempt cannot complete a later wait.

Requests carrying an MCP session ID share in-flight state and a retained JSON reply by route, session ID, and JSON-RPC request ID. An identical duplicate waits for or receives that reply. An in-flight duplicate with an MCP progress token and SSE support also receives a progress notification. Different arguments under the same key are rejected. `ATIL_LONG_TIMEOUT_MS` sets reply retention (30 seconds by default). A streamed response is passed through and can't be replayed to duplicates. Calls without a session ID are handled independently.
