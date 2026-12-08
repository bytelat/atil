const activity = document.getElementById("activity");
const connection = document.getElementById("connection");
let previous;

function render(html) {
  const expanded = new Map(
    [...activity.querySelectorAll("details[data-request]")]
      .map((item) => [item.dataset.request, item.open])
  );
  const snapshot = new DOMParser().parseFromString(html, "text/html");
  for (const item of snapshot.querySelectorAll("details[data-request]")) {
    item.open = expanded.get(item.dataset.request) ?? item.open;
  }
  activity.replaceChildren(...snapshot.body.childNodes);
}

async function refresh() {
  try {
    const response = await fetch("/dashboard/tree?v=3", {
      cache: "no-store",
      signal: AbortSignal.timeout(5000)
    });
    if (!response.ok || response.redirected) throw new Error("Event feed unavailable");
    const html = await response.text();
    if (!html.startsWith('<ul class="request-tree">') && html !== "<p>Waiting for MCP traffic.</p>") {
      throw new Error("Unexpected event feed response");
    }
    if (html !== previous) {
      render(html);
      previous = html;
    }
    connection.textContent = "Live";
  } catch {
    connection.textContent = "Snapshot · Live updates unavailable";
  } finally {
    setTimeout(refresh, 1000);
  }
}
refresh();
