use std::{
    collections::HashMap,
    io,
    path::{Path, PathBuf},
    time::Duration,
};

use atil::{AuditRule, Gateway, Llm, Routes};
use notify::{Event, EventKind, RecursiveMode, Watcher};
use reqwest::Url;
use serde::Deserialize;
use tokio::sync::mpsc;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    servers: Vec<Server>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Server {
    path: String,
    upstream: String,
    retry: Option<Retry>,
    #[serde(default)]
    audits: Vec<AuditRule>,
    #[serde(default)]
    discover_audits: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Retry {
    tool: String,
    retention_secs: u64,
}

type Error = Box<dyn std::error::Error + Send + Sync>;

fn parse(contents: &[u8], timeout: Duration, llm: Option<Llm>) -> Result<HashMap<String, Gateway>, Error> {
    let config: Config = serde_json::from_slice(contents)?;
    let mut entries = HashMap::new();

    for server in config.servers {
        let path = &server.path;
        if !path.starts_with('/') || path.starts_with("//") || path.contains(['?', '#'])
            || matches!(path.as_str(), "/dashboard" | "/dashboard/events" | "/dashboard/app.js" | "/dashboard/style.css" | "/dashboard/tree")
            || path.chars().any(char::is_whitespace)
        {
            return Err(invalid(format!("invalid route path {path:?}")).into());
        }
        let upstream = Url::parse(&server.upstream)?;
        if !matches!(upstream.scheme(), "http" | "https")
            || upstream.host_str().is_none()
            || !upstream.username().is_empty()
            || upstream.password().is_some()
            || upstream.fragment().is_some()
        {
            return Err(invalid(format!("invalid HTTP upstream for {path}")).into());
        }
        if entries.contains_key(path) {
            return Err(invalid(format!("duplicate route {path}")).into());
        }

        let mut gateway = Gateway::new(upstream, timeout)?;
        if let Some(retry) = server.retry {
            if retry.tool.trim().is_empty() || retry.retention_secs == 0 {
                return Err(invalid(format!("invalid retry rule for {path}")).into());
            }
            gateway = gateway.with_retry_rule(retry.tool, Duration::from_secs(retry.retention_secs));
        }
        let mut lookups = std::collections::HashSet::new();
        let mut direct_rules = std::collections::HashSet::new();
        for audit in &server.audits {
            if [
                &audit.write_tool, &audit.lookup_tool, &audit.original_reference,
                &audit.lookup_reference, &audit.result_reference,
            ].iter().any(|field| field.trim().is_empty())
                || audit.write_tool == audit.lookup_tool
                || audit.expected.is_empty()
                || !lookups.insert((&audit.write_tool, &audit.lookup_tool))
                || (!audit.llm_assisted && !direct_rules.insert(&audit.write_tool))
            {
                return Err(invalid(format!("invalid or duplicate audit rule for {path}")).into());
            }
        }
        entries.insert(server.path, gateway.with_audits(server.audits, llm.clone())
            .with_audit_discovery(server.discover_audits));
    }
    Ok(entries)
}

fn invalid(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

pub async fn load_and_watch(path: &Path, timeout: Duration, llm: Option<Llm>) -> Result<Routes, Error> {
    let name = path.file_name().ok_or_else(|| invalid("missing config filename".into()))?;
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let directory = tokio::fs::canonicalize(parent).await?;
    let path = directory.join(name);

    // Watch the directory so an atomic rename over the file keeps the watch alive.
    let (changes, receiver) = mpsc::channel(1);
    let watched_path = path.clone();
    let mut watcher = notify::recommended_watcher(move |result: notify::Result<Event>| {
        match result {
            Ok(event) if event.need_rescan()
                || (!matches!(event.kind, EventKind::Access(_))
                    && event.paths.iter().any(|path| path == &watched_path)) =>
            {
                // A pending signal already covers any changes before the next read.
                let _ = changes.try_send(());
            }
            Ok(_) => {}
            Err(error) => eprintln!("Config watcher error: {error}"),
        }
    })?;
    watcher.watch(&directory, RecursiveMode::NonRecursive)?;

    // Register before reading so a save during startup is picked up as well.
    let contents = tokio::fs::read(&path).await?;
    let routes = Routes::new(parse(&contents, timeout, llm.clone())?);
    let reload_routes = routes.clone();
    tokio::spawn(async move {
        let _watcher = watcher;
        reload_on_change(path, reload_routes, contents, timeout, llm, receiver).await;
    });
    Ok(routes)
}

async fn reload_on_change(
    path: PathBuf,
    routes: Routes,
    mut last_seen: Vec<u8>,
    timeout: Duration,
    llm: Option<Llm>,
    mut changes: mpsc::Receiver<()>,
) {
    while changes.recv().await.is_some() {
        // A save can produce several filesystem events.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let _ = changes.try_recv();

        let contents = match tokio::fs::read(&path).await {
            Ok(contents) => contents,
            Err(error) => {
                eprintln!("Keeping current routes: {}: {error}", path.display());
                continue;
            }
        };
        if contents == last_seen {
            continue;
        }
        match parse(&contents, timeout, llm.clone()) {
            Ok(entries) => {
                routes.replace(entries);
                eprintln!("Reloaded routes from {}", path.display());
            }
            Err(error) => eprintln!("Keeping current routes: {}: {error}", path.display()),
        }
        last_seen = contents;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_multiple_upstreams_and_rejects_duplicate_paths() {
        let timeout = Duration::from_secs(3);
        let contents = br#"{"servers":[
            {"path":"/hotel/mcp","upstream":"http://127.0.0.1:3000/mcp"},
            {"path":"/docs/mcp","upstream":"https://learn.microsoft.com/api/mcp"}
        ]}"#;
        let routes = parse(contents, timeout, None).unwrap();
        assert_eq!(routes.len(), 2);
        assert!(routes.contains_key("/docs/mcp"));

        let duplicate = br#"{"servers":[
            {"path":"/hotel/mcp","upstream":"http://127.0.0.1:3000/mcp"},
            {"path":"/hotel/mcp","upstream":"https://learn.microsoft.com/api/mcp"}
        ]}"#;
        assert!(parse(duplicate, timeout, None).is_err());
    }
}
