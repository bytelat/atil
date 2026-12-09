use std::{collections::HashMap, env, path::PathBuf, time::Duration};

use atil::{Gateway, Llm, Routes};

mod config;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let listen = env::var("ATIL_LISTEN").unwrap_or_else(|_| "127.0.0.1:8080".into());
    let timeout_ms = env::var("ATIL_TIMEOUT_MS")
        .unwrap_or_else(|_| "3000".into())
        .parse()?;
    let timeout = Duration::from_millis(timeout_ms);

    let config_path = env::var_os("ATIL_CONFIG").map(PathBuf::from);
    let routes = if config_path.is_some() || env::var_os("ATIL_UPSTREAM").is_none() {
        let path = config_path.unwrap_or_else(|| PathBuf::from("servers.json"));
        let llm = match env::var("ATIL_LLM_URL") {
            Ok(url) => {
                let mut llm = Llm::new(url.parse()?, env::var("ATIL_LLM_MODEL")?, env::var("ATIL_LLM_API_KEY").ok());
                match env::var("ATIL_LLM_TIMEOUT_MS") {
                    Ok(value) => llm = llm.with_timeout(Duration::from_millis(value.parse()?)),
                    Err(env::VarError::NotPresent) => {}
                    Err(error) => return Err(error.into()),
                }
                Some(llm)
            }
            Err(env::VarError::NotPresent) => None,
            Err(error) => return Err(error.into()),
        };
        config::load_and_watch(&path, timeout, llm).await?
    } else {
        let upstream = env::var("ATIL_UPSTREAM")?.parse()?;
        let mut gateway = Gateway::new(upstream, timeout)?;
        if let Ok(tool) = env::var("ATIL_RETRY_TOOL") {
            let retention_secs = env::var("ATIL_RETRY_RETENTION_SECS")?.parse()?;
            gateway = gateway.with_retry_rule(tool, Duration::from_secs(retention_secs));
        }
        Routes::new(HashMap::from([("/hotel/mcp".into(), gateway)]))
    };
    let show_params = env::var("ATIL_DASHBOARD_PARAMS").is_ok_and(|value| value == "1");
    let long_timeout = Duration::from_millis(env::var("ATIL_LONG_TIMEOUT_MS")
        .unwrap_or_else(|_| "30000".into()).parse()?);
    let app = routes.with_session_retention(long_timeout).with_dashboard_params(show_params).router();
    let listener = tokio::net::TcpListener::bind(&listen).await?;
    eprintln!("ATIL listening on {}", listener.local_addr()?);
    axum::serve(listener, app).await?;
    Ok(())
}
