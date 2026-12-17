//! `pk-server`: run the engine as an HTTP service.
//!
//! Settings come from the environment:
//! - `PK_ADDR` (default `127.0.0.1:3000`)
//! - `PK_API_TOKEN` (default unset: no authentication)
//! - `PK_MAX_PROMISES` (default 10000)

use std::process::ExitCode;

use promisekeeper_server::{app, new_state, Config};

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("pk-server: {message}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), String> {
    let addr = std::env::var("PK_ADDR").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    let defaults = Config::default();
    let max_promises = match std::env::var("PK_MAX_PROMISES") {
        Ok(text) => text
            .parse()
            .map_err(|_| format!("PK_MAX_PROMISES must be a number, got '{text}'"))?,
        Err(_) => defaults.max_promises,
    };
    let config = Config {
        api_token: std::env::var("PK_API_TOKEN").ok().filter(|t| !t.is_empty()),
        max_promises,
    };
    if config.api_token.is_none() {
        eprintln!("pk-server: PK_API_TOKEN is not set, so the API has no authentication");
    }

    let state = new_state(config);
    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .map_err(|e| format!("cannot bind {addr}: {e}"))?;
    eprintln!("pk-server: listening on http://{addr}");

    axum::serve(listener, app(state.clone()))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
        .map_err(|e| format!("server error: {e}"))?;

    // Promises live in memory. Whatever has not finished is gone when this
    // process exits; Part 13 adds storage.
    let abandoned = state.in_flight().await;
    eprintln!("pk-server: stopped; {abandoned} in-flight promise(s) abandoned");
    Ok(())
}
