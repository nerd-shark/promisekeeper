//! Part 12: the PromiseKeeper engine behind an HTTP API.
//!
//! The engine is the one from Parts 7 and 8, untouched. This crate owns three
//! things: the routes, the wire types (`dto`), and the mapping from
//! `PromiseError` to an HTTP status (`error`).

pub mod dto;
pub mod error;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use axum::extract::rejection::JsonRejection;
use axum::extract::{DefaultBodyLimit, Path, Request, State};
use axum::http::{header, StatusCode};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::get;
use axum::{Json, Router};
use promisekeeper::{Engine, PromiseError, PromiseId, PromiseState, SharedStore};

use dto::{CancelRequested, PromiseView, SubmitRequest, Submitted};
use error::ApiError;

/// Largest request body accepted. A task is at most 8,192 characters, so
/// 16 KiB leaves room for the JSON around it.
pub const MAX_BODY_BYTES: usize = 16 * 1024;

/// Settings the binary reads from the environment.
#[derive(Debug, Clone)]
pub struct Config {
    /// When set, every `/promises` route requires `Authorization: Bearer <token>`.
    pub api_token: Option<String>,
    /// Most promises the service will hold. Past this, `POST` returns 503.
    pub max_promises: usize,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            api_token: None,
            max_promises: 10_000,
        }
    }
}

/// Promise ids in submission order, plus a lookup by the id's text form.
/// `PromiseId` cannot be built from a string, so the server remembers the ones
/// it created.
#[derive(Default)]
struct Index {
    order: Vec<PromiseId>,
    by_text: HashMap<String, PromiseId>,
}

/// What every handler shares. One `Arc<AppState>` is cloned per request.
pub struct AppState {
    /// `submit` takes `&mut self`, so the engine sits behind an async mutex.
    /// The lock is held only for the call, never across a request.
    engine: tokio::sync::Mutex<Engine>,
    /// The engine's own store handle, for read-only status calls.
    store: SharedStore,
    /// Only ever locked for a lookup or push, never across an `.await`.
    index: Mutex<Index>,
    config: Config,
}

impl AppState {
    /// Promises that have not reached a final state.
    pub async fn in_flight(&self) -> usize {
        let ids: Vec<PromiseId> = self.index.lock().expect("index lock").order.clone();
        let store = self.store.read().await;
        ids.iter()
            .filter_map(|id| store.get(id))
            .filter(|p| {
                matches!(
                    p.state(),
                    PromiseState::Pending | PromiseState::Running { .. }
                )
            })
            .count()
    }

    fn lookup(&self, text: &str) -> Result<PromiseId, ApiError> {
        let index = self.index.lock().expect("index lock");
        // Ids are printed in lowercase hex; accept any case.
        index
            .by_text
            .get(&text.to_ascii_lowercase())
            .copied()
            .ok_or(ApiError::UnknownId)
    }
}

/// Build the engine, start the task that drains its status channel, and
/// return the shared state.
pub fn new_state(config: Config) -> Arc<AppState> {
    let (engine, mut updates) = Engine::new(1024);
    let store = engine.store();
    // The engine sends one message per state change. Nothing reads them in
    // this part (clients poll), but a full channel would stall the tasks.
    tokio::spawn(async move { while updates.recv().await.is_some() {} });
    Arc::new(AppState {
        engine: tokio::sync::Mutex::new(engine),
        store,
        index: Mutex::new(Index::default()),
        config,
    })
}

/// The whole service as one `Router`.
pub fn app(state: Arc<AppState>) -> Router {
    let promises = Router::new()
        .route("/promises", get(list).post(submit))
        .route("/promises/{id}", get(status).delete(cancel))
        .route_layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            require_token,
        ));
    Router::new()
        .route("/health", get(|| async { "ok" }))
        .merge(promises)
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .with_state(state)
}

// ---------------------------------------------------------------------------
// Middleware
// ---------------------------------------------------------------------------

/// Light authentication: one shared bearer token, off when none is configured.
/// This is a gate for a teaching service, not an identity system.
async fn require_token(
    State(state): State<Arc<AppState>>,
    request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    if let Some(expected) = &state.config.api_token {
        let given = request
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "));
        match given {
            Some(token) if same_bytes(token.as_bytes(), expected.as_bytes()) => {}
            _ => return Err(ApiError::Unauthorized),
        }
    }
    Ok(next.run(request).await)
}

/// Compare without stopping at the first differing byte.
fn same_bytes(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

async fn submit(
    State(state): State<Arc<AppState>>,
    body: Result<Json<SubmitRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<Submitted>), ApiError> {
    let Json(request) = body.map_err(|rejection| ApiError::Malformed(rejection.status()))?;
    let (promise, task, deadline) = request.into_domain()?;

    let capacity = state.config.max_promises;
    if state.index.lock().expect("index lock").order.len() >= capacity {
        return Err(PromiseError::QueueFull { capacity }.into());
    }

    let id = {
        let mut engine = state.engine.lock().await;
        match deadline {
            Some(d) => engine.submit_with_deadline(promise, task, d).await,
            None => engine.submit(promise, task).await,
        }
    };
    {
        let mut index = state.index.lock().expect("index lock");
        index.order.push(id);
        index.by_text.insert(id.to_string(), id);
    }
    Ok((StatusCode::ACCEPTED, Json(Submitted { id: id.to_string() })))
}

async fn status(
    State(state): State<Arc<AppState>>,
    Path(text): Path<String>,
) -> Result<Json<PromiseView>, ApiError> {
    let id = state.lookup(&text)?;
    let store = state.store.read().await;
    let promise = store.get(&id).ok_or(ApiError::UnknownId)?;
    Ok(Json(PromiseView::of(promise)))
}

async fn list(State(state): State<Arc<AppState>>) -> Json<Vec<PromiseView>> {
    let ids: Vec<PromiseId> = state.index.lock().expect("index lock").order.clone();
    let store = state.store.read().await;
    Json(
        ids.iter()
            .filter_map(|id| store.get(id))
            .map(PromiseView::of)
            .collect(),
    )
}

async fn cancel(
    State(state): State<Arc<AppState>>,
    Path(text): Path<String>,
) -> Result<(StatusCode, Json<CancelRequested>), ApiError> {
    let id = state.lookup(&text)?;
    let sent = state.engine.lock().await.cancel(id).await;
    if sent {
        return Ok((
            StatusCode::ACCEPTED,
            Json(CancelRequested {
                id: id.to_string(),
                cancel: "requested",
            }),
        ));
    }
    // No signal was sent: the promise already reached a final state.
    let from = state
        .store
        .read()
        .await
        .get(&id)
        .map(|p| p.state().name())
        .unwrap_or("unknown");
    Err(PromiseError::IllegalTransition {
        from,
        event: "cancel",
    }
    .into())
}
