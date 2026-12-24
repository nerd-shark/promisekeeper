//! Store tests against a real Postgres. Each `#[sqlx::test]` gets its own
//! freshly created database with the migrations applied, and drops it after.
//! Set `DATABASE_URL` to a server where the user may create databases.

use promisekeeper::{AgentId, Promise, StoredState};
use promisekeeper_store::{Store, StoreError, INTERRUPTED};
use sqlx::PgPool;
use std::time::Duration;
use uuid::Uuid;

fn promise(task: &str) -> Promise {
    Promise::submit(AgentId::new("researcher"), task).expect("valid task")
}

fn id_of(p: &Promise) -> Uuid {
    Uuid::parse_str(&p.id().to_string()).expect("promise ids are uuids")
}

#[sqlx::test(migrations = "./migrations")]
async fn insert_then_load_round_trips(pool: PgPool) {
    let store = Store::new(pool);
    let p = promise("summarize the filings").with_deadline(Duration::from_millis(2_500));
    let id = store.insert(&p).await.unwrap();
    assert_eq!(id, id_of(&p));

    let record = store.load(id).await.unwrap().expect("row exists");
    assert_eq!(record.agent, "researcher");
    assert_eq!(record.task, "summarize the filings");
    assert_eq!(record.deadline_ms, Some(2_500));
    assert_eq!(record.state, StoredState::Pending);
}

#[sqlx::test(migrations = "./migrations")]
async fn unknown_id_loads_as_none(pool: PgPool) {
    let store = Store::new(pool);
    assert!(store.load(Uuid::new_v4()).await.unwrap().is_none());
}

#[sqlx::test(migrations = "./migrations")]
async fn every_state_survives_a_round_trip(pool: PgPool) {
    let store = Store::new(pool);
    let states = [
        StoredState::Running { started_at: 1_000 },
        StoredState::Resolved {
            result: "ok".into(),
            finished_at: 2_000,
        },
        StoredState::Failed {
            error: "tool 'search' failed: 500".into(),
            finished_at: 3_000,
        },
        StoredState::TimedOut { deadline_ms: 4_000 },
        StoredState::Cancelled { finished_at: 5_000 },
    ];
    for state in states {
        let id = store.insert(&promise("task")).await.unwrap();
        store.save_state(id, &state).await.unwrap();
        let record = store.load(id).await.unwrap().unwrap();
        assert_eq!(record.state, state);
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn a_final_state_cannot_be_overwritten(pool: PgPool) {
    let store = Store::new(pool);
    let id = store.insert(&promise("task")).await.unwrap();
    let resolved = StoredState::Resolved {
        result: "done".into(),
        finished_at: 10,
    };
    store.save_state(id, &resolved).await.unwrap();

    let err = store
        .save_state(id, &StoredState::Cancelled { finished_at: 11 })
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::NotOpen(got) if got == id));
    assert_eq!(store.load(id).await.unwrap().unwrap().state, resolved);
}

#[sqlx::test(migrations = "./migrations")]
async fn saving_an_unknown_id_is_not_open(pool: PgPool) {
    let store = Store::new(pool);
    let err = store
        .save_state(Uuid::new_v4(), &StoredState::Running { started_at: 1 })
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::NotOpen(_)));
}

#[sqlx::test(migrations = "./migrations")]
async fn the_database_rejects_a_resolved_row_with_no_result(pool: PgPool) {
    // Bypass the Rust API on purpose: another client, or a bad hand edit.
    let err = sqlx::query(
        "INSERT INTO promises (id, agent, task, submitted_at, state, finished_at)
         VALUES ($1, 'a', 't', 1, 'resolved', 2)",
    )
    .bind(Uuid::new_v4())
    .execute(&pool)
    .await
    .unwrap_err();
    let message = err.to_string();
    assert!(message.contains("resolved_has_result"), "got: {message}");
}

#[sqlx::test(migrations = "./migrations")]
async fn list_keeps_submission_order(pool: PgPool) {
    let store = Store::new(pool);
    let mut ids = Vec::new();
    for n in 0..5 {
        ids.push(store.insert(&promise(&format!("task {n}"))).await.unwrap());
    }
    let listed: Vec<Uuid> = store.list().await.unwrap().iter().map(|r| r.id).collect();
    assert_eq!(listed, ids);
}

#[sqlx::test(migrations = "./migrations")]
async fn recover_fails_running_rows_and_returns_pending_ones(pool: PgPool) {
    let store = Store::new(pool);
    let running = store.insert(&promise("was running")).await.unwrap();
    store
        .save_state(running, &StoredState::Running { started_at: 100 })
        .await
        .unwrap();
    let queued = store.insert(&promise("never started")).await.unwrap();
    let finished = store.insert(&promise("already done")).await.unwrap();
    let resolved = StoredState::Resolved {
        result: "fine".into(),
        finished_at: 200,
    };
    store.save_state(finished, &resolved).await.unwrap();

    let report = store.recover().await.unwrap();

    assert_eq!(report.interrupted, vec![running]);
    assert_eq!(report.pending.len(), 1);
    assert_eq!(report.pending[0].id, queued);
    match store.load(running).await.unwrap().unwrap().state {
        StoredState::Failed { error, .. } => assert_eq!(error, INTERRUPTED),
        other => panic!("expected failed, got {other:?}"),
    }
    assert_eq!(
        store.load(queued).await.unwrap().unwrap().state,
        StoredState::Pending
    );
    assert_eq!(store.load(finished).await.unwrap().unwrap().state, resolved);
}

#[sqlx::test(migrations = "./migrations")]
async fn recover_twice_changes_nothing_the_second_time(pool: PgPool) {
    let store = Store::new(pool);
    let id = store.insert(&promise("was running")).await.unwrap();
    store
        .save_state(id, &StoredState::Running { started_at: 1 })
        .await
        .unwrap();
    let first = store.recover().await.unwrap();
    let second = store.recover().await.unwrap();
    assert_eq!(first.interrupted, vec![id]);
    assert!(second.interrupted.is_empty());
}

#[sqlx::test(migrations = "./migrations")]
async fn a_second_store_on_the_same_database_sees_the_first_ones_rows(pool: PgPool) {
    // Two `Store` values over one pool stand in for "before" and "after" a
    // restart; the demo binary does the same thing with real processes.
    let before = Store::new(pool.clone());
    let id = before
        .insert(&promise("outlives the writer"))
        .await
        .unwrap();
    drop(before);
    let after = Store::new(pool);
    assert!(after.load(id).await.unwrap().is_some());
}
