use rustql::ast::Value;
use rustql::{Engine, EngineOptions, QueryResult, StorageMode};

#[test]
fn engine_instances_are_isolated() {
    let engine_a = open_memory_engine();
    let engine_b = open_memory_engine();
    let mut session_a = engine_a.session();
    let mut session_b = engine_b.session();

    session_a
        .execute_one("CREATE TABLE isolated (id INTEGER)")
        .unwrap();
    session_a
        .execute_one("INSERT INTO isolated VALUES (1)")
        .unwrap();

    let result = session_b.execute_one("SELECT * FROM isolated");
    assert!(result.is_err(), "{result:?}");
    assert!(
        result.unwrap_err().to_string().contains("does not exist"),
        "expected missing-table error"
    );
}

#[test]
fn transaction_state_is_per_engine() {
    let engine_a = open_memory_engine();
    let engine_b = open_memory_engine();
    let mut session_a = engine_a.session();
    let mut session_b = engine_b.session();

    session_a.execute_one("BEGIN TRANSACTION").unwrap();
    session_b.execute_one("BEGIN TRANSACTION").unwrap();

    session_a.execute_one("ROLLBACK").unwrap();
    session_b.execute_one("ROLLBACK").unwrap();
}

#[test]
fn transaction_state_is_shared_by_sessions_from_one_engine() {
    let engine = open_memory_engine();
    let mut session_a = engine.session();
    let mut session_b = engine.session();

    session_a
        .execute_one("CREATE TABLE shared_tx (id INTEGER)")
        .unwrap();
    session_a.execute_one("BEGIN TRANSACTION").unwrap();
    session_a
        .execute_one("INSERT INTO shared_tx VALUES (1)")
        .unwrap();

    let begin_result = session_b.execute_one("BEGIN TRANSACTION");
    assert!(begin_result.is_err(), "{begin_result:?}");
    assert!(
        begin_result
            .unwrap_err()
            .to_string()
            .contains("Transaction already in progress"),
        "expected shared transaction error"
    );

    session_b.execute_one("ROLLBACK").unwrap();

    let result = session_a.execute_one("SELECT * FROM shared_tx").unwrap();
    match result {
        QueryResult::Rows(rows) => assert!(rows.rows.is_empty(), "got: {rows:?}"),
        other => panic!("expected row result, got: {other:?}"),
    }
}

#[test]
fn scalar_subqueries_use_current_engine_context() {
    let engine = open_memory_engine();
    let mut session = engine.session();

    session
        .execute_one("CREATE TABLE sub_ctx (id INTEGER, value INTEGER)")
        .unwrap();
    session
        .execute_one("INSERT INTO sub_ctx VALUES (1, 10), (2, 20)")
        .unwrap();

    let result = session
        .execute_one(
            "SELECT CASE WHEN id = 1 THEN (SELECT MAX(value) FROM sub_ctx) ELSE 0 END AS max_value FROM sub_ctx WHERE id = 1",
        )
        .unwrap();

    match result {
        QueryResult::Rows(rows) => {
            assert_eq!(rows.rows, vec![vec![Value::Integer(20)]]);
        }
        other => panic!("expected row result, got: {other:?}"),
    }
}

fn open_memory_engine() -> Engine {
    Engine::open(EngineOptions {
        storage: StorageMode::Memory,
    })
    .unwrap()
}
