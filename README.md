# RustQL

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

RustQL is a SQL database engine written in Rust, with an interactive REPL. It supports a subset of SQL that includes DDL, DML, joins, subqueries, aggregates, transactions, indexes, and a cost-based query planner. It stores data in memory, in a JSON file, or in a B-tree file.

## Features

**DDL**
- `CREATE TABLE` / `DROP TABLE`
- `ALTER TABLE` with `ADD COLUMN`, `DROP COLUMN`, or `RENAME COLUMN`
- `CREATE INDEX` / `DROP INDEX`

**DML**
- `SELECT`, `INSERT`, `UPDATE`, `DELETE`

**Queries**
- `INNER` / `LEFT` / `RIGHT` / `FULL` JOIN
- Scalar subqueries, `IN` subqueries, `EXISTS` / `NOT EXISTS`
- Aggregates: `COUNT`, `SUM`, `AVG`, `MIN`, `MAX` (with `DISTINCT`)
- `GROUP BY` / `HAVING`
- `ORDER BY` (ASC / DESC)
- `LIMIT` / `OFFSET`
- `UNION` / `UNION ALL`
- `DISTINCT`

**WHERE operators**
- Comparison: `=`, `<>`, `<`, `>`, `<=`, `>=`
- Logical: `AND`, `OR`, `NOT`
- `IN`, `LIKE`, `BETWEEN`, `IS NULL` / `IS NOT NULL`

**Arithmetic**
- `+`, `-`, `*`, `/`

**Constraints**
- `PRIMARY KEY`, `UNIQUE`, `NOT NULL`, `DEFAULT`
- `FOREIGN KEY` with `ON DELETE` actions (`RESTRICT`, `CASCADE`, `SET NULL`, `NO ACTION`)

**Transactions**
- `BEGIN` / `COMMIT` / `ROLLBACK`; B-tree storage adds durable commit recovery

**Other**
- `EXPLAIN` shows the query execution plan
- `EXPLAIN ANALYZE` shows the plan with planning time, execution time, and actual row count
- `DESCRIBE` *table* shows the table schema
- `SHOW TABLES`
- Backtick-quoted identifiers
- Cost-based query planner with index scans and predicate pushdown

## Quick start

```sh
cargo build --release
cargo run --release
```

An interactive REPL session:

```
rustql> CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, email TEXT UNIQUE);
CREATE TABLE

rustql> INSERT INTO users VALUES (1, 'Alice', 'alice@example.com'), (2, 'Bob', 'bob@example.com');
INSERT 2

rustql> SELECT * FROM users WHERE name LIKE 'A%';
id	name	email
----------------------------------------
1	Alice	alice@example.com

rustql> exit
```

You can also pipe queries through stdin:

```sh
echo "SHOW TABLES" | cargo run --release
```

For embedding, open an engine and execute SQL through a session:

```rust
use rustql::Engine;

let engine = Engine::in_memory().unwrap();
let mut session = engine.session();

session.execute_one("CREATE TABLE users (id INTEGER)").unwrap();
let results = session.execute("SELECT * FROM users").unwrap();
```

An `Engine` is one connection. A `Session` borrows an engine, so all sessions
created from the same engine share its transactions and savepoints. Open a
separate `Engine` when you need an independent transaction.

## Storage modes

| Mode | Description | Default | Storage guarantee |
|------|-------------|---------|-------------------|
| `StorageMode::Memory` | In-memory engine state | no | No persistence. |
| `StorageMode::Json { path }` | Human-readable snapshot storage for debugging, tests, and demos | `rustql_data.json` | Raw JSON database snapshot with atomic whole-file replacement. It has no format version, no durable transaction journal, and no recovery path for interrupted transactions. |
| `StorageMode::BTree { path }` | Page-formatted B-tree snapshot storage | no | Versioned file format with atomic whole-file snapshot replacement. The versioned `.wal` journal records redo frames for prepared snapshots so that committed transactions can be recovered. It does not replay individual mutations. |
| `StorageMode::Disk { path }` | Deprecated alias for B-tree storage | no | Same guarantee as `StorageMode::BTree`. |

`EngineOptions::default()` opens a JSON-backed engine at `rustql_data.json`. JSON stays the default for compatibility.
For durable storage, use `StorageMode::BTree`, or set `RUSTQL_STORAGE=btree` to make the CLI store data in `rustql_btree.dat`.
Set `RUSTQL_STORAGE_PATH=/path/to/file` to override the selected storage file.

`StorageMode::BTree` has a page-based file layout for compatibility and
recovery, but every save is a snapshot write. RustQL serializes the current
in-memory database into a new B-tree page image, syncs it, and atomically
replaces the storage file. Each save rewrites the whole file, so save cost
grows with database size. Don't use it as an incremental storage engine for
large write-heavy datasets yet.

## Property tests and fuzzing

`cargo test` includes `proptest` coverage for lexer spans, generated parser
scripts, B-tree snapshot round trips, and commit-journal recovery round trips.

To test the parser and B-tree recovery with arbitrary and corrupt inputs,
install [`cargo-fuzz`](https://github.com/rust-fuzz/cargo-fuzz) and run the
targets in `fuzz/`:

```sh
cargo fuzz run parse_sql
cargo fuzz run parse_spanned_sql
cargo fuzz run btree_load_recovery
```

## Project structure

| File | Purpose |
|------|---------|
| `main.rs` | Interactive REPL and result renderer |
| `lib.rs` | Library entry point exporting the typed engine/session API |
| `engine.rs` | `Engine`, `Session`, and typed result types |
| `lexer.rs` | Tokenizer |
| `parser.rs` | Recursive-descent SQL parser |
| `ast.rs` | Abstract syntax tree types |
| `database.rs` | Core `Database`, `Table`, and `Index` structures |
| `executor/` | Statement executor (DDL, DML, constraints, foreign keys) |
| `planner.rs` | Cost-based query planner |
| `plan_executor.rs` | Executes optimized query plans |
| `storage.rs` | JSON and B-tree storage engines, file format, and recovery journal |
| `tests/common/` | Shared test helpers and a text renderer for string-based result assertions |
| `wal.rs` | Write-ahead log for transaction rollback |
| `error.rs` | Error types |

## Roadmap

- [v1 status matrix](docs/v1-breaking-roadmap.md)

## Testing

Run the full test suite:

```sh
cargo test
```

Run the SQL logic regression corpus:

```sh
cargo test sql_logic_corpus
```

Run the microbenchmarks:

```sh
cargo bench --bench engine
```

## Commit checks

Point git at the hooks in `.githooks/` so every commit runs the formatter and
linter checks:

```sh
git config core.hooksPath .githooks
```

The pre-commit hook runs:
- `cargo fmt --all -- --check`
- `cargo clippy --workspace --all-targets --all-features -- -D warnings`

## License

MIT. See [LICENSE](LICENSE).
