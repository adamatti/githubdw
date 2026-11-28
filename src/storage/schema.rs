//! Schema management: connection setup and forward-only migrations.

use rusqlite::Connection;
use rusqlite_migration::{M, Migrations};

use crate::error::Result;

/// The full, ordered migration set. Forward-only; never edit an applied step.
pub fn migrations() -> Migrations<'static> {
    Migrations::new(vec![
        M::up(include_str!("migrations/001_initial.sql")),
        M::up(include_str!("migrations/002_groups.sql")),
        M::up(include_str!("migrations/003_pr_summaries.sql")),
        M::up(include_str!("migrations/004_entity_invariants.sql")),
        M::up(include_str!("migrations/005_read_indexes.sql")),
        M::up(include_str!("migrations/006_author_indexes.sql")),
        M::up(include_str!("migrations/007_listing_indexes.sql")),
        M::up(include_str!("migrations/008_fts_rowid_triggers.sql")),
    ])
}

/// Configure the connection (WAL, foreign keys) and apply pending migrations.
pub fn init(conn: &mut Connection) -> Result<()> {
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    // Adding a constraint to an existing table means rebuilding it, which
    // requires replacing a table other tables reference. SQLite only permits
    // that with foreign key enforcement off, and `PRAGMA foreign_keys` is a
    // no-op inside a transaction — where every migration necessarily runs. So
    // it is toggled around the migration run and the schema is re-checked
    // before the connection is handed out: a rebuild that lost a parent row
    // fails here rather than surfacing later as a query that silently omits it.
    let version_before = schema_version(conn)?;
    conn.pragma_update(None, "foreign_keys", "OFF")?;
    let outcome = migrations().to_latest(conn);
    conn.pragma_update(None, "foreign_keys", "ON")?;
    outcome?;
    // Only a table rebuild can orphan a row, and only a migration rebuilds a
    // table — so an unchanged schema version means there is nothing new to
    // check, and re-checking costs a FULL SCAN OF EVERY TABLE. That scan was
    // running on every open: 0.9s on a 2.3 GB warehouse, paid by every caller
    // including read-only ones, and paid four times over by a single page that
    // opens the warehouse from four concurrent request handlers. Gating it on a
    // version change keeps the guarantee exactly — the check still runs after
    // any migration that could have broken integrity — while taking the scan
    // off the hot path.
    if schema_version(conn)? != version_before {
        assert_referential_integrity(conn)?;
    }
    ensure_collection_tables(conn)?;
    ensure_collector_tables(conn)?;
    ensure_sort_indexes(conn)?;
    ensure_lock_holder_column(conn)?;
    ensure_change_notes_table(conn)?;
    ensure_review_thread_tables(conn)?;
    ensure_merge_queue_columns(conn)?;
    Ok(())
}

/// Create the `change_notes` table when missing. Not a numbered migration,
/// for the same reason as [`ensure_collection_tables`]: `user_version` stays
/// at 8, so older binaries keep opening the warehouse and ignore the table.
pub fn ensure_change_notes_table(conn: &Connection) -> Result<()> {
    conn.execute_batch(include_str!("change_notes.sql"))?;
    Ok(())
}

/// Create review-thread storage and comment links without a numbered migration.
pub fn ensure_review_thread_tables(conn: &Connection) -> Result<()> {
    conn.execute_batch(include_str!("review_thread_tables.sql"))?;
    let has_thread_key: bool = conn.query_row(
        "SELECT EXISTS (
            SELECT 1 FROM pragma_table_info(?1) WHERE name = ?2
         )",
        ["fact_review_comments", "thread_key"],
        |row| row.get(0),
    )?;
    if !has_thread_key {
        conn.execute_batch(
            "ALTER TABLE fact_review_comments
                 ADD COLUMN thread_key TEXT REFERENCES fact_review_threads(thread_key);
             CREATE INDEX IF NOT EXISTS idx_review_comments_thread
                 ON fact_review_comments(thread_key);",
        )?;
    } else {
        conn.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_review_comments_thread
                 ON fact_review_comments(thread_key);",
        )?;
    }
    Ok(())
}

/// Create the shared collector tables (`collect::tick`) when missing. Not a
/// numbered migration, for the same reason as [`ensure_collection_tables`]:
/// `user_version` stays at 8, so 0.5.x binaries keep opening the warehouse.
pub fn ensure_collector_tables(conn: &Connection) -> Result<()> {
    conn.execute_batch(include_str!("collector_tables.sql"))?;
    // The live-`updatedAt` sweep's rotation (`collect::sweep`), added to
    // warehouses whose `collector_state` predates it.
    add_column_if_missing(conn, "collector_state", "sweep_slice", "INTEGER")?;
    add_column_if_missing(conn, "collector_state", "last_sweep_at", "TEXT")
}

/// `ALTER TABLE <table> ADD COLUMN <column> <declaration>` unless the column
/// exists. For fixed names only: nothing here is user input.
fn add_column_if_missing(
    conn: &Connection,
    table: &str,
    column: &str,
    declaration: &str,
) -> Result<()> {
    let exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info(?1) WHERE name = ?2)",
        [table, column],
        |r| r.get(0),
    )?;
    if exists {
        return Ok(());
    }
    match conn.execute_batch(&format!(
        "ALTER TABLE {table} ADD COLUMN {column} {declaration}"
    )) {
        Ok(()) => Ok(()),
        // Another process added it between the check and the ALTER.
        Err(rusqlite::Error::SqliteFailure(_, Some(msg))) if msg.contains("duplicate column") => {
            Ok(())
        }
        Err(e) => Err(e.into()),
    }
}

/// Merge-queue and auto-merge state on `fact_pull_requests`. Additive and
/// outside the numbered migrations for the same reason as
/// [`ensure_lock_holder_column`].
pub fn ensure_merge_queue_columns(conn: &Connection) -> Result<()> {
    let exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('fact_pull_requests')
                       WHERE name = 'is_in_merge_queue')",
        [],
        |r| r.get(0),
    )?;
    if exists {
        return Ok(());
    }
    let transaction = conn.unchecked_transaction()?;
    match transaction.execute_batch(
        "ALTER TABLE fact_pull_requests ADD COLUMN is_in_merge_queue INTEGER NOT NULL DEFAULT 0;
         ALTER TABLE fact_pull_requests ADD COLUMN merge_queue_state TEXT;
         ALTER TABLE fact_pull_requests ADD COLUMN merge_queue_position INTEGER;
         ALTER TABLE fact_pull_requests ADD COLUMN merge_queue_enqueued_at TEXT;
         ALTER TABLE fact_pull_requests ADD COLUMN auto_merge_enabled_at TEXT;
         ALTER TABLE fact_pull_requests ADD COLUMN auto_merge_method TEXT;",
    ) {
        Ok(()) => Ok(transaction.commit()?),
        // Another process added them between the check and the ALTER.
        Err(rusqlite::Error::SqliteFailure(_, Some(msg))) if msg.contains("duplicate column") => {
            Ok(())
        }
        Err(e) => Err(e.into()),
    }
}

/// `sync_locks.holder_pid`: the process holding each lock, so a lock left by
/// a killed run is free at once. Additive and outside the numbered
/// migrations for the same reason as [`ensure_collection_tables`]: older
/// binaries never name the column and still open the warehouse.
pub fn ensure_lock_holder_column(conn: &Connection) -> Result<()> {
    let exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('sync_locks') WHERE name = 'holder_pid')",
        [],
        |r| r.get(0),
    )?;
    if exists {
        return Ok(());
    }
    match conn.execute_batch("ALTER TABLE sync_locks ADD COLUMN holder_pid INTEGER") {
        Ok(()) => Ok(()),
        // Another process added it between the check and the ALTER.
        Err(rusqlite::Error::SqliteFailure(_, Some(msg))) if msg.contains("duplicate column") => {
            Ok(())
        }
        Err(e) => Err(e.into()),
    }
}

/// Create the sort read indexes when missing. Not a numbered migration, for
/// the same reason as [`ensure_collection_tables`]: older binaries still open
/// the warehouse, and the statements only add indexes.
pub fn ensure_sort_indexes(conn: &Connection) -> Result<()> {
    conn.execute_batch(include_str!("sort_indexes.sql"))?;
    Ok(())
}

/// Create the counts-first collection tables when missing.
///
/// Deliberately NOT a numbered migration: `PRAGMA user_version` stays at 8, so
/// a githubdw 0.3.4 binary (for example a scheduled `githubdw sync` that has
/// not been upgraded yet, or a rollback) still opens the warehouse. Older
/// binaries ignore these tables. The statements only add tables; nothing
/// existing is altered.
pub fn ensure_collection_tables(conn: &Connection) -> Result<()> {
    conn.execute_batch(include_str!("collection_tables.sql"))?;
    Ok(())
}

/// The migration marker rusqlite_migration maintains (`PRAGMA user_version`).
///
/// Read directly rather than through `Migrations::current_version` so that the
/// before/after comparison cannot disagree with what the migration run wrote.
fn schema_version(conn: &Connection) -> Result<i64> {
    Ok(conn.query_row("PRAGMA user_version", [], |row| row.get(0))?)
}

/// Fail if any row references a parent that does not exist.
fn assert_referential_integrity(conn: &Connection) -> Result<()> {
    let mut statement = conn.prepare("PRAGMA foreign_key_check")?;
    let mut rows = statement.query([])?;
    if let Some(row) = rows.next()? {
        let child: String = row.get(0)?;
        let parent: String = row.get(2)?;
        return Err(crate::error::Error::SchemaIntegrity(format!(
            "{child} holds a row with no matching {parent}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn open_in_memory() -> Connection {
        let mut conn = Connection::open_in_memory().expect("open in-memory db");
        init(&mut conn).expect("init schema");
        conn
    }

    #[test]
    fn migrations_validate() {
        migrations().validate().expect("migrations are valid");
    }

    #[test]
    fn schema_initializes() {
        let conn = open_in_memory();
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name IN (
                    'dim_entities', 'dim_repositories', 'dim_date', 'dim_period', 'dim_time',
                    'fact_pull_requests', 'fact_reviews', 'fact_review_comments',
                    'fact_issue_comments', 'fact_check_runs', 'fact_file_diffs',
                    'issues', 'labels', 'issue_labels', 'milestones', 'issue_assignees',
                    'sync_metadata', 'sync_locks', 'sync_jobs', 'synced_ranges',
                    'monitored_users', 'monitored_repos', 'monitored_orgs', 'config'
                )",
                [],
                |row| row.get(0),
            )
            .expect("count tables");
        assert_eq!(count, 24, "all base tables should exist");
    }

    #[test]
    fn sort_index_is_additive_and_keeps_the_version() {
        let mut conn = Connection::open_in_memory().expect("open in-memory db");
        init(&mut conn).expect("first init");
        init(&mut conn).expect("second init");
        let n: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = 'idx_pr_state_draft_comments'",
                [],
                |row| row.get(0),
            )
            .expect("count index");
        assert_eq!(n, 1);
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .expect("user_version");
        assert_eq!(version, 8, "an older githubdw still opens the warehouse");
        let plan: String = conn
            .query_row(
                "EXPLAIN QUERY PLAN SELECT rowid, comment_count FROM fact_pull_requests ORDER BY comment_count DESC",
                [],
                |row| row.get(3),
            )
            .expect("plan");
        assert!(
            plan.contains("COVERING INDEX idx_pr_state_draft_comments"),
            "{plan}"
        );
    }

    #[test]
    fn change_notes_table_is_additive_and_keeps_the_version() {
        let mut conn = Connection::open_in_memory().expect("open in-memory db");
        init(&mut conn).expect("first init");
        init(&mut conn).expect("second init");
        let n: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'change_notes'",
                [],
                |row| row.get(0),
            )
            .expect("count table");
        assert_eq!(n, 1);
        assert_eq!(schema_version(&conn).expect("version"), 8);
    }

    #[test]
    fn schema_init_is_idempotent() {
        let mut conn = Connection::open_in_memory().expect("open in-memory db");
        init(&mut conn).expect("first init");
        init(&mut conn).expect("second init is a no-op");
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .expect("user_version");
        assert_eq!(version, 8);
    }

    /// Seed one well-formed entity, the shape every writer is expected to
    /// produce.
    fn insert_entity(
        conn: &Connection,
        key: &str,
        kind: &str,
        login: &str,
    ) -> rusqlite::Result<()> {
        conn.execute(
            "INSERT INTO dim_entities (entity_key, entity_type, login, is_human, is_bot, name)
             VALUES (?1, ?2, ?3, 1, 0, 'n')",
            rusqlite::params![key, kind, login],
        )
        .map(|_| ())
    }

    #[test]
    fn entity_invariants_admit_well_formed_rows() {
        let conn = open_in_memory();
        insert_entity(&conn, "user:octocat", "user", "octocat").expect("a user is accepted");
        insert_entity(&conn, "bot:dependabot", "bot", "dependabot").expect("a bot is accepted");
        insert_entity(&conn, "org:octo-org", "org", "octo-org").expect("an org is accepted");
    }

    /// A namespaced value stored in `login` is the defect the bare-login
    /// lookups cannot see: the row exists and never matches.
    #[test]
    fn entity_invariants_reject_a_namespaced_login() {
        let conn = open_in_memory();
        let error = insert_entity(&conn, "user:user:octocat", "user", "user:octocat")
            .expect_err("a colon in login is refused");
        assert!(
            error.to_string().contains("CHECK constraint failed"),
            "expected a CHECK failure, got: {error}"
        );
    }

    #[test]
    fn entity_invariants_reject_an_empty_login() {
        let conn = open_in_memory();
        let error =
            insert_entity(&conn, "user:", "user", "").expect_err("an empty login is refused");
        assert!(
            error.to_string().contains("CHECK constraint failed"),
            "expected a CHECK failure, got: {error}"
        );
    }

    /// The key is the join target of every fact table. One that disagrees with
    /// its own parts splits a single identity in two.
    #[test]
    fn entity_invariants_reject_a_key_that_disagrees_with_its_parts() {
        let conn = open_in_memory();
        let error = insert_entity(&conn, "user:octocat", "bot", "octocat")
            .expect_err("type/key mismatch is refused");
        assert!(
            error.to_string().contains("CHECK constraint failed"),
            "expected a CHECK failure, got: {error}"
        );

        let error = insert_entity(&conn, "octocat", "user", "octocat")
            .expect_err("an unnamespaced key is refused");
        assert!(
            error.to_string().contains("CHECK constraint failed"),
            "expected a CHECK failure, got: {error}"
        );
    }

    #[test]
    fn entity_invariants_reject_an_unknown_namespace() {
        let conn = open_in_memory();
        let error = insert_entity(&conn, "team:reviewers", "team", "reviewers")
            .expect_err("an unminted namespace is refused");
        assert!(
            error.to_string().contains("CHECK constraint failed"),
            "expected a CHECK failure, got: {error}"
        );
    }

    /// Upgrading a warehouse whose rows already satisfy the invariants must
    /// preserve every row, its indexes, and the child foreign keys.
    #[test]
    fn upgrade_to_entity_invariants_preserves_clean_rows() {
        let mut conn = Connection::open_in_memory().expect("open in-memory db");
        migrations()
            .to_version(&mut conn, 3)
            .expect("migrate to the pre-constraint schema");
        conn.execute_batch(
            "INSERT INTO dim_entities (entity_key, entity_type, login, is_human, is_bot, name)
             VALUES ('user:octocat', 'user', 'octocat', 1, 0, 'Octocat'),
                    ('bot:dependabot', 'bot', 'dependabot', 0, 1, 'dependabot');
             INSERT INTO dim_repositories (repo_key, owner, name)
             VALUES ('octocat/hello', 'octocat', 'hello');
             INSERT INTO dim_date (date_key, year, quarter, month, day_of_month, day_of_week,
                 is_weekend, week_of_year, week_key, month_key, quarter_key, year_key, half_key)
             VALUES ('2026-01-05', 2026, 1, 1, 5, 1, 0, 2, '2026-W02', '2026-01', '2026-Q1',
                 '2026', '2026-H1');
             INSERT INTO dim_time (time_key, hour, hour_12, am_pm, time_bucket, is_core_hours)
             VALUES ('10:00', 10, 10, 'AM', 'Morning', 1);
             INSERT INTO fact_pull_requests (pr_key, number, repo_key, author_key, state,
                 title, created_at, created_date_key, created_time_key)
             VALUES ('octocat/hello#1', 1, 'octocat/hello', 'user:octocat', 'OPEN',
                 'A change', '2026-01-05T18:00:00Z', '2026-01-05', '10:00');",
        )
        .expect("seed clean pre-upgrade data");

        init(&mut conn).expect("clean data upgrades as a no-op");
        let entities: i64 = conn
            .query_row("SELECT COUNT(*) FROM dim_entities", [], |row| row.get(0))
            .unwrap();
        assert_eq!(entities, 2, "every entity row survives the rebuild");

        // The child FK still resolves against the rebuilt parent, and the
        // login index the bare-login lookups depend on is back.
        let violations: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM fact_pull_requests p
                 LEFT JOIN dim_entities e ON e.entity_key = p.author_key
                 WHERE e.entity_key IS NULL",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(violations, 0, "no fact row is orphaned by the rebuild");
        let indexes: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index'
                 AND name IN ('idx_entities_type', 'idx_entities_login')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(indexes, 2, "both entity indexes are recreated");
        assert!(
            conn.execute_batch("PRAGMA foreign_key_check").is_ok(),
            "the rebuilt schema passes a foreign key check"
        );
    }

    const READ_INDEXES: [&str; 12] = [
        "idx_pr_created_at",
        "idx_pr_author_created_title",
        "idx_pr_author_created_cover",
        "idx_reviews_reviewer_cover",
        "idx_review_comments_author_cover",
        "idx_check_runs_pr_conclusion",
        "idx_issue_comments_author_cover",
        "idx_issue_comments_parent_cover",
        "idx_pr_author_state_merged",
        "idx_pr_repo_created_cover",
        "idx_review_comments_pr_cover",
        "idx_reviews_pr_cover",
    ];

    fn read_index_count(conn: &Connection) -> usize {
        READ_INDEXES
            .iter()
            .filter(|name| {
                conn.query_row(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = ?1",
                    [name],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap()
                    == 1
            })
            .count()
    }

    /// `ORDER BY created_at DESC` has no tie-break, so pull requests that share
    /// a created_at come out in plan order. Before migration 7 that was a
    /// table scan plus a stable sort (rowid ascending); the DESC index read
    /// forward must give the same order, so listings do not reshuffle.
    #[test]
    fn created_at_index_keeps_the_listing_tie_order() {
        let mut conn = Connection::open_in_memory().expect("open in-memory db");
        migrations()
            .to_version(&mut conn, 6)
            .expect("migrate to v6");
        conn.execute_batch(
            "INSERT INTO dim_entities (entity_key, entity_type, login, is_human, is_bot, name)
             VALUES ('user:octocat', 'user', 'octocat', 1, 0, 'Octocat');
             INSERT INTO dim_repositories (repo_key, owner, name)
             VALUES ('octocat/hello', 'octocat', 'hello');
             INSERT INTO dim_date (date_key, year, quarter, month, day_of_month, day_of_week,
                 is_weekend, week_of_year, week_key, month_key, quarter_key, year_key, half_key)
             VALUES ('2026-01-05', 2026, 1, 1, 5, 1, 0, 2, '2026-W02', '2026-01', '2026-Q1',
                 '2026', '2026-H1');
             INSERT INTO dim_time (time_key, hour, hour_12, am_pm, time_bucket, is_core_hours)
             VALUES ('10:00', 10, 10, 'AM', 'Morning', 1);",
        )
        .unwrap();
        // Keys inserted out of order, three sharing one instant.
        for (number, at) in [
            (7, "2026-01-05T18:00:00Z"),
            (3, "2026-01-05T19:00:00Z"),
            (9, "2026-01-05T18:00:00Z"),
            (1, "2026-01-05T17:00:00Z"),
            (5, "2026-01-05T18:00:00Z"),
        ] {
            conn.execute(
                "INSERT INTO fact_pull_requests (pr_key, number, repo_key, author_key, state,
                     title, created_at, created_date_key, created_time_key)
                 VALUES (?1, ?2, 'octocat/hello', 'user:octocat', 'OPEN', 't', ?3,
                     '2026-01-05', '10:00')",
                rusqlite::params![format!("octocat/hello#{number}"), number, at],
            )
            .unwrap();
        }
        let listing = |conn: &Connection, sql: &str| -> Vec<i64> {
            conn.prepare(sql)
                .unwrap()
                .query_map([], |row| row.get(0))
                .unwrap()
                .map(|r| r.unwrap())
                .collect()
        };
        let before = listing(
            &conn,
            "SELECT number FROM fact_pull_requests ORDER BY created_at DESC",
        );
        assert_eq!(before, [3, 7, 9, 5, 1]);
        init(&mut conn).expect("upgrade to v7");
        let through_index = listing(
            &conn,
            "SELECT number FROM fact_pull_requests INDEXED BY idx_pr_created_at
             ORDER BY created_at DESC",
        );
        assert_eq!(through_index, before);
        let plan: String = conn
            .query_row(
                "EXPLAIN QUERY PLAN SELECT number FROM fact_pull_requests
                 INDEXED BY idx_pr_created_at ORDER BY created_at DESC",
                [],
                |row| row.get(3),
            )
            .unwrap();
        assert!(
            !plan.contains("TEMP B-TREE"),
            "the index order is the listing order: {plan}"
        );
    }

    /// A warehouse already at v5 (0.3.1) takes migrations 6 through 8 only.
    #[test]
    fn upgrade_from_v5_adds_the_later_indexes() {
        let mut conn = Connection::open_in_memory().expect("open in-memory db");
        migrations()
            .to_version(&mut conn, 5)
            .expect("migrate to v5");
        assert_eq!(read_index_count(&conn), READ_INDEXES.len() - 5);
        init(&mut conn).expect("upgrade to the latest version");
        assert_eq!(schema_version(&conn).unwrap(), 8);
        assert_eq!(read_index_count(&conn), READ_INDEXES.len());
    }

    /// Migration 005 only adds indexes: a v4 warehouse with rows upgrades
    /// with every row intact, and running the step again changes nothing.
    #[test]
    fn upgrade_to_read_indexes_keeps_rows_and_is_repeatable() {
        let mut conn = Connection::open_in_memory().expect("open in-memory db");
        migrations()
            .to_version(&mut conn, 4)
            .expect("migrate to v4");
        conn.execute_batch(
            "INSERT INTO dim_entities (entity_key, entity_type, login, is_human, is_bot, name)
             VALUES ('user:octocat', 'user', 'octocat', 1, 0, 'Octocat');
             INSERT INTO dim_repositories (repo_key, owner, name)
             VALUES ('octocat/hello', 'octocat', 'hello');
             INSERT INTO dim_date (date_key, year, quarter, month, day_of_month, day_of_week,
                 is_weekend, week_of_year, week_key, month_key, quarter_key, year_key, half_key)
             VALUES ('2026-01-05', 2026, 1, 1, 5, 1, 0, 2, '2026-W02', '2026-01', '2026-Q1',
                 '2026', '2026-H1');
             INSERT INTO dim_time (time_key, hour, hour_12, am_pm, time_bucket, is_core_hours)
             VALUES ('10:00', 10, 10, 'AM', 'Morning', 1);
             INSERT INTO fact_pull_requests (pr_key, number, repo_key, author_key, state,
                 title, created_at, created_date_key, created_time_key)
             VALUES ('octocat/hello#1', 1, 'octocat/hello', 'user:octocat', 'OPEN',
                 'A change', '2026-01-05T18:00:00Z', '2026-01-05', '10:00');
             INSERT INTO fact_check_runs (check_run_key, pr_key, head_sha, name, status, conclusion)
             VALUES ('C1', 'octocat/hello#1', 'abc', 'ci', 'COMPLETED', 'FAILURE'),
                    ('C2', 'octocat/hello#1', 'abc', 'ci', 'COMPLETED', NULL);",
        )
        .expect("seed v4 data");
        assert_eq!(read_index_count(&conn), 0);

        init(&mut conn).expect("upgrade to the latest version");
        assert_eq!(schema_version(&conn).unwrap(), 8);
        assert_eq!(read_index_count(&conn), READ_INDEXES.len());
        let rows: (i64, i64) = conn
            .query_row(
                "SELECT (SELECT COUNT(*) FROM fact_pull_requests),
                        (SELECT COUNT(*) FROM fact_check_runs)",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(rows, (1, 2), "an index-only step keeps every row");

        init(&mut conn).expect("a second open is a no-op");
        conn.execute_batch(include_str!("migrations/005_read_indexes.sql"))
            .expect("the statements themselves are idempotent");
        conn.execute_batch(include_str!("migrations/006_author_indexes.sql"))
            .expect("the statements themselves are idempotent");
        conn.execute_batch(include_str!("migrations/007_listing_indexes.sql"))
            .expect("the statements themselves are idempotent");
        assert_eq!(read_index_count(&conn), READ_INDEXES.len());
        assert_eq!(schema_version(&conn).unwrap(), 8);

        // `IF NOT EXISTS` would keep a same-named index with other columns, so
        // check the definitions, not just the names.
        let columns = |name: &str| -> Vec<String> {
            conn.prepare("SELECT name FROM pragma_index_info(?1) ORDER BY seqno")
                .unwrap()
                .query_map([name], |row| row.get(0))
                .unwrap()
                .map(|r| r.unwrap())
                .collect()
        };
        assert_eq!(
            columns("idx_pr_repo_created_cover"),
            [
                "repo_key",
                "created_date_key",
                "state",
                "author_key",
                "pr_key"
            ]
        );
        assert_eq!(
            columns("idx_check_runs_pr_conclusion"),
            ["pr_key", "conclusion"]
        );
        assert_eq!(
            columns("idx_issue_comments_parent_cover"),
            [
                "parent_type",
                "parent_key",
                "created_date_key",
                "author_key"
            ]
        );
        assert_eq!(
            columns("idx_review_comments_pr_cover"),
            ["pr_key", "created_date_key", "author_key"]
        );
        assert_eq!(
            columns("idx_reviews_pr_cover"),
            ["pr_key", "submitted_date_key", "reviewer_key"]
        );
        assert_eq!(
            columns("idx_pr_author_state_merged"),
            ["author_key", "state", "merged_date_key"]
        );
        assert_eq!(
            columns("idx_issue_comments_author_cover"),
            ["author_key", "parent_type", "created_date_key"]
        );
        assert_eq!(
            columns("idx_pr_author_created_cover"),
            [
                "author_key",
                "created_date_key",
                "additions",
                "deletions",
                "changed_files",
                "pr_key"
            ]
        );
        assert_eq!(
            columns("idx_reviews_reviewer_cover"),
            ["reviewer_key", "submitted_date_key", "pr_key"]
        );
        assert_eq!(
            columns("idx_review_comments_author_cover"),
            ["author_key", "created_date_key", "pr_key"]
        );
        assert_eq!(columns("idx_pr_created_at"), ["created_at"]);
        assert_eq!(
            columns("idx_pr_author_created_title"),
            ["author_key", "created_date_key", "repo_key", "title"]
        );
        let descending: i64 = conn
            .query_row(
                "SELECT desc FROM pragma_index_xinfo('idx_pr_created_at') WHERE name = 'created_at'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(descending, 1, "created_at is indexed DESC");
    }

    /// Failing loudly is the migration's job: a warehouse carrying a row the
    /// invariant forbids must refuse to upgrade rather than carry it forward.
    #[test]
    fn upgrade_to_entity_invariants_refuses_violating_rows() {
        let mut conn = Connection::open_in_memory().expect("open in-memory db");
        migrations()
            .to_version(&mut conn, 3)
            .expect("migrate to the pre-constraint schema");
        conn.execute(
            "INSERT INTO dim_entities (entity_key, entity_type, login, is_human, is_bot, name)
             VALUES ('user:user:octocat', 'user', 'user:octocat', 1, 0, 'Octocat')",
            [],
        )
        .expect("the pre-constraint schema accepts it");

        let error = init(&mut conn).expect_err("the upgrade refuses a violating row");
        assert!(
            error.to_string().contains("CHECK constraint failed"),
            "expected a CHECK failure, got: {error}"
        );
    }

    /// A fresh database runs the integrity check (the schema version moves from
    /// 0 to the latest), and the check really does fail on an orphan.
    #[test]
    fn integrity_check_runs_when_migrations_apply() {
        let mut conn = Connection::open_in_memory().expect("open in-memory db");
        assert_eq!(schema_version(&conn).expect("version"), 0);
        init(&mut conn).expect("fresh init passes");
        assert!(schema_version(&conn).expect("version") > 0);

        // Prove the check itself still has teeth on a schema that just moved.
        conn.pragma_update(None, "foreign_keys", "OFF")
            .expect("relax fks");
        conn.execute(
            "INSERT INTO pr_labels (pr_key, label_id) VALUES ('no-such-pr', 'no-such-label')",
            [],
        )
        .expect("insert orphan");
        assert!(
            assert_referential_integrity(&conn).is_err(),
            "foreign_key_check must still catch an orphaned row"
        );
    }

    /// Re-opening an already-current schema SKIPS the check -- that is the whole
    /// point, because the check is a full scan of every table (0.9s on a 2.3 GB
    /// warehouse) and only a migration can rebuild a table and orphan a row.
    ///
    /// The tradeoff is deliberate and is what this test pins: an orphan created
    /// by something other than a migration is no longer surfaced at open time.
    /// If it were, this second `init` would fail.
    #[test]
    fn integrity_check_is_skipped_when_the_schema_is_current() {
        let mut conn = Connection::open_in_memory().expect("open in-memory db");
        init(&mut conn).expect("fresh init passes");
        let settled = schema_version(&conn).expect("version");

        conn.pragma_update(None, "foreign_keys", "OFF")
            .expect("relax fks");
        conn.execute(
            "INSERT INTO pr_labels (pr_key, label_id) VALUES ('no-such-pr', 'no-such-label')",
            [],
        )
        .expect("insert orphan");

        init(&mut conn).expect("re-init must not rescan, so the orphan is not seen");
        assert_eq!(
            schema_version(&conn).expect("version"),
            settled,
            "no migration should have applied on the second open"
        );
    }

    #[test]
    fn fts5_trigram_is_available() {
        let conn = open_in_memory();
        // The virtual tables were created by the migration; prove trigram
        // matching works end-to-end via the insert trigger.
        conn.execute_batch(
            "INSERT INTO dim_entities (entity_key, entity_type, login, is_human, is_bot, name)
             VALUES ('user:octocat', 'user', 'octocat', 1, 0, 'Octocat');
             INSERT INTO dim_repositories (repo_key, owner, name)
             VALUES ('octocat/hello', 'octocat', 'hello');
             INSERT INTO dim_date (date_key, year, quarter, month, day_of_month, day_of_week,
                 is_weekend, week_of_year, week_key, month_key, quarter_key, year_key, half_key)
             VALUES ('2026-01-05', 2026, 1, 1, 5, 1, 0, 2, '2026-W02', '2026-01', '2026-Q1',
                 '2026', '2026-H1');
             INSERT INTO dim_time (time_key, hour, hour_12, am_pm, time_bucket, is_core_hours)
             VALUES ('10:00', 10, 10, 'AM', 'Morning', 1);
             INSERT INTO fact_pull_requests (pr_key, number, repo_key, author_key, state,
                 title, created_at, created_date_key, created_time_key)
             VALUES ('octocat/hello#1', 1, 'octocat/hello', 'user:octocat', 'OPEN',
                 'Fix secondary rate limiting', '2026-01-05T18:00:00Z', '2026-01-05', '10:00');",
        )
        .expect("seed rows");

        // Substring (trigram) match on a partial word.
        let hit: String = conn
            .query_row(
                "SELECT pr_key FROM pull_requests_fts WHERE pull_requests_fts MATCH 'econdary'",
                [],
                |row| row.get(0),
            )
            .expect("trigram substring match");
        assert_eq!(hit, "octocat/hello#1");
    }

    /// Parent rows an issue comment references, valid at every schema version.
    const COMMENT_PARENTS: &str =
        "INSERT INTO dim_entities (entity_key, entity_type, login, is_human, is_bot, name)
         VALUES ('user:octocat', 'user', 'octocat', 1, 0, 'Octocat');
         INSERT INTO dim_date (date_key, year, quarter, month, day_of_month, day_of_week,
             is_weekend, week_of_year, week_key, month_key, quarter_key, year_key, half_key)
         VALUES ('2026-01-05', 2026, 1, 1, 5, 1, 0, 2, '2026-W02', '2026-01', '2026-Q1',
             '2026', '2026-H1');
         INSERT INTO dim_time (time_key, hour, hour_12, am_pm, time_bucket, is_core_hours)
         VALUES ('10:00', 10, 10, 'AM', 'Morning', 1);";

    /// The triggers address FTS rows by the source rowid. Prove the index
    /// follows inserts, upserts that change the body, upserts that do not,
    /// and deletes, one row at a time, without disturbing a neighbour.
    #[test]
    fn fts_triggers_track_upserts_and_deletes_by_rowid() {
        let conn = open_in_memory();
        conn.execute_batch(COMMENT_PARENTS).expect("seed parents");
        let upsert = |key: &str, body: &str| {
            conn.execute(
                "INSERT INTO fact_issue_comments (comment_key, parent_type, parent_key,
                     author_key, body, created_at, created_date_key, created_time_key)
                 VALUES (?1, 'issue', 'o/r#1', 'user:octocat', ?2,
                     '2026-01-05T18:00:00Z', '2026-01-05', '10:00')
                 ON CONFLICT (comment_key) DO UPDATE SET body = excluded.body",
                rusqlite::params![key, body],
            )
            .expect("upsert comment");
        };
        let hits = |term: &str| -> Vec<String> {
            let mut statement = conn
                .prepare(
                    "SELECT comment_key FROM issue_comments_fts
                     WHERE issue_comments_fts MATCH ?1 ORDER BY comment_key",
                )
                .expect("prepare");
            statement
                .query_map([term], |row| row.get(0))
                .expect("query")
                .collect::<rusqlite::Result<_>>()
                .expect("rows")
        };
        let fts_rows = || -> i64 {
            conn.query_row("SELECT COUNT(*) FROM issue_comments_fts", [], |row| {
                row.get(0)
            })
            .expect("count")
        };

        upsert("c1", "alpha flake");
        upsert("c2", "beta flake");
        assert_eq!(hits("flake"), vec!["c1", "c2"]);

        upsert("c1", "gamma rewrite");
        assert_eq!(hits("flake"), vec!["c2"]);
        assert_eq!(hits("rewrite"), vec!["c1"]);

        upsert("c2", "beta flake");
        assert_eq!(
            fts_rows(),
            2,
            "a no-op upsert neither adds nor drops an entry"
        );
        assert_eq!(hits("flake"), vec!["c2"]);

        conn.execute(
            "DELETE FROM fact_issue_comments WHERE comment_key = 'c1'",
            [],
        )
        .expect("delete");
        assert!(hits("rewrite").is_empty());
        assert_eq!(hits("flake"), vec!["c2"]);
        assert_eq!(fts_rows(), 1);
    }

    /// Upgrading a v7 (0.3.3) warehouse rebuilds every FTS table from its
    /// source rows, keyed by their rowids.
    #[test]
    fn upgrade_from_v7_rebuilds_fts_by_rowid() {
        let mut conn = Connection::open_in_memory().expect("open in-memory db");
        conn.pragma_update(None, "foreign_keys", "OFF")
            .expect("fk off");
        migrations()
            .to_version(&mut conn, 7)
            .expect("migrate to v7");
        conn.execute_batch(COMMENT_PARENTS).expect("seed parents");
        conn.execute_batch(
            "INSERT INTO fact_issue_comments (comment_key, parent_type, parent_key,
                 author_key, body, created_at, created_date_key, created_time_key)
             VALUES ('c0', 'issue', 'o/r#1', 'user:octocat', 'filler',
                 '2026-01-05T18:00:00Z', '2026-01-05', '10:00'),
                    ('c1', 'issue', 'o/r#1', 'user:octocat', 'legacy body',
                 '2026-01-05T18:00:00Z', '2026-01-05', '10:00');
             DELETE FROM fact_issue_comments WHERE comment_key = 'c0';",
        )
        .expect("seed v7 rows");
        init(&mut conn).expect("upgrade to latest");
        assert_eq!(schema_version(&conn).unwrap(), 8);

        let (fts_rowid, source_rowid): (i64, i64) = conn
            .query_row(
                "SELECT f.rowid, c.rowid FROM issue_comments_fts f
                 JOIN fact_issue_comments c ON c.comment_key = f.comment_key
                 WHERE issue_comments_fts MATCH 'legacy'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("rebuilt entry");
        assert_eq!(fts_rowid, source_rowid);
    }

    #[test]
    fn config_defaults_are_seeded() {
        let conn = open_in_memory();
        let tz: String = conn
            .query_row(
                "SELECT value FROM config WHERE key = 'timezone'",
                [],
                |row| row.get(0),
            )
            .expect("timezone config");
        assert_eq!(tz, "America/Los_Angeles");
    }
}
