# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

Sqlg is a TinkerPop 3 (Gremlin) `Graph` implementation on top of relational databases. It compiles Gremlin
traversals into SQL, so a single logical graph query typically becomes one or a handful of (sometimes deeply
nested) SQL statements instead of many small lookups. Dialects supported: PostgreSQL (the primary/most complete
one — partitioning, sharding, pgRouting, pgvector, PostGIS, inet/cidr, ltree, JSON, arrays, foreign data
wrappers), H2, HSQLDB, MariaDB, MySQL.

Java 17+, Maven multi-module reactor build, TinkerPop `${tinkerpop.version}` (root `pom.xml`). The user guide is
`sqlg-doc/docs/<version>/sqlg.adoc` (rendered by `sqlg-doc/.../AsciiDoctor.java`); it is the best reference for
how a feature is meant to behave from the user's side.

## Module layout

- `sqlg-core` — the engine: Gremlin traversal strategies, SQL generation, the topology model, `SqlgGraph`/
  `SqlgVertex`/`SqlgEdge`/`SqlgTransaction`. Depends only on the `SqlDialect`/`SqlgPlugin` SPI, never on a concrete
  dialect.
- `sqlg-<db>-parent/sqlg-<db>-dialect` (postgres, h2, hsqldb, mariadb, mysql) — implements the dialect SPI for that
  database and registers it in `META-INF/services/org.umlg.sqlg.SqlgPlugin`. At runtime `SqlgPlugin.load(...)`
  picks the plugin whose `getDriverFor(jdbcUrl)` is non-null (or `canWorkWith(DatabaseMetaData)` for JNDI/custom
  data sources) — there is no dialect config key.
  - `sqlg-postgres-dialect` is the only dialect module with its own tests (`src/test`: pgvector, pgRouting,
    PostGIS, inet/cidr), with its own `BaseTest` and `sqlg.properties`.
- `sqlg-<db>-parent/sqlg-<db>` — test runners only; no test logic lives here. Each has `<Db>AllTest` (extends
  `AllTest`), `<Db>AnyTest` (extends `AnyTest`), `<Db>FeatureTest` (TinkerPop Cucumber/Gherkin feature suite with
  a per-dialect `OPT_OUT` map of scenario names → reason), `Sqlg<Db>StructureStandardTest`/
  `Sqlg<Db>ProcessStandardTest` (upstream `gremlin-test` conformance suites), and the
  `src/test/resources/sqlg.properties` that points the shared tests at a database.
- `sqlg-test` — the shared test library, in `src/main/java` (not `src/test`), shipped as a jar and consumed by every
  `sqlg-<db>` module. Holds `BaseTest`, the suites `AllTest`/`AnyTest`, and hundreds of `Test*` classes by feature
  area.
- `sqlg-jdbc-pool/sqlg-c3p0`, `sqlg-jdbc-pool/sqlg-hikari` — pluggable connection pools. `sqlg-jmh` — JMH
  benchmarks. `sqlg-testdb-postgres` — Docker Compose Postgres for tests.

## Build & test

Run from the repo root.

```bash
# Build and install everything, no tests
mvn -T4 install -DskipTests

# What CI runs: H2 + HSQLDB suites only (no external DB). Postgres/MariaDB/MySQL entries are commented out of
# the root pom's surefire <includes>; uncomment them there to include those dialects.
mvn -T4 test
```

`./run-tests.sh` runs the same thing with `-T40 -e -X` (very verbose Maven debug output).

### Running one shared test (`sqlg-test` class) against one dialect

The `Test*` classes live in the `sqlg-test` jar, so a plain `-Dtest=TestFoo` in a `sqlg-<db>` module finds nothing.
Two ways that work:

```bash
# 1. Scan the sqlg-test jar. Uses the jars installed in ~/.m2, so re-run `mvn -T4 install -DskipTests` after
#    changing sqlg-core or sqlg-test. Do NOT add -am: dependenciesToScan then also applies to the *-dialect
#    modules, which have no sqlg.properties, and the build fails there.
mvn -pl sqlg-h2-parent/sqlg-h2 test -Dtest=TestHas -DdependenciesToScan=org.umlg:sqlg-test
mvn -pl sqlg-h2-parent/sqlg-h2 test -Dtest='TestHas#testHasOr' -DdependenciesToScan=org.umlg:sqlg-test

# 2. The project's own scratch-suite idiom: list the class(es) in @Suite.SuiteClasses of
#    sqlg-test/src/main/java/org/umlg/sqlg/test/AnyTest.java, then run the dialect's AnyTest.
#    -am builds the changed sources; failIfNoSpecifiedTests=false stops the upstream modules failing.
mvn -T4 -pl sqlg-h2-parent/sqlg-h2 -am test -Dtest=H2AnyTest -Dsurefire.failIfNoSpecifiedTests=false
```

Postgres-only tests in `sqlg-postgres-dialect/src/test` are ordinary test classes, but they never match the root
surefire `<includes>`, so `mvn test` never runs them. Run them explicitly, e.g.
`mvn -pl sqlg-postgres-parent/sqlg-postgres-dialect test -Dtest=TestPgVector` (needs the matching Postgres
extension installed).

### Test infrastructure facts that matter

- **`BaseTest.before()` calls `SqlgUtil.dropDb` before every test**, wiping the database named in that module's
  `sqlg.properties`. Never point it at a database with data you care about.
- A new `Test*` class in `sqlg-test` only runs in CI if it is added to `AllTest`'s `@Suite.SuiteClasses`.
- Shared tests gate dialect-specific behavior with `Assume.assumeTrue(isPostgres())` or
  `Assume.assumeTrue(sqlgGraph.getSqlDialect().supportsXxx())`, so unsupported cases show as skipped, not failed.
- Postgres tests expect `localhost:5432`, user/password `postgres`/`postgres`, and the databases created by
  `sqlg-testdb-postgres/sqlg-setup.sql` (`sqlgraphdb`, `MODERN`, `GRATEFUL`, `SINK`, `EMPTY`, `CLASSIC`, `g1`,
  `g2`, ...). `cd sqlg-testdb-postgres && ./start.sh` builds that from `postgres:9.6-alpine`, which has no pgvector,
  pgRouting or PostGIS; tests for those need a Postgres that has the extensions.
- Some tests load alternate property files (`sqlg.readonly.properties`, `sqlg.pool1/2/3.properties`,
  `sqlg.fdw.properties`, `sqlg.coordinator.properties`); check the test class for which one.
  `distributed=true` in the config makes `BaseTest` open a second graph, `sqlgGraph1`, on the same DB for
  multi-instance topology tests.
- Seeing the generated SQL: `SqlgSqlExecutor` logs every statement at DEBUG, and `sqlg-test`'s `log4j2-test.xml`
  already sets `org.umlg.sqlg` to DEBUG. In a test, `getSQL(traversal)` returns the last SQL executed and
  `assertStep(...)` checks how steps were folded (eager load, multiple queries, order/range applied on DB or not).

The root `pom.xml` enforces JDK 17+, Maven 3.6+ and `DependencyConvergence`; a dependency bump in one module can
break the build elsewhere.

Release (`release.md`): `mvn versions:set -DnewVersion=x.x.x`, update `<sqlg.version>` in the root pom, then
`mvn clean deploy -P release -DskipTests`.

## Architecture

### Gremlin → SQL compilation

- Sqlg's strategies are registered once, in a `static` block of `SqlgGraph`, on
  `TraversalStrategies.GlobalCache` for `Graph.class` (and `PathRetractionStrategy`/`IdentityRemovalStrategy` are
  removed). To add or reorder a strategy, change it there.
- `SqlgGraphStepStrategy` → `GraphStrategy` and `SqlgVertexStepStrategy` → `VertexStrategy` (both extend the
  ~2400-line `BaseStrategy`) walk the step list and fold the longest run of steps listed in
  `BaseStrategy.CONSECUTIVE_STEPS_TO_REPLACE` (graph/vertex/edge-vertex steps, `order`, `range`, `select`,
  `choose`/`optional`/`repeat`, `count`/`sum`/`min`/`max`/`mean`/`group`/`groupCount`, `properties`/`valueMap`/
  `elementMap`, `id`, `drop`, `not`, `call`) into one `SqlgGraphStep`/`SqlgVertexStep`. Each absorbed step becomes
  a `ReplacedStep` in a `ReplacedStepTree`; the `has(...)`/`hasLabel`/`hasId`/`hasNot` filters that follow it are
  absorbed into that `ReplacedStep` as WHERE-clause conditions (`BaseStrategy.handleHasSteps`). Folding stops at the first step that can't be replaced, and a
  traversal containing a `LambdaCollectingBarrierStep` or `SackValueStep` is not optimized at all
  (`BaseStrategy.canNotBeOptimized`; its debug message still says "path or tree step").
- At execution, `GremlinParser` turns the `ReplacedStepTree` into one root `SchemaTableTree` per possible start
  table, using the in-memory topology to expand labels into concrete tables. `SchemaTableTree` (~5200 lines) emits
  the SQL; `SqlgSqlExecutor` runs it and `SqlgCompiledResultIterator` maps rows back to elements and paths.
- When one traversal needs several SQL statements (`isForMultipleQueries`), `order()` and `range()` can't be pushed
  to the DB; `SqlgGraphStep.prepare()` switches to eager loading and applies them in memory. Many query-shape bugs
  live in this decision.
- `SqlgVertexStep` groups the incoming traversers by `SchemaTable` and runs one query per table, passing the
  parent ids in (a `VALUES` list ordered by start index) rather than one query per traverser.
- `strategy/barrier/*` + `step/barrier/*` replace TinkerPop's branching/filter steps (`repeat`, `optional`,
  `choose`, `union`, `local`, `where`, `and`, `or`, `not`, ...) with `Sqlg*StepBarrier` versions that pull in all
  incoming traversers before running the inner traversal, so the inner traversal also runs as bulk SQL.
- Debugging a wrong-result or slow query means tracing: Gremlin steps → which strategy folded what →
  `ReplacedStepTree` → `SchemaTableTree` → SQL. `assertStep`/`getSQL` in `BaseTest` are the usual tools.

### Topology (the schema model)

- `structure/topology/*` (`Topology`, `Schema`, `VertexLabel`, `EdgeLabel`, `PropertyColumn`, `Index`,
  `Partition`, `ForeignKey`, ...) is an in-memory model of the graph's schema. It is persisted as a graph itself in
  the `sqlg_schema` schema (labels `graph`, `schema`, `vertex`, `edge`, `property`, `index`, `partition`, `log`,
  ...; queryable with `sqlgGraph.topology()`). Data tables are `V_<label>` / `E_<label>` in their schema. All label,
  property, index and partition changes go through this layer so the model, the `sqlg_schema` rows and the DDL stay
  in sync. After `Topology.lock()`, an implicit schema change (for example adding a vertex with a new label or
  property) throws unless the topology is unlocked globally or for that transaction.
- **Transactional schema changes use per-thread state.** A change calls `Topology.startSchemaChange`, then records
  new objects in thread-local maps/sets on the owning object (`uncommittedSchemas`, `uncommittedPartitions`,
  `uncommittedRemovedPartitions`, `ThreadLocalMap`/`ThreadLocalSet` from `util/`). `afterCommit()` merges them into
  the committed maps and caches; `afterRollback()` must clear them, all the way down
  `Topology → Schema → AbstractLabel → Partition`. When you add uncommitted state to any topology class, handle it
  in commit, rollback, `markDirty()` propagation (sub-partitions included) and the notify JSON below. Recent bugs
  came from missing exactly these.
- **Distributed mode** (`distributed=true`, Postgres): several `SqlgGraph` instances share one DB. On commit a
  topology change is serialized with `toNotifyJson`, written to `sqlg_schema.log`, and announced with
  `NOTIFY SQLG_NOTIFY`. The other instances `LISTEN`, read the log row and apply it with `fromNotifyJson`; an
  instance ignores its own notifications through `ownPids`.

### Dialect SPI

`sql/dialect/SqlDialect` (plus `SqlBulkDialect`, `SqlSchemaChangeDialect`; `BaseSqlDialect` implements all three)
is the seam between core and a database: `PropertyType` ⇄ SQL type mapping, DDL and schema changes, bulk loading
(Postgres `COPY`), quoting, paging syntax, array/JSON support, and `supportsXxx()` capability flags. A new SQL
feature usually means a new SPI method with a default in `SqlDialect`/`BaseSqlDialect` plus per-dialect overrides,
not dialect checks inside `sqlg-core`. `PostgresDialect` (~4500 lines) is the reference implementation;
partitioning, sharding, pgRouting, pgvector, PostGIS, ltree and FDW are Postgres-only.

### Transactions and batch mode

`SqlgTransaction` wraps one JDBC connection per thread's transaction and owns a `BatchManager` and
`TransactionCache`. Outside batch mode, writes execute immediately. In batch mode (`tx().normalBatchModeOn()`,
`streamingBatchModeOn()`, `streamingWithLockBatchModeOn()`) writes are buffered in `BatchManager` and flushed on
`flush()`/commit (with `COPY` on Postgres). A query in normal batch mode flushes first; a query during streaming
mode throws "streaming is in progress".

### TinkerPop conformance

`SqlgGraph`'s `@OptIn`/`@OptOut` annotations list which upstream structure/process tests Sqlg skips and why
(`reason`). For the Gherkin suites, the `OPT_OUT` map in each `<Db>FeatureTest` does the same job. Check both before
treating a conformance failure as a new bug.
