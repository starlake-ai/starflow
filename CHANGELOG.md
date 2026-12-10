
# Release notes

# 1.9.3:
__Before upgrading__: the changes that can affect an existing project, detailed in the entries below.
- **Airflow runtime** (starlake-airflow 0.6.23, imported by the generated DAGs; the templates are unchanged): the `start` task of a dataset-triggered transform checks a scheduled dependency that did not trigger the run on the `sl_scheduled_date` of its events (starlake-ai/starlake-orchestration#151), which changes:
  - the event retained: among the events of the dependency in the window, the greatest scheduled date wins, the latest publication on a tie, so a replay of an earlier slot published last no longer wins over a later slot. The window of a later slot of the same frequency is no longer capped at the scheduled date of the run, and an event counts only when published up to the trigger time of the run, no longer its start date;
  - the interval of the transform: `sl_data_interval_end`, the scheduled date the transform runs with, is the greatest scheduled date retained, which the uncapped window can make later than before. `sl_data_interval_start` is the greatest end checked by the `start` tasks of the 10 most recent successful runs (the previous computation applies when none pushed one), so a replay of an old date or a manual run no longer sets the start of the next interval. A SQL that filters on these dates can see a different interval;
  - an explicit `scheduled_date` given to `sl_load` or `sl_transform` in a custom DAG now dates the published events too, not only the command (the bundled templates do not pass it).
- **Airflow 2.5 without XCom pickling**: the `start` task pushes `sl_data_interval_start` and `sl_data_interval_end` as ISO 8601 strings, so a custom template that pulls them itself gets a string (starlake-ai/starlake-orchestration#171).
- **Dagster runtime** (starlake-dagster 0.5.12; the templates are unchanged): a load or transform run without a partition is dated by the tick of its table's cron at or before its date, in the `timezone` of the job, for both its `--scheduledDate` and its materialization (starlake-ai/starlake-orchestration#172). A run launched from the UI at 07:30 for a `0 6 * * *` table, or given the `logical_datetime` 13:00, now runs with 06:00, and one launched at 05:30 with 06:00 the day before. To date a run off the ticks, or to load the files of the day before the tick, give it a partition (the `dagster/partition` tag).

__Bug fix__:
- **The orchestration runtime moves to starlake-airflow 0.6.23, starlake-dagster 0.5.12 and starlake-orchestration 0.5.9** (from 0.6.21, 0.5.11 and 0.5.8), and the bundled wheels with them; the templates are unchanged:
  - Airflow: a scheduled dependency that did not trigger a transform run is checked on the `sl_scheduled_date` its events carry, in the window of its own cron (of the data cycle when it declares none) around the scheduled date of the triggering events, instead of on the data interval of the run that published them: a load started between two ticks, by a trigger without logical date, or a deadline run publishing a tick hours later, no longer leaves the transform green having executed nothing (starlake-ai/starlake-orchestration#151);
  - Airflow 2.5: a dataset-triggered transform whose dependencies are all found no longer fails in its `start` task, which pushed its checked dates as datetimes the Airflow 2.5 XCom backend cannot store; the `AIRFLOW__CORE__ENABLE_XCOM_PICKLING=True` workaround is no longer needed (starlake-ai/starlake-orchestration#171);
  - Airflow: with a not-ready sentinel, a transient cloud API error that refuses the submission of a waiting pre-load (Cloud Run with `use_gcloud: "false"`, Dataproc, Fargate) spends one attempt of the wait, or one poke, instead of failing the task at once (starlake-ai/starlake-orchestration#173);
  - Dagster: a load run off its cron tick, launched from the UI, by another job or late by its schedule, is found by the pipelines that depend on its table (starlake-ai/starlake-orchestration#172);
  - `StarlakeDependencies.get_dependency()` no longer raises `AttributeError` (starlake-ai/starlake-orchestration#90).

# 1.9.2:
__Before upgrading__: the changes that can affect an existing project, detailed in the entries below.
- **Orchestration templates** (starlake-airflow 0.6.21, starlake-dagster 0.5.11, starlake-orchestration 0.5.8, starlake-snowflake 0.4.3): with `data_cycle_enabled` and a declared `data_cycle`, a dependency that fires in every period of the cycle is checked from the start of the period, without freshness widening (starlake-ai/starlake-orchestration#167). A transform run can now fail when a triggering event and an event accepted by the start check carry the same run variable with different values, unless it is declared `union` (starlake-ai/starlake-orchestration#168).
- **Tables of `metadata/external` in the SQL of a task** (#2038): check the external domains whose `_config.sl.yml` writes `database` with a variable, such as `database: "{{producer_project_id}}"`. A task that cites one of their tables as `domain.table` now reads it from that database, on every engine but under `starlake test`, where it used to get the default database. Leave the variable empty in an environment where those tables are local, such as a local DuckDB environment. A `database` written as a literal, as `extract-bq-schema --external` and `autoExportSchema` write it, changes nothing.
- **BigQuery permissions**:
  - Row access policies are now replaced one by one, which needs `bigquery.rowAccessPolicies.update` (#1913).
  - A transform in `OVERWRITE` now reads its table: it needs `bigquery.tables.getData`, the Fine-Grained Reader role on columns with a policy tag and, on a table that requires a partition filter, `bigquery.tables.update` (#1938).
  - `createSchemaIfNotExists: false` now applies: no dataset is created, the one of the audit included, and a run fails when its dataset does not exist (#1913).
- **Failures that were silent or ignored**:
  - The timeouts of BigQuery query jobs apply: by default, each statement of a transform or of the second step of a load has 30 minutes (`SL_LONG_JOB_TIMEOUT_MS`, or the `taskTimeoutMs` of the task) (#1913).
  - A native BigQuery load in one step fails when the `acl`, the row access policies or the policy tags of its table cannot be applied (#1838). A table whose `tags` are not valid BigQuery labels, or whose keys name a column that its target lacks, fails its loads in two steps (#1838).
  - Under `expectations.failOnError: true`, a transform whose expectation fails now fails. `failOnError: false` on an expectation no longer fails a load (#1936).
  - A file whose load fails before writing goes back to the stage area, and fails each next load of its table until it is removed (#1934).
  - On a load in two steps, `rejectMaxRecords` and `rejectAllOnError` count the rejected rows of all its files together (#1935).
  - A write of a table that runs during a BigQuery `OVERWRITE` of that table can now make the run fail (#1938).
- **Loads and data**:
  - POSITION files: `withHeader` now defaults to `false`. Native BigQuery, DuckDB and Snowflake loads now load the first line of each file, and Spark loads with `withHeader: true` now skip it (#1946).
  - Native BigQuery loads: a table with `presql` or `postsql` now loads in two steps and runs them (#1838). A POSITION or DSV table with a type whose format BigQuery cannot apply loads with Spark, with a warning (#1886, #1935).
  - The second step of a native load no longer writes a TRANSFORM row to the audit log, on BigQuery, DuckDB and Snowflake (#1838).
  - Native DuckDB loads now load the `PARQUET` tables, with the SQL and the conversion rules of DuckDB; `loader: spark` keeps Spark (#1952).
  - A JDBC task whose sink connection has the same options as its run connection now runs on that database with its write strategy, instead of going through Spark (#1897).
  - Spark's session time zone now follows the `timezone` setting (UTC by default) unless `spark.sql.session.timeZone` is set: on a machine in another zone, Spark SQL renders timestamps in that setting, in `date_format` or a cast to string for example. Spark loads into Redshift no longer shift timestamps by the machine's offset. The audit and expectations rows written through Spark and BigQuery now record the instant with an explicit UTC offset, so they no longer depend on the session zone: on BigQuery they used to be off by the machine's offset outside UTC. **Behaviour change**: the `sl_date`, `sl_datetime` and other `sl_*` date variables give the current time in the `timezone` setting too, where they used the zone of the machine; on a machine outside UTC, set `timezone` (`SL_TIMEZONE`) to that zone to keep the former values (#2026).
- **Project templates and macros**, to update by hand:
  - The expectation macros copied by an earlier `bootstrap` are not updated: copy the `metadata/expectations` folder of a scratch project bootstrapped with this version. A ratio over an empty table is now NULL, and a quoted `'sl_this'` argument is replaced by the table (#1899, #1967).
- **`transform --sync-apply` and `--sync-preview`**:
  - They now fail, and write nothing, when the SELECT of the task cannot run (#1949), or when attributes change in an attributes list that uses Jinja or variables (#1953). The SQL editor of the UI gets the error.
  - They read the columns on the connection of the task, from a dry run on BigQuery: the next sync may change attributes, `timestamp` becoming `datetime` for a `DATETIME` column, a repeated column getting `array: true`, a `STRUCT` column its fields (#1950).
  - `--sync-apply` adds the descriptions inherited through column lineage to the attributes that have none (#1948).
- **Transform DAGs**: a task that reads a table declared in `metadata/external` now depends on it, as on a table of `metadata/load` (#1984). `extract-bq-schema`, for one, writes such declarations for the tables of BigQuery. After `dag-generate`, a DAG without cron, triggered by datasets:
  - is also triggered by the dataset of that table, under the default `dataset_triggering_strategy: "any"`;
  - waits for it under `"all"`, and on Airflow before 2.9, where a list of datasets means all of them: it no longer runs while no DAG of the same Airflow publishes that dataset, as for a table that another tool loads;
  - no longer passes a date window to its transforms when that table has no `schedule`: the window needs a schedule on every dataset.
- **Data branches** (`SL_DATA_BRANCH`, on every engine that branches through starlake-jdbc), with starlake-jdbc 0.11 (#2015):
  - A statement that the driver cannot parse now fails on a branch, with SQLState `0A000`, where it used to run on production. Statements that touch no table data (`SHOW`, `DESCRIBE`, `EXPLAIN`, `USE`, `SET`, transaction commands...) still run.
  - Prepared statements and batches now run on the branch tables and are replayed by `BRANCH APPLY`: on a branch, the audit rows (rejected rows, `SL_LAST_EXPORT`) go to branch copies of the audit tables and reach production when the branch is applied.
  - `BRANCH APPLY` replays only the writes that ran on the branch, stops at the first failing statement, and resumes from it when run again.
- **MariaDB is no longer supported** (#2019): a `jdbc:mariadb:` connection no longer runs as MySQL, the `mariadb` engine is gone from `reference-engines.conf`, and the installer no longer offers or downloads the MariaDB JDBC driver (`ENABLE_MARIA` is ignored). A `/*M! ... */` comment is read as a comment. To keep using a MariaDB server, connect to it as MySQL: a `jdbc:mysql:` url and the MySQL driver, `com.mysql.cj.jdbc.Driver`.
- **The `acl` of JDBC tables** (#1985): a GRANT that fails now fails its load or its transform, as on BigQuery, after the write: the rows stay written, and the files of a load stay in the ingesting area, without the expectations that a load checks after its audit. A transform checks its expectations and adds its SCD2 columns first. PostgreSQL and Redshift now get statements in their own syntax. The other JDBC engines (MySQL, MariaDB, SQL Server, Oracle, H2...) keep the Hive syntax (`TO USER name`, `TO ROLE name`), which most of them refuse, and Snowflake keeps `TO DATABASE ROLE name`: a table with an `acl` there now fails until its grants are ones the engine accepts, or until `SL_ACCESS_POLICIES_APPLY` is `false`. A grantee without `user:`, `group:` or `role:`, such as the `serviceAccount:...` of BigQuery, now fails on these engines; a Spark task outside Databricks logs this error and goes on, as it does when a grant fails. Databricks now gets its own syntax also through its JDBC driver (`jdbc:databricks:`) and in the statements that `dag-generate` writes for the Databricks orchestrator, where a `user:`, `group:` or `role:` grantee loses its type. `SL_ACCESS_POLICIES_APPLY=false` now also leaves the grants out of the statements that `dag-generate` writes for the Snowflake and Databricks orchestrators.
- **`starlake site`** generates a new documentation site:
  - `--template`, `--format` and `--json` are removed, and so are the per-table HTML pages. The output is `index.html`, `sl-model.json` and, with `--stats`, `sl-stats.json`. `sl-model.json` is a new single-file format: tools that read the former JSON output must be adapted. The separate `starlake-site-builder` portal, which read it, is archived: the new site replaces it.
  - **Upgrade note**: `--template`, `--format` and `--json` now fail as unknown options: remove them from scripts.
  - A `{{ doc("name") }}` reference in a `comment` is now resolved from the doc blocks under `metadata/docs/`. Warehouse descriptions that a load or a transform writes from such a comment get the marker `<!--sl-doc:name-->` instead of the reference.
- **Data branching on DuckDB, DuckLake and Quack on Demand** (#2008): with `SL_DATA_BRANCH` set, a transform on a DuckDB connection, a DuckLake catalog attached in its `preActions`, or Quack on Demand (an `arrow-flight-sql` url) now writes to the branch: a schema named after the branch, holding a copy of each table it writes, made on its first write. Production keeps its rows until the branch is applied (`BRANCH APPLY`), as on Snowflake and BigQuery. These connections used to write to production. The branch starts once the `preActions` have run, so its schema lands in the catalog they attach. On Quack on Demand, `UPSERT_BY_KEY` still fails, with or without a branch: each statement runs in a session of its own, so the temporary view of the incoming rows is gone by the statement that reads it. Needs starlake-jdbc 0.11, the version this release ships.
- **`sl_incremental` in transform SQL** (#2011): a transform task can tell its first run from the next ones. `sl_incremental` is `true` when the target table already exists and the run is not `--truncate`: `{% if sl_incremental %} WHERE updated_at > (SELECT max(updated_at) FROM mydomain.mytable) {% endif %}` reads only the new rows once the table is loaded. `transform --truncate` reloads the full SELECT. Tasks that do not use the variable run as before, without checking their table.
  - Where: the task's `.sql` file (main SQL and its `presql` / `postsql` sections) and the task YAML (`presql`, `postsql` and an inline `sql:`). In YAML, keep the tags inside double-quoted or block (`|`) scalars: a Jinja loop or `{% set %}` at YAML level that depends on `sl_incremental` makes the task fail to load, with an error naming the file and `sl_incremental`.
  - `transform --compile` prints both versions (table missing, table existing) of the main SQL and of `presql` / `postsql`, each rendering `sl_incremental` from its own table state, without checking the target.
  - DAGs generated for the Snowflake and Databricks orchestrators carry both versions of the main SQL; their `presql` / `postsql` are rendered with `sl_incremental` false, with a warning naming the task.
  - With `transform --impacted`, a task using `sl_incremental` only reads its new rows, like an incremental write strategy, so its history is not rebuilt: reload such a task in full with `starlake transform --name <task> --truncate` (not `--impacted --truncate`, which truncates every impacted task).
  - A value passed in `--options` or as an environment variable is ignored, with a warning.
  - **Limitation**: a use of `sl_incremental` reached only through `{% include %}` or a project macro is not detected: it renders as false, so the task always loads in full. Write the variable in the task's own SQL or YAML.
- **`starlake dbt import`** (#2014): converts a dbt project into native Starlake YAML and SQL, once, from its `target/manifest.json` (run `dbt deps && dbt parse`; no warehouse needed). Models become transform tasks (`table`, `view` and `ephemeral` as `OVERWRITE`, the last two as views; incremental `append`, `merge`, `delete+insert` and `insert_overwrite` as `APPEND`, `UPSERT_BY_KEY`, `DELETE_THEN_INSERT` and `OVERWRITE_BY_PARTITION`), seeds load tables whose CSV goes to the incoming area, sources external tables, dbt tests expectations (macros in `metadata/expectations/dbt.j2`, 0 = pass) and doc blocks `metadata/docs/dbt`. Every macro is expanded at import (`return()`, and the `default=` keyword of `config.get`, `var` and `env_var`, work as in dbt); an incremental model keeps its two versions as `{% if sl_incremental %}` blocks. `--profiles` and `--target` give `target.*` and turn a DuckDB target into a connection, the `env_var()` and `var()` of profiles.yml and of the vars of `dbt_project.yml` rendered; other warehouses take `--connection`, which must name a connection of the project. A model that reads a `DBT_ENV_SECRET` env var is skipped, as dbt rejects it there. What has no equivalent, or needs the warehouse at import (`run_query`, `statement`, `adapter.get_columns_in_relation`...), is listed in `dbt-import-report.md`, with the vars and env vars written into the SQL and every task downstream of a skipped object, directly or not (a seed read through `source()` included). An object whose name cannot be a file or folder name (`../x`, `a:b`), a seed whose CSV is outside the dbt project, and a second object that maps to the file of another are skipped with their reason, and the command refuses to write outside the metadata and datasets folders. Without `--force`, the command writes nothing when one of its files exists. A domain `_config.sl.yml` that exists is kept, never overwritten: the imported seed tables then carry their own metadata (directory, format, header, separator, encoding, quote, escape, multiline, array, write strategy, sink) and their CSVs go to the pending area; the other settings of the kept file still apply to them, and the report names them. The jaffle-shop project imports and runs on DuckDB with the tables of `dbt build` (`metricflow_time_spine` needs `--introspect`, see below).
- **`starlake dbt import --introspect`**: the macros that read the warehouse at import (`run_query`, `statement` / `load_result`, `load_relation`, `adapter.get_relation`, `adapter.get_columns_in_relation`, `adapter.get_missing_columns`) are answered on the import's connection, `--connection` or the DuckDB target of `--profiles`, on JDBC connections and BigQuery. The DuckDB file of `--profiles` is opened read-only and must exist. Only read-only statements run (`SELECT`, `WITH`, `SHOW`, `DESCRIBE`, `EXPLAIN` of a read); a statement that writes, or that the parser cannot read, skips its model with `statement is not read-only: ...`. The check is on the kind of statement, not on the functions a `SELECT` calls: a `SELECT` that calls a function with side effects (`nextval`, `pg_terminate_backend`) runs, so introspect with a read-only user or role. The adapter methods that write (`drop_relation`, `create_schema`, `rename_relation`...) skip their model with `writes to the warehouse at import (adapter.<method>)`. A query times out after the connection's `queryTimeout` option on JDBC, after `shortJobTimeoutMs` otherwise (3 minutes by default). `--introspect-max-rows` (default 10000, must be positive, only with `--introspect`) bounds a query: a larger result skips the model. The answers (a column list, a list of values, a date range) are written into the SQL: they are a snapshot of the warehouse at import time, so re-import to refresh them. When a macro orders values with ties (`dbt_utils.get_column_values` orders by count by default), the baked order can differ between imports. A relation that the warehouse does not have (its columns read as empty, `get_relation` answering none) is noted on its model, since the SQL is converted from that answer; an argument of `adapter.get_columns_in_relation` that is not a relation (a string, none) skips the model. `dbt-import-report.md` lists the answers under Warehouse answers, per task, and its Notes name the connection. `graph` is answered from the manifest, with or without the option. jaffle-shop now imports with its 19 tables, `metricflow_time_spine` included.
- **`starlake dbt import`, reserved CTE names**: a CTE named like a word that Starlake's SQL parser reserves (`final`, `window`, `output`, `pivot`, `unpivot`, `lateral`, `natural`) is renamed `sl_<name>` at import, with or without `--introspect`, with a note on the model; the `final` CTE of the dbt style guide is the common case. If the SQL still cannot be read, it is kept and noted.
- **SCD2 `checkColumns`**: an SCD2 write strategy can detect a new version by comparing columns instead of a timestamp, as dbt `check` snapshots do. `checkColumns: [a, b]` opens a new version of a key when one of the columns differs from its current row, a null on one side only included; `checkColumns: ["*"]` compares every column of the query except the key and the validity columns. `timestamp` and `checkColumns` are exclusive, and `checkColumns` cannot be used with `on: SOURCE_AND_TARGET`, which keeps one incoming row per key by its timestamp. A column whose type has no `<>`, such as BigQuery `ARRAY`, `JSON` or `GEOGRAPHY`, Spark `MAP` or PostgreSQL `json`, fails the SQL: list the other columns instead of `"*"`. `"*"` also compares computed columns, such as a load date set by a `script`, which then open a version on every load. `validate` now reports `timestamp or checkColumns must be defined for scd2 strategy` where it reported `timestamp must be defined for scd2 strategy`. Project templates can call the new `renderStrategyChanged(existing, incoming)` macro, which writes the condition for either. A project `scd2.j2` that overrides the built-in template and does not call the macro ignores `checkColumns`: it then versions every incoming key on each run.

__Bug fix__:
- **The SQL of a task reads a table of `metadata/external` from the database of its external domain** (#2038): the references of the SQL of a task went through `metadata/refs.sl.yml`, the load domains and the tasks only, so a table declared in `metadata/external` got the default database (the project of the connection on BigQuery, or the application `database`), whatever the `database` of its external domain: a project that reads the table of another project, declared with `database: "{{other_project_id}}"`, read the table of the same name in its own project.
- **The column lineage of a table cited with its database** (#2039): `starlake site` and `starlake col-lineage` registered every table they read under an empty catalog, while the SQL may cite it as `database.schema.table`: a name written so in the SQL, a table of an external domain whose `database` is a variable (#2038), or any table once the application `database` (`SL_DATABASE`) is set. The column resolver then failed with `Cannot invoke "ai.starlake.transpiler.schema.JdbcCatalog.get(String)" because "jdbcCatalog" is null` on a named column, or `Catalog <database> does not exist in the DatabaseMetaData.` on a `SELECT *`, and the task had no column lineage. Each table is now registered under the database the SQL cites it with.
- **`starlake site` no longer connects to the warehouse without `--stats`** (#2030): to compile the SQL of a task, the site went through the steps of `transform` that reach the warehouse of the environment given by `SL_ENV`. For a task that lists its columns with their types, the schema alignment that `transform` runs before writing (`syncYamlWithDb`, on by default): on BigQuery, it read the dataset of the task, created it when it was missing (`createSchemaIfNotExists`, on by default) and, when the table existed, updated its schema to the declared columns; on a JDBC engine, it read the columns of the table and put in front of the compiled SQL the `ALTER` statements it computed from them. For a BigQuery task whose write strategy is `OVERWRITE` or `OVERWRITE_BY_PARTITION`, the read of the table, to know whether it requires a partition filter. For a task whose SELECT is `SELECT *` on a JDBC engine, a query with `LIMIT 0` to resolve its columns, which also ran the `preActions` and `postActions` of the connection. A BigQuery task that exports to files also ran a dry run of its SELECT, for the formats that cannot hold every BigQuery type. Without credentials, the page of a task of the first kind showed `SQL compilation failed: Your default credentials were not found` and no compiled SQL. The site now compiles every task from the project files alone (`buildAllSQLQueries(..., offline = true)`): the compiled SQL goes by the sink where it depended on the table, and keeps `SELECT *` unresolved.
- **The column lineage finds the tables of a domain and of a job of the same name** (#2029): `starlake site` and `starlake col-lineage` looked a table up in the first declared object that bears the name of its domain, while a load domain and a job of the same name, such as `metadata/load/sales` and `metadata/transform/sales`, are separate objects, listed in no fixed order. Depending on that order, the table that a task read in a load domain bearing its job's name, or in its own job, was missed: the site lost the column lineage of the task, with the warning `Column lineage failed: Cannot invoke "ai.starlake.transpiler.schema.JdbcSchema.get(String)" because "jdbcSchema" is null`, and `col-lineage` read the schema of the table from the warehouse instead of its declaration. Every object of that name is now searched, a task being listed under the name of its job; when several of them declare the table, the first one that lists columns wins, also for a table named without its domain. `col-lineage` reads from the warehouse a table whose declaration lists no columns, as it does for a table that is not declared.
- **Audit tables created by an older version get their new columns** (#2027): the audit, expectations, rejected, extract and metrics tables were created from their DDL only when missing, so a table from before `SCHEDULED_DATE` (2025-08) failed every audit write. When such a table exists, the columns of its DDL that it lacks are now added, as nullable, once per table in a run; a table that has none of the audit columns is left as it is.
- **`starlake test --table` selects the table or task** (#1676, #2022): the option set the test-name filter, so `--domain d --table t` ran no test and passed, and `--table nominal` ran every test named `nominal`. `starlake test` now also fails when its `--domain`, `--table` or `--test` selection matches no test, instead of passing with 0 tests.
- **The diff files of a failing unit test hold what their names say** (#1677, #2022): `missing<name>.csv` held the rows the task produced but were not expected, and `not_expected<name>.csv` the expected rows it did not produce. They are now the other way round, as the unit tests guide describes.
- **Native BigQuery transforms with `sink.sharding` write their shards** (#2012, #2016): the queries were built from the Scala `Option` of the task SQL (`FROM (Some(SELECT ...))`), so the first one failed, and the rows of each shard were selected without being written to its table. Each shard now goes to `<table>_<values>`, its values joined by `_` as on the Spark path, from the rendered SELECT of the task (refs, macros and variables included), and a shard value is matched as read: `eu-west` no longer looks for `eu_west`, and a NULL value selects its rows with `IS NULL`. A SELECT that returns no rows writes no shard, instead of failing. On the Spark path, the schema of a shard is updated on the table it is written to, when its values hold characters other than letters and digits.
- **DuckDB `DELETE_THEN_INSERT` and `UPSERT_BY_KEY` insert the rows their SELECT returned before the delete**: both templates read the incoming rows from a view over the SELECT, after deleting the target rows they match, and `UPSERT_BY_KEY` ran the SELECT again. A SELECT that reads its own table, such as `WHERE d >= (SELECT max(d) FROM mydomain.mytable)` under `sl_incremental`, then returned other rows: a second run could insert rows that were already there. The rows now go to a temporary table, dropped with a qualified name so that a table of yours named `SL_INCOMING` survives. On a data branch, whose proxy does not take temporary tables, and on Flight SQL (Quack on Demand), where each statement runs in its own session, the view stays, and so does the issue. The other engines follow below (#2013).
- **`DELETE_THEN_INSERT` on PostgreSQL, MySQL, Redshift, Snowflake, Trino and Spark inserts the rows its SELECT returned before the delete** (#2013, #2018): as on DuckDB, a SELECT that reads its own table gave other rows to the INSERT than to the DELETE, and a second run could insert rows that were already there. The rows now go to a temporary table on PostgreSQL, MySQL (also for `UPSERT_BY_KEY`, which runs the same statements), Redshift and Snowflake, and to a table of the domain, `SL_INCOMING_<table>`, dropped at the end, on Trino and Spark, which have no temporary table. On a data branch the JDBC engines keep their previous statements. In the same templates:
  - Spark and Snowflake: a key of several columns rendered `WHERE a,b IN (...)`, which does not parse. On Spark, a Delta table takes no subquery in a `DELETE`: the rows are now deleted with a `MERGE`.
  - PostgreSQL, Redshift and Spark: the first run of a task in `SOURCE_AND_TARGET` with a `timestamp` sent the text `""".stripMargin` as SQL, and failed.
  - Redshift: the first run in `SOURCE_AND_TARGET`, and `UPSERT_BY_KEY` in `SOURCE_AND_TARGET`, read `QUALIFY` as a table alias, and failed.
  - Trino: `UPSERT_BY_KEY` rendered `UPDATE SET SET` and named its source otherwise than its update and insert expressions, and failed.
  - The generic `jdbc` template, which H2 and SQL Server use, is unchanged.
- **Native BigQuery loads of POSITION files reject the lines whose values do not convert** (#1886): the second step of a native load sliced each line and converted each slice with `SAFE_CAST`, so a value that did not convert was loaded as `NULL`, its line was counted as accepted, and neither `rejectMaxRecords` nor `rejectAllOnError` applied. The second step now rejects a line when the slice of an attribute is not blank and does not convert to the type of its column, or when the slice of a required attribute is blank (empty, or only whitespace), as the Spark loader rejects the row of an invalid value. A blank slice of an optional attribute is `NULL`, or the slice itself for a string, as before.
  - The rejected lines are counted in the audit log, written to the audit `rejected` table with one error line per invalid attribute (with its value, under `rejectWithValue`), and, under `sinkReplayToFile`, to a replay file of the lines (`.txt`). Under `rejectAllOnError`, or above `rejectMaxRecords`, no line is loaded and the load fails. The lines that the `filter` of the table drops are neither rejected nor counted in the audit log, as with Spark: they were counted as accepted.
  - The values of the `date`, `timestamp`, `datetime` and `time` types are read with their pattern (`PARSE_DATE`, `PARSE_TIMESTAMP`...), in the zone of a timestamp type: the values of the built-in `basic_iso_date` type (`yyyyMMdd`), which `SAFE_CAST` turned into `NULL`, are now loaded. The patterns that BigQuery casts (those of the built-in `date`, `timestamp`, `datetime` and `time` types, `ISO_LOCAL_DATE_TIME`, `ISO_OFFSET_DATE_TIME`, `ISO_INSTANT` and `ISO_TIME`) are cast, as before. A boolean is read with the `true<-TF->false` regular expressions of its type: `Y`, `1` and `yes` are true with the built-in `boolean` type, where `SAFE_CAST` read `true` and `false` only.
  - The values of the types other than strings and bytes are trimmed before they are converted, since fixed-width fields are padded. A type without BigQuery mapping is converted to the type of its column: its slice was inserted as a string, which failed.
  - **Behaviour change**: a table with a type whose format BigQuery cannot apply in SQL is loaded with Spark, with a warning: a pattern with text fields (`MMM`, `EEE`), two-digit years, zones or optional sections; the predefined formatters other than the ones above, `BASIC_ISO_DATE` and `ISO_LOCAL_DATE` (the built-in `iso_date`, `iso_offset_date`, `iso_date_time`, `iso_zoned_date_time`, `iso_ordinal_date`, `iso_week_date` and `rfc_1123_date_time` types); a boolean regular expression that RE2, the regular expressions of BigQuery, may read differently; a `double` type with a zone.
- **Native BigQuery loads apply the access policies of their table as the Spark loads do** (#1838):
  - **Access**: a load that writes its table in one step applies the `acl` of the table. It replaced the IAM policy of the table with no grant: the grants of the `acl`, applied by a Spark load or a transform, were removed by the next native load. A table without `acl` still loses its table-level grants on every loader, unless `accessPolicies.apply` is `false`.
  - The temporary tables of a load in two steps get no `acl`, row access policy, policy tag or required partition filter: a row access policy hid rows from the second step, which loaded part of the file without error; a policy tag denied or masked columns; a required partition filter made the second step fail. The second step applies the `acl` and the row access policies to the target table. As for a Spark load, its policy tags are applied by `secure`; a load in one step applies them too.
  - The second step runs with the access token of the load (`--accessToken`), as its first step and the Spark loads do: it ran with the credentials of the connection.
  - **Behaviour change**: a load in one step fails when the `acl`, the row access policies or the policy tags of its table cannot be applied, as a load in two steps and a Spark load do: the failure was only logged. Its rows stay written, and its rejected records are kept first. Transient BigQuery errors are retried. A failure while uploading local files fails the load: it was ignored.
  - **Policy tags**, on every engine: they are applied to the columns whatever the case of their name, and the columns keep their description and other properties. The table is updated only when a tag changes. The policy tag client uses the access token of the run, and is created only when an attribute has an access policy.
- **BigQuery loads no longer update their dataset on every run, nor wait for a job that failed on a rate limit** (#1913): processes loading tables at the same time reached the rate limits of BigQuery on dataset and table updates, and one of them could then hang until its task timed out.
  - **Datasets and tables**: their labels were compared with the declared ones as a whole. A dataset or table with a label that the domain or the table does not declare, set by Terraform for example, was updated on every load, with no effect: an update merges labels and removes none. Only a declared label that is missing or different now triggers an update. A concurrent update of the same dataset no longer fails the load.
  - **`createSchemaIfNotExists: false`** now applies to BigQuery, as documented: no dataset is created any more, the one of the audit included, and a run fails when its dataset does not exist. It also leaves the description and labels of existing datasets as they are, so that `bigquery.datasets.update` is not needed.
  - **Failed jobs**: the client polled a query job that had failed on a rate limit until the timeout. Its error now surfaces once the client has retried that request (50 s at most), and the statement runs again as a new job, up to `onExceptionRetries` times, each retry being logged. The nth retry waits 5 s * n, plus up to 5 s: by default, 30 to 45 s of waits in all. A script is not run again, since it may have committed some of its statements: the task fails. A polling request that is rate-limited while the job runs does not start a new job.
  - **Behaviour change**: the timeouts of BigQuery query jobs apply. `taskTimeoutMs`, `longJobTimeoutMs` and `shortJobTimeoutMs` were read as minutes, so no query ever timed out. A statement still running after its timeout now fails, without a retry, which would run it twice. Its cancellation is requested, except for a script, which could stop halfway and is left to finish. By default, each statement of a transform or of the second step of a load has 30 minutes: raise `SL_LONG_JOB_TIMEOUT_MS`, or the `taskTimeoutMs` of the task, which applies to each of its statements, for longer ones. The rows of the audit have `shortJobTimeoutMs`.
  - **Audit tables**: when the `CREATE TABLE IF NOT EXISTS` of the `audit`, `expectations` or `rejected` table fails, and another process has created the table in the meantime, the run goes on.
  - **Row access policies**: each load dropped all the policies of a table, then created them one by one: when a creation failed, the table was left without any policy, and every reader saw every row. The declared policies are now created or replaced one by one, then the others are dropped. A failure leaves the table protected. A table with no `rls` keeps its policies, as before.
  - **Upgrade note**: replacing a policy needs `bigquery.rowAccessPolicies.update`. `roles/bigquery.admin` and `roles/bigquery.dataOwner` include it; a custom role that was enough to drop and create the policies may not.
  - The documented defaults of `longJobTimeoutMs` (30 minutes) and `shortJobTimeoutMs` (3 minutes) are corrected in the JSON schema.
- **A failed expectation now fails its transform** (#1936): under `expectations.failOnError: true`, a transform whose expectation failed ended successfully, and the tasks that depend on it ran. It now fails on every engine, and its audit row records the failure. Expectations run after the write, so the rows stay in the table: an orchestrator that retries such a task runs it again, which adds its rows again with `APPEND`.
  - **Behaviour change**: with `expectations.failOnError: true`, which is not the default, a transform whose expectation fails now fails.
  - **Behaviour change**: `failOnError: false` on an expectation now applies when its check fails, as it did when its query could not run. The result is recorded in `audit.expectations`, and neither the load nor the transform fails, where a load used to fail.
  - An expectation that cannot be rendered is now reported like one whose query cannot run, instead of stopping its load or task. Without `expectations.failOnError`, a problem with the expectations no longer fails a transform, on any engine.
  - **Native loads in two steps** run their expectations once, after their audit row, as the other loads do. They ran twice, on BigQuery, DuckDB and Snowflake, with two rows in `audit.expectations`.
  - A Spark task that writes to BigQuery without a merge now runs its expectations, which were skipped. A BigQuery dry run no longer runs them, as it writes nothing.
  - `starlake test` on a transform is unchanged: a failed expectation is reported as a failed test, and does not stop the comparison with the expected data.
- **A failed load gives its files back to the stage area** (#1934): `load` moves the files it picks up from the stage area to the `ingesting` area, and left them there when the load failed. Nothing looks there, so a rerun found nothing to load and ended successfully, and the data of the failed load never reached its table. When a load fails before writing any row to its table, its files now go back to the stage area, where the next load, or a retry by the orchestrator, finds them. Each move is logged.
  - **The order of the files is kept**: when the files of a table load one by one (`grouped: false`, the default), and one of them fails before writing, the later files of the table in the same run go back to the stage area too, without being loaded, so that the next load takes them in their order. A table whose files are all loaded with `APPEND`, whose content does not depend on that order, loads them. With `grouped: true`, the files of a table load and fail together. On an object store (GCS, S3), a file given back gets a new modification time: with the default `loadStrategyClass`, which takes the files by modification time, the next load takes it after the files delivered meanwhile, where `ai.starlake.job.load.IngestionNameStrategy` takes them by name.
  - **A load that may have written rows keeps its files** in the `ingesting` area, as before, since loading them again could add these rows again: when its audit row, an expectation under `expectations.failOnError`, its `postsql` or its access policies fail after the write. When in doubt, the files stay: a BigQuery script that fails, or a `postsql` that fails before the commit, keeps them too, although DuckDB then rolls the rows back. These files are handled by hand: moving them back to the stage area loads their rows again. Native BigQuery loads with `archiveTable` archive the files only when their table may have their rows: a failed load archived them, and its next run would have archived them again.
  - **Behaviour change**: a file whose load always fails before writing, because of its content for instance, is now given back on every run, and fails each load of its table until it is removed from the stage area. Its rejected records are written again on each attempt. With `grouped: true`, the files loaded with it fail too. With `grouped: false`, the later files of a table not loaded with `APPEND` wait for it. It used to stay in the `ingesting` area, and the next loads went on without it.
  - A file whose name was delivered to the stage area again since stays in the `ingesting` area, so that the new one is kept. A file loaded from its own path (`ingest` with a path outside the `ingesting` area) stays where it is, as do the files of a load in test mode or with `--inPlace`. A load killed during its run still leaves its files in the `ingesting` area.
  - **Native DuckDB loads in two steps** fail when their second step fails: the failure was ignored, so the load ended successfully and its files were archived, even when its rows were not written.
  - On DuckDB, a task whose `presql` fails reports the error of its statement, which the error of a rollback without a transaction replaced.
- **Native BigQuery loads reject the rows whose typed values or scripted conversions fail** (#1935): with `loader: native`, a value that BigQuery's CSV reader could not read as its Starlake type made every row a bad record, and a script whose conversion failed either stopped the load of the file or loaded `NULL`, with no rejected row.
  - **Typed values of DSV files**: the attributes whose type has a pattern that the load job does not apply, a `date` in `yyyyMMdd` for example, a timestamp without offset in a zone other than UTC, or a boolean with another pattern than the one of the built-in `boolean` type, and the attributes that declare `trim`, are now read as strings, then converted by the second step, as for POSITION files (#1886). The ignored and transformed attributes too, which the Spark loader checks, and which scripts and transforms read converted. Their values are trimmed as declared, of spaces only, as Spark trims them. A row whose value does not convert, or whose required attribute has an empty value, is rejected. An empty value is `NULL`; for a string, under `emptyIsNull`, as with Spark. Such a table now loads in two steps. With `archiveTable`, the archived values are converted, so that the columns keep their type, and the rows that the checks reject are archived too, as for POSITION files. A table without such an attribute loads as before. The rows of a DSV file are checked before the `filter` of the table, as by the Spark loader.
  - **Scripts of DSV and POSITION files**: a row on which a strict conversion of a script would fail is rejected: `CAST`, `PARSE_DATE`, `PARSE_DATETIME`, `PARSE_TIMESTAMP`, `PARSE_TIME`, `PARSE_NUMERIC` and `PARSE_BIGNUMERIC`, given a value that is not `NULL`, only when its branch is evaluated, under `CASE`, `IF`, `IFNULL`, `COALESCE`, `AND` or `OR`. Their safe forms (`SAFE_CAST`, `SAFE.PARSE_DATE`...) still give `NULL`. The second step evaluates the scripts with `SAFE_` or `SAFE.` before their strict conversions, as they are written otherwise, so that no rejected row can make it fail, and so does the filter of a POSITION table. A script that does not parse, or with a strict conversion in a subquery, is evaluated as before, with a warning; the errors of other functions still fail the load.
  - The rejected rows are counted in the audit log and written to the audit `rejected` table, with the attribute and its value under `rejectWithValue` (not the value of an attribute with a privacy, nor of a script that reads one, or that reads the line of a POSITION file with one), and, under `sinkReplayToFile`, to a CSV replay file. Its values read as strings are as in the file; BigQuery writes the others, a date as `2026-01-15` for instance, which may differ from the file.
  - **Behaviour change**: on a load in two steps, `rejectMaxRecords` and `rejectAllOnError` apply to all its rejected rows, over its files, as on a load in one step: the bad records of the load jobs of its files, plus the rows that the second step rejects. Each file had its own limit of bad records, and the rows of the second step were counted apart. A load whose files each stay under `rejectMaxRecords`, but not together, now fails.
  - **Behaviour change**: a DSV table with a type that the second step reads with a format that BigQuery cannot apply in SQL, or a `double` type with a zone, is loaded with Spark, with a warning, as a POSITION table: BigQuery's CSV reader rejected all its values. The built-in `iso_date_time` and `iso_date` types, whose usual values the load job reads, are still loaded natively.
- **Native loads in two steps: SQL hooks, local files, temporary tables, labels and keys, audit rows** (#1838):
  - **Behaviour change**: on BigQuery, a table with `presql` or `postsql` now loads in two steps, whose second step runs them around its write, as the Spark loader does. A load in one step did not run them: only Parquet tables took two steps for them (#1833). Statements that were silently skipped, a `DELETE` for instance, now run on every load, and a failing one fails it. Empty statements are ignored.
  - On BigQuery, several local files (`file:`) loaded together now load in two steps, each file with its own load job, whatever their format, as Parquet files since #1833. They were concatenated into one upload: the header of each file after the first was loaded as a row or rejected as a bad record, and the last line of a file without a final newline was joined to the first line of the next one. Files on Cloud Storage load as before.
  - The temporary tables of a BigQuery load in two steps are neither partitioned nor clustered, since the second step reads all of them, and get no primary or foreign key. They had the partitioning, clustering, partition expiration (`days`) and keys of the target, on its column names, which they may lack: a renamed partition, clustering or key column, or a POSITION table partitioned or with a primary key, made the load fail. The tables in which the rejected rows of a load are searched get no key either. With `archiveTable`, the archive table, which has the columns of the temporary tables, keeps the partitioning, or the clustering, of the target only when it has all of their columns, with a warning otherwise.
  - The second step of a BigQuery load in two steps now sets the labels of its target (`tags`) when they changed, and the primary and foreign keys of a target that it creates, as a load in one step does, before it writes its rows. It set neither. **Behaviour change**: a table whose `tags` are not valid BigQuery labels, or whose keys name a column that its target lacks, now fails these loads before they write their rows, as it failed its loads in one step.
  - **Behaviour change**: the loads that now take two steps run one load job per file and a query more, and, as on every load in two steps, the policy tags of their target are applied by `secure`, not by the load.
  - **Behaviour change**: the second step of a native load no longer writes a TRANSFORM row to the audit log next to the LOAD row of the load, on BigQuery, DuckDB and Snowflake, as the Spark loader writes none. A second step that fails still writes one, as does a Spark load whose write fails. With `archiveTable`, the archive table task still writes its own row.
- **POSITION files have no header line unless `withHeader: true` is set** (#1946): `withHeader` defaulted to `true`, and the native BigQuery loader honoured it for POSITION files: it skipped the first line of every file, while the Spark loader read every line whatever `withHeader`. A POSITION table that left `withHeader` unset, as fixed-width files rarely have a header line, lost the first record of every file when it switched to `loader: native`, without a message: the line was neither accepted nor rejected, and a file of one record loaded nothing. `withHeader` now defaults to `false` for POSITION files, and `withHeader: true` skips the first line of each file with both loaders.
  - **Behaviour change**, native BigQuery loads: a POSITION table that leaves `withHeader` unset, on the table and on its domain, now loads the first line of every file. Set `withHeader: true` on a table whose files start with a header line. The replay file of its rejected lines starts with a placeholder header line only then.
  - **Behaviour change**, Spark loads: a POSITION table with `withHeader: true`, set on the table or inherited from its domain, now skips the first line of each file, which it read as a record, loaded or rejected. When it reads the project, Starlake logs a warning for each POSITION table that inherits `withHeader: true` from its domain, since a domain may set it for its DSV tables: set `withHeader` on the table to choose.
  - With `withHeader: true`, Spark reads the UTF-8 files as it reads the files of the other encodings, with its CSV reader. That reader drops the blank lines, including the lines made only of spaces or control characters, and takes the first line that is not blank as the header. The replay file of the rejected lines starts with a header line, which a reload skips.
  - **Behaviour change**, Spark loads of POSITION files in an encoding other than UTF-8, or with `withHeader: true`: the reader no longer reads quotes, so a line that starts with one keeps it, and its positions. It now applies the `options` of the table, as the reader of the other UTF-8 files does, except those that would parse the lines (`sep`, `quote`, `comment`, `ignoreLeadingWhiteSpace`, `ignoreTrailingWhiteSpace`, `nullValue`, `multiLine`...).
- **Formatted queries keep their underscores and braces** (#1898): `SqlFormatter` formats every transpiled query, which runs as formatted (in `starlake test`, and on a connection with `_transpileDialect`), as well as the SQL of `transform --compile`, of the site and of the logs. Before formatting, it replaced the Jinja delimiters `{{` and `}}` with `___` and `______` followed by a line break; after, it turned every run of three or more underscores back into delimiters, including those of the query, and kept the line breaks.
  - An identifier or a literal with three or more consecutive underscores was corrupted: the dataset of an Analytics Hub listing named `publisher___listing` became `publisher{{listing`, and a `LIKE '__/__/____'` mask became `LIKE '__/__/{{_'`.
  - A literal holding `{{` or `}}` got a line break after them: `'{"a":{"b":1}}'` became `'{"a":{"b":1}}\n'`, and `'{{ sl_start_date }}'`, which a transpiled query keeps for the orchestrator, was rendered with line breaks. The line break also ended a `--` comment that held a Jinja expression, and cut a query where `}}` was followed by a blank line.
  - The delimiters are now replaced with markers that no text of the query can match, drawn for each query, with no line break. When formatting would change a Jinja expression, for example the case of a variable that it formats as an identifier, the query is kept as written.
- **`starlake test --transform` runs the tasks whose sink is on another connection** (#1897): a test runs every connection on its DuckDB database, but a task whose sink connection was not its run connection, such as a task writing files, still went through Spark, whose read of DuckDB failed with `The following options were not recognized: query`.
  - Such a task now runs on the test database as the other tasks do: its result is written to its table, which `_expected` is compared with, and its SQL is prepared as for the other tasks of the test. Outside the tests too, a JDBC task whose sink connection has the same options as its run connection runs on that database, as when they are the same connection, with its write strategy, instead of going through Spark, unless its sink connection declares a `sparkFormat`. In and outside the tests, a Python task whose sink is on another connection still goes through Spark.
  - Spark no longer passes the options of its data source (`query`, `fetchsize`...) to the DuckDB driver as settings, which DuckDB refused: a transform on DuckDB whose sink is a file failed the same way outside the tests.
- **BigQuery `OVERWRITE` replaces the rows of a table atomically** (#1938): the `overwrite.j2` template replaced the content of an existing table with a `TRUNCATE`, then an `INSERT` of the SELECT, without a transaction. When the `INSERT` failed, on a value that does not convert, a quota or a cancelled job, the table was left empty, without an error for its readers. A SELECT that read its own table read it empty, and replaced its content with nothing, without an error. Every BigQuery transform in `OVERWRITE` on an existing table was concerned, and the second step of the native loads in two steps; a native load in one step was not.
  - The SELECT is now evaluated first, into a temporary table of the column types of the table, as `OVERWRITE_BY_PARTITION` does (#1875), then the rows are replaced in a transaction. A SELECT that fails, or a failure in the transaction, leaves the table as it was, and the task still fails with the error of the run. A SELECT that reads its own table reads its previous content, and no reader sees the table empty. The SELECT runs outside the transaction, in which BigQuery would read materialized views as logical views.
  - A load whose second step fails keeps its file in the `ingesting` area, as any failed script that may have written its table (#1934): its table now keeps its rows until the file is loaded again.
  - The temporary table is typed by a SELECT of the table that does not filter its partitions: a partition filter that the table requires (`require_partition_filter`) is turned off around that statement only, and on again whether it fails or not, as for `OVERWRITE_BY_PARTITION` (#1880). The SELECT of the task is checked by the filter as before. Unlike `OVERWRITE_BY_PARTITION`, the table keeps its own option, whatever the `requirePartitionFilter` of its sink. A job cancelled between the two `ALTER TABLE` statements, or a second `ALTER TABLE` that fails, on the rate limit of the metadata updates of the table for example, leaves the filter off until it is set again by hand: the next runs read it off.
  - A SELECT that returns the pseudo-column of a table partitioned by ingestion time (`_PARTITIONTIME`, `_PARTITIONDATE`), which a table cannot hold, is still inserted after the `TRUNCATE`, inside the transaction: the replacement is atomic, but such a SELECT still reads its table empty.
  - A materialized view is still dropped, then created again.
  - **Behaviour change**: BigQuery runs one transaction that changes a table at a time, and cancels the conflicting ones: an `INSERT`, an `UPDATE`, a `DELETE`, a `MERGE` or a load of the table running at the same time as the replacement can now make the run fail, instead of interleaving with it. The rows that another job writes into the table while the SELECT runs, before the transaction, are deleted by the replacement without an error, as were those written before the `TRUNCATE`. The rows are written twice, once into the temporary table.
  - **Upgrade note**: the account that runs the task now reads the table, through the SELECT that types the temporary table, even though it returns no row: it needs `bigquery.tables.getData` on the table and, on columns with a policy tag, the Fine-Grained Reader role, as for `OVERWRITE_BY_PARTITION`. On a table that requires a partition filter, it also needs `bigquery.tables.update`, to turn the filter off and on again. Each run then makes two updates of the table metadata, which BigQuery limits to five every ten seconds for a table.
  - A project that overrides `bigquery/overwrite.j2` keeps its own template.
- **`transform --sync-apply` keeps the attributes of a task whose SELECT cannot run** (#1949): when the SELECT of a task could not run, on a table that does not exist, an unknown variable, a transpilation error or a type that the engine does not know, `--sync-apply` removed every attribute of the task from its YAML, with their descriptions, and exited with 0. `--sync-preview` listed them as `REMOVED`, and exited with 0 too.
  - Both now fail with the error of the engine, and leave the YAML and SQL files of the task as they are.
  - The sync runs the SELECT alone, without the presql of the task, which may write: a SELECT that reads a temporary table of the presql cannot run. The error then names the temporary tables of the presql that the SELECT reads, and points to `transform --sync-apply --query`, which accepts an equivalent SELECT, with a `WITH` clause instead of the temporary table for example.
  - The SCD2 validity columns (`startTs` and `endTs`), which the write strategy writes and the SELECT does not return, are kept with their type and description, after the columns of the SELECT, whether the attribute declares them by its name or by its `rename`. The other attributes that the SELECT does not return are still removed.
  - A SELECT read as returning no column fails the same way, and `--sync-apply` never leaves a task that declares attributes without any.
  - With `SL_SYNC_SQL_WITH_YAML=true`, a transform whose sync fails now runs with the declared attributes, after a warning, as intended, instead of rewriting its YAML without its attributes.
  - **Behaviour change**: a script that runs `--sync-apply` or `--sync-preview` on such a task now fails. The SQL editor of the UI, which runs the same sync when it saves the SQL of a task, now gets the error too.
- **The expectation macros of `bootstrap` run on BigQuery, and compare their values without being misled by a NULL, a number or a quote** (#1899, #1967): the macros that `bootstrap` writes into `metadata/expectations` were written for DuckDB. On BigQuery, 17 of them rendered SQL that BigQuery refuses or reads differently: `regexp_matches`, `pragma_table_info` and `typeof`, a cast to `FLOAT`, `LOG` (natural on BigQuery, base 10 on DuckDB), NULLs sorted first, and an `OFFSET` that is not a constant.
  - The macros now read `sl_engine`, the engine that runs the expectation queries (`bigquery`, `spark`, or the engine of the JDBC URL: `duckdb`, `snowflake`...), which `ExpectationJob` gives them. A new file, `Engine.j2`, holds the `sl_` macros, the SQL fragments that differ between the engines; any engine other than BigQuery gets the SQL of DuckDB, as before. `ExpectationLibrary` lists neither these fragments nor `Engine.j2`.
  - On BigQuery, the schema macros read the `INFORMATION_SCHEMA.COLUMNS` view of the dataset of the table, and compare the types of BigQuery (`STRING`, `INT64`); on DuckDB, they still compare the types of `typeof` (`VARCHAR`, `INTEGER`).
  - `expect_column_kl_divergence_to_be_less_than` computes `LOG10` on every engine, so that the threshold means the same everywhere, `starlake test` included, whose transpilation reads `LOG` as the natural logarithm.
  - **Behaviour change**: a ratio over an empty table is now NULL on every engine, and the expectation fails: `expect_column_values_to_be_null` passed on an empty DuckDB table, where the division gave NaN.
  - **Behaviour change**: a quoted `'sl_this'` argument of an expectation is replaced by the table of the expectation before its macro is rendered, so that the macro can read the name of the table. `sl_this` is still replaced in the rendered query.
  - `expect_column_distinct_values_to_contain_set` passed when the column held a NULL, and `expect_column_distinct_values_to_equal_set` then missed a missing expected value; both failed on a column that is not a string (#1899). They now ignore the NULLs, and compare the values of the column as the engine writes them as strings: `1.0` for a `DOUBLE` on DuckDB, for example.
  - String values are written as SQL strings for the engine (`sl_literal`): `expect_column_distinct_values_to_contain_set` did not escape their quotes, and BigQuery refused the doubled quotes of `expect_column_distinct_values_to_equal_set`, `expect_column_most_common_value_to_be_in_set` and `expect_column_pair_values_to_be_in_set`. The macros that take SQL literals as given, such as `expect_column_values_to_be_in_set`, accept `sl_literal` in their arguments: `[sl_literal("O'K")]`.
  - Every macro file of `bootstrap` holds an even number of single quotes. Starlake strips the comments of all the macros at once, and counts the quotes of their Jinja code as SQL ones: after the `Uniqueness.j2` of earlier bootstraps, which held an odd number, it cut a `--` inside a string literal of the files read next, and kept their comments.
  - **Upgrade note**: a project created by an earlier `bootstrap` keeps its copy of the macros. To take the new ones, bootstrap a scratch project with this version and copy its `metadata/expectations` folder.
- **`transform --sync-apply` writes only the attributes of a task, into its YAML as written** (#1953): as soon as an attribute changed, `--sync-apply` rewrote both files of the task from the task as loaded, that is rendered by Jinja and merged with the default of its folder. The SQL file got the rendered SQL: macros expanded, `import` lines and comments removed, the values of the variables of the environment and of `--options` frozen, and its `-- SL_PRESQL` section moved into the YAML. The YAML got the whole task: Jinja values rendered, `name`, `domain`, `table` and the write strategy of the folder added, comments dropped. The run-time sync of `SL_SYNC_SQL_WITH_YAML=true` did the same.
  - The SQL file is left untouched: the columns are read from the rendered SQL, in memory. An SQL text passed to the sync on purpose, as the SQL editor of the UI does, is still written as given, when the YAML can be updated.
  - The YAML file is updated as text: the lines outside the attributes list are kept as written, Jinja and comments included. In the list, the items of the attributes that do not change keep their lines, when the items of the file are those of the task, and the attributes that are added or change are written in the style of Starlake, with quoted values. The blank lines and comments above an item stay above its attribute, changed or not, and go with it when it is removed; those above the first item stay at the top of the list. A list added to a task that had none comes first in the task.
  - The updated file is read back, rendered, before it is written: the task must be the same but for its attributes, which must read back as written. Otherwise the sync fails and writes nothing, the SQL text of the UI included.
  - A task that has only an SQL or Python file gets a YAML file that declares its attributes only, instead of the whole task. The sync fails, instead of writing a second task file, for a task declared in the `_config.sl.yml` of its folder, or whose files are not in the folder of its domain.
  - **Behaviour change**: when the attributes of a task change, the sync now fails, and writes nothing, on an attributes list that uses Jinja or variables (`{{ }}`, `{% %}`, `{# #}`, `${ }`, in comments too), up to the next key, on a new attribute whose text uses them, and on a task key written with a value on its line (flow style, anchor, alias or tag): update such attributes by hand. The SQL editor of the UI then gets the error and does not save the SQL; with `SL_SYNC_SQL_WITH_YAML=true`, a transform runs with the declared attributes, after a warning.
- **`transform --sync-preview` and `--sync-apply` read the columns of the SELECT on the connection of the task, from a dry run on BigQuery, with the temporary tables of the presql** (#1950): the sync ran `SELECT * FROM (<sql>) WHERE 1=0` on the default connection (`connectionRef`), not on the connection of the task, and without the presql. On BigQuery, the query ran, and a `DATETIME` column was written `timestamp`, the type of a `TIMESTAMP` column, a `BIGNUMERIC` column `decimal`, the type of a `NUMERIC` column, a repeated column lost its mode, and a `STRUCT` column its fields: the schema sync of the next run then failed to apply the attributes, descriptions included. The run-time sync of `SL_SYNC_SQL_WITH_YAML=true` goes through the same code.
  - The sync reads the columns on the connection of the task (`connectionRef` of the task, else `transformConnectionRef`, else `connectionRef`), as its runs do.
  - On BigQuery, the columns come from a dry run of the SELECT, which is free and reads no data, and get the types of `extract-bq-schema`: `datetime`, `bignumeric`, `numeric`, `time`, `binary`, `geography`, `interval`, `range_*`, `variant` for `JSON`, `array: true` for a repeated column, and the fields of a `STRUCT`, synced in turn. An attribute keeps its type when its column has the same BigQuery type, as a run creates it, its parameters aside, since a dry run gives none: `integer` and `long` both create an `INT64`, `decimal` and `numeric` a `NUMERIC`, and a type without a BigQuery mapping the column of a type of the same primitive type. A change of mode alone keeps the type of the attribute.
  - The temporary tables that the presql creates from a query (`CREATE [OR REPLACE] TEMP TABLE x AS SELECT ...`) are read as common table expressions of the SELECT, on every engine, when the SELECT reads them after `FROM` or `JOIN`, or after a comma of a FROM clause, directly or through another of them; the presql is still not run, since it may write. A table is not read that way when its name is qualified, when it has a column list or options, when the presql creates it more than once or changes it after (`INSERT`, `ALTER TABLE`...), or when the presql runs statements conditionally or dynamically (`IF`, `LOOP`, `BEGIN ... END`, `EXECUTE IMMEDIATE`...): the sync then fails as before, with the hint to pass an equivalent SELECT to `--query`. When one of these tables reads the table of the task, which does not exist yet, the sync fails, with a hint to run the task once or to pass `--query`.
  - On every engine, an attribute whose column is no longer a struct loses its fields, and the fields given to `--sync-apply`, by the SQL editor of the UI for example, are merged into those of the YAML by name, as the attributes are.
  - Not done: a column whose BigQuery type the client does not know is still written `string`, and the types are not read offline, without a connection, from the SQL (part 4 of #1950).
  - **Behaviour change**: on BigQuery, the next sync changes the attributes that do not create the column of the SELECT: `timestamp` becomes `datetime` for a `DATETIME` column, a repeated column gets `array: true`, and a `STRUCT` column gets the fields of the SELECT. A task whose default connection could run its SELECT, but not its own connection, now fails to sync.
- **The BigQuery `OVERWRITE_BY_PARTITION` strategy scans only the partitions it replaces** (#1979): its `DELETE` read the partitions to replace from the incoming rows, through a subquery, and BigQuery prunes partitions only on a constant filter: the `DELETE` scanned every partition of the table, at every run. A daily task that replaced one partition of a table kept 100 days was billed, or charged in slots, for the 100 partitions. The template now collects the incoming partitions into a script variable and deletes with `IN UNNEST(...)`, which BigQuery reads as a constant ([Query partitioned tables](https://docs.cloud.google.com/bigquery/docs/querying-partitioned-tables); [Update partitioned table data using DML](https://docs.cloud.google.com/bigquery/docs/using-dml-with-partitioned-tables) filters a `DELETE` with a variable in a transaction). This applies to the transforms and to the second step of the native loads declared with this strategy, and to the tables partitioned by ingestion time (`_PARTITIONTIME`, `_PARTITIONDATE`).
  - A variable holds 1 MB at most. More than 4,000 distinct values, the partitions that a job may modify, are finer than the partitions, such as the timestamps of a table partitioned by day: their `DELETE` keeps the subquery and scans every partition, as before.
  - The `DELETE` statements run only when incoming rows replace partitions, the NULL one included: a run no longer pays for a statement that deletes nothing.
  - A project that overrides `overwrite_by_partition.j2` keeps its own `DELETE`: to get the fix, collect the partitions into a variable as the template now does.
- **The audit row of a native DuckDB load counts the rows that the load accepts** (#1980): `countAccepted` and `count` were the change of the number of rows of the table during the load, which the rows that the write strategy replaces make smaller. Reloading a table of 3 rows with a file of 2 rows in `OVERWRITE` gave -1; reloading 2 rows of a date that held 14 rows in `OVERWRITE_BY_PARTITION` gave -12; an `UPSERT_BY_KEY` did not count the rows it updated. An expectation that checks `countAccepted` failed on a valid reload, while the same check passes on BigQuery.
  - A load in two steps (Parquet files, transformed or filtered attributes, write strategies other than `APPEND` and `OVERWRITE`...) now counts the rows that its second step reads, before its write, without the rows that the `filter` of the table drops, as a native BigQuery load counts them: the rows that an `UPSERT` updates are accepted rows. The expectations of #1976 already read these counts through `sl_accepted_count`.
  - A load in one step (`VARIANT` tables) counts the rows of the table after an `OVERWRITE`, and the rows added to it by an `APPEND`.
  - The rows that a load in two steps reads are counted once more, before the write.
- **A transform depends on the tables declared in `metadata/external`** (#1984): `dag-generate` looked for the tables that a task reads among the tasks and the tables of `metadata/load` only. A table that another project loads, declared in `metadata/external` to be read, was an unknown dependency: the DAG had no dataset for it, so its load never triggered the transform, and the DAG did not check its freshness.
  - Such a table is now a dependency on the dataset `<domain>.<table>`, the one that the load of the other project publishes, with the `schedule` and the `freshness` of its declaration, or of its domain. It is marked `"external": true` in the dependencies of the DAG. See the changes for the DAGs triggered by datasets in __Before upgrading__.
  - A task, then a table of `metadata/load`, of the same name comes first.
  - A DAG whose options set `run_dependencies_first: "true"` leaves these tables out, since it would load them.
  - A file of `metadata/external` that cannot be read leaves all these tables out, with a warning, instead of failing the command.
  - The lineage diagrams show these tables as tables, with their columns. A task keeps its own columns when `metadata/external` declares its table.
- **The `acl` of a JDBC table is applied, or its failure reported** (#1985): after their write, the loads and the transforms that write through JDBC ran the GRANT statements of the `acl` of their table in the syntax of Hive, Snowflake apart, and ignored their failures.
  - **DuckDB**, which has no GRANT statement, logged one error per grant at each load and at each `starlake test`: it now runs none, and logs one line per table.
  - **PostgreSQL** gets `TO name` for `user:` and `role:` grantees and `TO GROUP name` for `group:` ones, and **Redshift** `TO name`, `TO GROUP name` and `TO ROLE name`. A name that is not a plain identifier, such as `me@me.com`, is quoted.
  - A `role:` grantee lost its first letter (`role:readers` gave `TO ROLE eaders`), and a grantee without `user:`, `group:` or `role:` gave `TO ()`: it is now refused with an error that names the table and the grantee.
  - **Databricks** got its syntax only when Starlake ran in a Databricks runtime: a `jdbc:databricks:` connection and the statements that `dag-generate` writes for the Databricks orchestrator got the Hive one. They now get the Databricks syntax, where the type of a typed grantee is left out and a name that is not a plain identifier is backquoted (`user:me@me.com` gives ``TO `me@me.com` ``).
  - A GRANT that fails fails the task, and `SL_ACCESS_POLICIES_APPLY=false`, which had no effect there, turns the grants off. See __Before upgrading__.
- **`compare --commit1` / `--commit2` with an unknown commit fails**: the archive of the commit was piped to `tar`, whose status hid the error of `git`, so on macOS the comparison ran against an empty project. The command now fails with the error of `git`.

__Improvement__:
- **Orchestration templates move to starlake-airflow 0.6.21, starlake-dagster 0.5.11, starlake-orchestration 0.5.8 and starlake-snowflake 0.4.3** (from 0.6.20, 0.5.10, 0.5.7 and 0.4.2), and the bundled wheels with them:
  - load DAGs publish the freshness of their tables in their events, so a consumer checks a triggering dataset with its producer's freshness (starlake-ai/starlake-orchestration#166);
  - a delivery spread over several ticks (e.g. `0 6 1-3 * *`) is checked from the start of the declared data cycle, on Airflow, Dagster and Snowflake (starlake-ai/starlake-orchestration#167);
  - the run variables of the events accepted by the start check reach the transforms (starlake-ai/starlake-orchestration#168).
- **jsqlparser moves to 5.4.312, jsqltranspiler to 1.19 and starlake-jdbc to 0.11** (#2061): the three move together, as the pom of jsqltranspiler pins the jsqlparser it was built against and starlake-jdbc is built against both. With jsqltranspiler 1.19:
  - a task transpiled to DuckDB (under `starlake test`, or on a connection with a transpile dialect) runs the three-argument Snowflake `CONVERT_TIMEZONE(source_tz, target_tz, ts)` from the source zone to the target zone; it converted the other way (starlake-ai/jsqltranspiler#167);
  - the column lineage of a set operation sees, in each of its branches, the common table expressions written in front of it, and a recursive common table expression whose body is a set operation resolves (starlake-ai/jsqltranspiler#162).
- **`starlake site` builds a full documentation site**, as a single page that opens from the file system with no network access:
  - search over tables, tasks, columns, tags and SQL, a project tree and a database tree;
  - a lineage graph of the whole project, down to the column, with selectors (`+orders`, `orders+`, `2+orders+1`, `@orders`, `tag:`, `domain:`, `job:`, `dag:`, `kind:`, `engine:`), export to SVG or PNG;
  - Markdown descriptions and reusable doc blocks (`{% docs name %}` in `metadata/docs/*.md`, referenced with `{{ doc("name") }}`), with `__overview__` as the home page;
  - node pages with columns, keys, expectations, ACL and row level security, raw and compiled SQL, upstream and downstream nodes.
  - Without `--stats`, the site never connects to a warehouse: column lineage uses the declared tables only.
  - `--stats` adds `sl-stats.json`: row counts, sizes, last modification times and actual column types, compared with the declared ones, read from the metadata of BigQuery, Spark connections (Delta Lake, Iceberg) and JDBC connections with a `url` option (Snowflake needs the `url` form; PostgreSQL, Redshift, DuckDB and Snowflake have their own queries, other JDBC databases report column types only). Other connections show "stats not supported for this engine". No query counts rows: PostgreSQL, Redshift and DuckDB counts are estimates, and Delta Lake has no row count. A connection or a schema that fails does not stop the generation. `--statsTimeout` sets the time each connection gets (120 seconds by default).
  - `--serve` serves the site on `http://127.0.0.1:8080/`, `--port` changes the port.
- **The launchers print their settings on stderr**: `starlake.sh` and `starlake.cmd` write `- SL_ENV=...` (and `- JAVA_HOME=...`, `- SL_ROOT=...` when `SL_LOG_LEVEL` is set) to stderr, so stdout carries only the output of the command, for example a JSON report read by a script.
- **An expectation declared `failOnError` can prevent the write of its task** (#1976): under `expectations.failOnError: true`, such an expectation fails its load or its transform (#1936), but only once the rows are committed: an `OVERWRITE` has already replaced the previous content of the table, and an `APPEND` has added the rows that fail the check. The new `expectations.beforeCommit` setting (`SL_EXPECTATIONS_BEFORE_COMMIT`, `false` by default) runs these expectations inside the transaction of the write, after its statements and before its commit. They read the new content of the whole table, as before, and a failure rolls the write back: the task fails with the names of the expectations that failed, the table keeps its previous content, and the reports of the expectations are written to `audit.expectations`.
  - **JDBC transforms** (DuckDB, PostgreSQL, Snowflake...): the expectations run on the connection of the write, after its `postsql` statements, when a rollback can undo the write. The new `implicitCommits` key of each `jdbcEngines` entry lists the statements that commit on their own: `TRUNCATE` and the DDL statements on MySQL, MariaDB and H2, `TRUNCATE` on Redshift, the DDL statements on Snowflake, and the procedure calls where they can commit; none on PostgreSQL and DuckDB. Starlake reads the statements of the write with the quote and comment rules of its engine. When one of them commits on its own, the expectations run after the write, with a warning, as they do on an engine without this key: an `OVERWRITE` on MySQL or Redshift would otherwise leave its table empty. Before the first statement that stays in the transaction, a temporary table may be created, as in the Snowflake `OVERWRITE_BY_PARTITION` template, and, on a first run, the new table, with a `CREATE TABLE` and the `ALTER TABLE ... ADD` statements that complete it: a failed check then drops it. On an engine whose statements may commit on their own, the SQL that the project writes is not analysed: a task with `presql` or `postsql` statements, or with `parseSQL: false`, runs its expectations after the write, with a warning. On PostgreSQL and DuckDB, this SQL is read for the statements that end the transaction: a `COMMIT` in the `postsql` sends the expectations after the write, and a failed check drops the table that Starlake creates empty for the `presql` of a first run. The expectations also run after the write on an Arrow Flight SQL connection or a Quack attachment, which commit each statement on the server, and on a MySQL or MariaDB table whose storage engine has no transactions (MyISAM...). A connection to a `jdbc:postgresql:` URL may reach another engine. Redshift is recognized from the URL or from its version, and a version that cannot be read counts as Redshift's, with a warning. CockroachDB, YugabyteDB and CrateDB are recognized from their version, and get the `implicitCommits` declared under their name, if any. The error says when the `presql` statements, or the `ALTER` statements that align the schema of the table, stay committed: on DuckDB, which runs them before the transaction, when a `COMMIT` of the `presql` commits them, or when a statement of the write commits the `ALTER` statements.
  - **BigQuery transforms**: the script of the write checks them before its `COMMIT TRANSACTION`. The `OVERWRITE` and `OVERWRITE_BY_PARTITION` templates render the new `expectationsBeforeCommit` variable there, and the statements of the other templates run in a transaction that ends with the check: their SELECT then reads the materialized views as logical views, as in any BigQuery transaction. On the first run, whose `CREATE TABLE` cannot run in a transaction, a failure drops the new table. The `presql` statements run before the transaction and the `postsql` ones after its commit: the check does not see what they change. A rollback or a drop that fails is told in the error of the task. A dry run checks nothing.
  - **Native loads in two steps** (BigQuery, DuckDB, Snowflake): their second step checks them before its commit. A BigQuery or Snowflake table with such expectations now always loads in two steps, except a Snowflake table whose `COPY` purges the files of a Snowflake stage (`PURGE = TRUE`): a rolled-back write would lose their rows, so its expectations run after the write, with a warning. The files of a local or remote path are not concerned: the purge removes only their copies in a temporary stage. A load that fails this way and whose write is rolled back entirely has written no row: its files go back to the stage area, as for a load that fails before writing (#1934). Otherwise, as on DuckDB with `presql`, they stay in the ingesting area.
  - **The counters of a load**: the expectations of every load can read `sl_input_count`, `sl_accepted_count` and `sl_rejected_count`, -1 when the loader does not count them, before the commit and once the load is audited. A check that fails when every line of the files is rejected becomes `SELECT CASE WHEN {{ sl_rejected_count }} > 0 AND {{ sl_accepted_count }} = 0 THEN 1 ELSE 0 END`. The native DuckDB loader counts the rows that its second step reads, which its audit row does not; `starlake test` gives -1.
  - **A query that fails** fails its expectation, with its error in the report, and rolls the write back. On JDBC engines that abort the transaction on an error, DuckDB and PostgreSQL among them, the next expectations are reported as not run. An expectation checked before the commit must return a single value: on BigQuery, a query that returns several rows now fails, where the check after the write read its first row.
  - **Still after the write**: the expectations declared `failOnError: false`, which do not run when the write is rolled back, and those of JDBC writes that a rollback cannot undo, Snowflake loads that purge the files of their stage, Spark writes, native DuckDB loads in one step (`VARIANT` tables), sharded BigQuery tables, BigQuery views and materialized views, BigQuery tasks with `parseSQL: false`, and transforms run in test mode.
  - A project that overrides the BigQuery `overwrite.j2` or `overwrite_by_partition.j2` template must render `expectationsBeforeCommit` in its transaction, before its `COMMIT TRANSACTION`: otherwise, the expectations run after the write, with a warning.
- **Native DuckDB load of Parquet files** (#1952): with `loader: native`, a `PARQUET` table on DuckDB was loaded by Spark, which does not read the Parquet `TIME` type. A `TIME` column as BigQuery exports it (`TIME(isAdjustedToUTC = true, unit = MICROS)`) failed the load, in `starlake load` and `starlake test`, with `Illegal Parquet type: INT64 (TIME(MICROS,true))`. Parquet files are now loaded by the native DuckDB loader, like `DSV`, `JSON` and `JSON_FLAT`, with `read_parquet`, so that the types DuckDB reads, `TIME` among them, load and can be tested with the files the source produces.
  - As Spark, the loader reads the columns of the attributes by name: the other columns of the files are dropped, and an attribute that a file does not hold has no value. A file that holds none of them fails the load, even when it is empty, where Spark checked the files together.
  - It rejects the rows as Spark does: a row with a value that does not convert to the type of its column, or with no value for a required attribute, is rejected, and counted as such in the audit. With `emptyIsNull`, an empty string is no value. The first `audit.maxErrors` rejected rows are written to the audit `rejected` table, with error lines worded as those of Spark and, with `rejectWithValue`, the row, and all of them, with `sinkReplayToFile`, to Parquet replay files, one for each file that has some. `rejectAllOnError` and `rejectMaxRecords` apply over the files of the load: when they fail it, no row is loaded. A binary attribute that a file holds as text is decoded from the encoding of its type (`base64` or `hex`), as Spark decodes it. The native `DSV` and `JSON` loads on DuckDB still reject no row.
  - **Behaviour change**: DuckDB loads these tables instead of Spark. Their scripts, transforms, SQL privacy and filter now run as DuckDB SQL: expressions written in Spark SQL may have to be rewritten. Each value is converted with the rules of DuckDB, without the patterns of the types: a `TIME WITH TIME ZONE` loads into a `time` attribute, a string `31/12/2024` is rejected by a `date` attribute whose pattern reads it, a `DOUBLE` is rounded into a `long`, and a string type with a regular expression rejects no value. Set `loader: spark` on a table to keep loading it with Spark.
  - A table keeps loading with Spark, with a warning, when it has Spark read options (`options`), a struct, variant or array attribute, which the tables of the native DuckDB loader cannot hold, or a `default` or `trim`, which no native loader applies. Such a table still fails on a `TIME` column, which Spark does not read.
  - The second step of the native DuckDB loads quotes the names of the columns, so that an attribute named like a keyword (`order`, `group`) loads on a connection with `quoteIdentifiers: "true"`, whose tables of the first step quote them too, and the SQL of the load escapes a quote in the path of a file. This applies to `DSV` and `JSON` files too.
- **`transform --sync-apply` writes the descriptions that the columns of a task inherit through their column lineage** (#1948): a column that copies a described column, as it is, renamed or cast (`CAST`, `SAFE_CAST`, `::`), gets its description in the YAML of the task, next to its type, when it has none. The schema sync of the runs then applies it, as any description written by hand.
  - The description comes from the attributes of the load or external table that the column copies, or from those of the tasks that write the table (the columns of their SELECT, and the attributes that they declare besides, such as the validity columns of SCD2), which inherit in turn when they declare none: with `fact.amount <- dim.total <- sales.orders.amount`, the description of `sales.orders.amount` reaches `fact.amount` when the YAML of `dim` has none for `total`. Everything is read from the YAML and SQL files of the project, with its own table names (not those of `refs`), never from the warehouse.
  - The columns are followed through common table expressions, subqueries, joins, column lists, `*` (with its `EXCEPT` and `REPLACE` columns) and set operations: a column of a `UNION` inherits when every branch copies a column and they all have the same description, a column of an `EXCEPT` from its first branch. A computed column, an element of an array or a map, a name given to several columns, a column of a table that is not known or of an ambiguous one inherits nothing, and a cycle stops the resolution. A table written by several tasks gives a description when they all give the same.
  - The temporary tables of the presql that the SELECT reads are followed as common table expressions (#1950). The branch of a `UNION` that reads the table of the task itself, as a temporary table that reads its previous state, is left aside unless it copies another column: in `SELECT ... FROM previous UNION ALL SELECT ... FROM source`, the columns inherit from the source.
  - `--refresh-inherited-descriptions` replaces the description of every column that inherits one with the current one, a description written in the task included, and reads through the descriptions that the upstream tasks copied before: it picks up a description corrected upstream. It needs `--sync-apply` or `--sync-preview`.
  - `--sync-preview` shows the inherited descriptions, written or not, and the attributes left without a description. A description that contains Jinja or a variable is not written, since the YAML update refuses it (#1953): the preview lists it, and `--sync-apply` logs it. When the SELECT cannot be parsed, the sync goes on without inherited descriptions, with a `WARN`. When only inherited descriptions would change and the YAML of the task cannot be updated (Jinja in its attributes, a task declared in a `_config.sl.yml`), the sync leaves it as it is, with a `WARN`.
  - Only `transform --sync-preview` and `--sync-apply` inherit descriptions: not the sync of a run (`SL_SYNC_SQL_WITH_YAML`), nor, for now, the sync of the UI and the API, nor `validate`, nor a task whose SQL is not parsed (`parseSQL: false`) or a Python task. The fields of a struct inherit nothing.
  - Not done: the descriptions are read as the project loads them, Jinja rendered, so a description written with Jinja is copied with its value in the current environment; and the database or project of a table name is not compared, so `other_project.sales.orders` reads the descriptions of the project's `sales.orders`.
- **A domain or a table chooses whether the files it loads are archived** (#1986): after a successful load, the files were moved to the archive area or deleted for the whole application only (`archive`, `SL_ARCHIVE`). The new `archive` key of the `metadata` of a domain (`_config.sl.yml`) or of a table archives them (`true`) or deletes them (`false`), the table over its domain and both over the setting of the application, which stays the default. A domain that archives what it receives can now also load files that must not be kept, such as exports that carry personal data, without an `SL_ARCHIVE` set on the DAG and on every manual load of these tables.
  - Only the files of a successful load are concerned: a failed load still gives its files back to the stage area, or leaves them in the ingesting area (#1934), and a load in test mode keeps them.
  - Only the files are concerned: the rows that `SL_ARCHIVE_TABLE` copies into the archive table of the domain, and the rejected lines that `SL_SINK_REPLAY_TO_FILE` writes to the replay area, are still kept.
- **`starlake impact` reports what a change of the project touches**: it compares two versions of the project and lists what changed and what it impacts downstream.
  - The two sides: by default, the merge-base of `--base` with the current project directory, uncommitted edits included; `--head` compares with a commit instead, and `--path1` / `--path2` compare two directories.
  - The report lists the load tables and transforms that changed, as `BREAKING`, `NON_BREAKING`, `ADDED` or `METADATA`, then the downstream tasks they impact, column by column through the column lineage of their SQL, with the consumers likely to fail. What it cannot trace (python tasks, SQL that does not parse, DAG, type or connection files, fields it does not classify) is listed as such.
  - It runs offline and read-only: no connection is opened, nothing is executed, and the project is left untouched.
  - The report is written as text, JSON, Markdown or HTML (`--format`), to stdout or to a file (`--output`); `--template` replaces the HTML template.
  - Exit codes: 0 when the report is written, 1 when `--fail-on breaking` or `--fail-on non-breaking` matches a change of the report, 2 on a usage, git or project loading error.
  - In CI, write the report with `--output` rather than reading stdout, where the launcher may print too.
- **`starlake transform --impacted --base <ref>` runs what a change impacts**: the tasks that `starlake impact` finds for the changes since `<ref>` run in one JVM, upstream tasks first, with `--parallelism`, `--options` and `--scheduledDate` as for `--name`.
  - A task runs once, as scheduled: an `OVERWRITE` task is rebuilt, an incremental one only rewrites its current slice, and the plan notes "history not rebuilt" for it.
  - A changed load table is not loaded again: the plan says "reload required", and the tasks reached only through it are not run ("blocked").
  - Deleted tasks and metadata-only changes are listed, not run. A task whose SQL is not analyzed runs when a task change may reach it. Python tasks run when a task change is breaking; when only load table changes are breaking, they wait for the reload of those load tables (blocked).
  - `starlake impact --format plan` prints the same plan without running anything, and the JSON report has it under `rebuild`.
  - With `SL_DATA_BRANCH` set, the tasks write to the data branch only.

# 1.9.1:
__Breaking change__:
- **`starlake.sh` and `starlake.cmd` stop a command on a JDK that cannot run it**, with an error that names the JDK and the version it needs, instead of a warning followed by a stack trace: below Java 25 from 1.9, Java 24 and newer up to 1.8. The command exits with 1 and starts no JVM.
  - **Upgrade note**: set `SL_SKIP_JDK_CHECK=1` to only warn and run the command anyway. A JDK without a `release` file is still not checked.

__Improvement__:
- **`serve`, and `SL_RUN_MODE=main` without an AppCDS archive, no longer print `WARNING: package sun.security.action not in java.base` on JDK 24 and newer**: the launchers opened a package that JDK 24 removed. They still open it on JDK 17 to 23, which 1.8 runs on.
  - Commands run through `spark-submit`, the default, still print it: Spark 4.3 opens that package itself. So does `SL_RUN_MODE=main` with an archive, which reuses the flags of `spark-submit`.

__Bug fix__:
- **The `sales_kpi` transforms of the `duckdb` sample run on DuckDB**: `byseller_kpi` was written in BigQuery syntax, and both tasks called `CURRENT_TIMESTAMP()`, which DuckDB does not have. The `byseller_kpi0` test no longer compares a timestamp that changes on every run.

# 1.9.0:
__Breaking change__:
- **Starflow 1.9 runs on Spark 4.3.0 and requires Java 25**. `setup.sh` and `setup.ps1` install JDK 25 when the one they find is older.
- **`lineage`, `table-dependencies` and `acl-dependencies` no longer take `--svg` or `--png`**, and Starflow no longer needs GraphViz: the UI draws these diagrams from the JSON output. `--json` and the DOT output are unchanged.
  - **Upgrade note**: to keep rendering images, render the DOT output with GraphViz yourself, for example `starlake lineage --viz --output lineage.dot && dot -Tsvg lineage.dot -o lineage.svg`.

# 1.8.18:
__Improvement__:
- **`transform --parallelism N` no longer fails on DuckDB, and gains from running tasks at the same time**: every connection ran all the `preActions`, whose `CREATE OR REPLACE SECRET` conflicted between tasks (`Catalog write-write conflict`), and each conflict cost a second of waiting before one retry.
  - The connections of a pooled DuckDB database share one instance. `ATTACH`, `DETACH`, `LOAD`, `INSTALL` and `CREATE` or `DROP SECRET` now run once per instance, and the other connections wait until it is ready. A variable that the `preActions` set and then reset, and that nothing else on each connection reads, runs once too. The rest, such as `USE`, still runs on each connection.
  - **Upgrade note**: a long-running process, such as the API server, no longer picks up a secret changed in a file until the pooled instance is replaced.
- **The macro files are read once per schema handler**, instead of several times per task. A reloaded schema handler reads them again.
- **The Docker image now ships the AppCDS archive**, which containers could not build for lack of write access to `/app`. It starts a JVM about 0.6s faster.
- **The AppCDS archive is trained on a `transform` that runs one task on Spark and one on DuckDB**, instead of on `validate`, so that it holds the classes of a DuckDB transform. It falls back on `validate` when that fails. The archive goes from about 177 MB to about 57 MB.
- **A `transform` on DuckDB loads the native library of the driver in the background**, while it reads the metadata, which saves about 0.25s on the first connection.

# 1.8.17:
__Bug fix__:
- **`bq-info` no longer crashes when a table or a dataset is deleted while it scans the project**: it failed with a `NullPointerException` or a 404. What is deleted during the scan is now left out. A refused access still fails the command.

# 1.8.16:
__New feature__:
- **`starlake.cmd` now does what `starlake.sh` does on Windows, and starts faster**: it builds an AppCDS class archive during `install`, `reinstall` and `upgrade`, and uses it when `SPARK_MASTER_URL` is `local*`. Measured on GitHub Windows runners, on JDK 17 and 21: `validate` from 12-14s to 7-10s.
  - As with `starlake.sh`: when the jars or the JDK no longer match the archive, the next command starts a rebuild in the background and does not wait for it. Set `SL_APPCDS=false` to turn it off, or run `starlake.cmd appcds-build` to rebuild it.
  - It also uses the C1 compiler for a `transform` on a JDBC connection (`SL_JDBC_C1=false` turns it off), and `SL_RUN_MODE=main` runs the JVM of `spark-submit` without `spark-submit`, with the same classpath and flags.
  - It warns on JDK 24 and newer, which cannot run Starflow. The options in `SPARK_DRIVER_OPTIONS` now come after the flags of the launcher, so yours win.
- **`transform --parallelism N` runs tasks at the same time**, on DuckDB, JDBC and BigQuery connections only, with several names, `--tags` or `--recursive`. A task still waits for the tasks it reads, what reads a failed task is skipped, and the summary lists the tasks in the same order as a serial run. Without the flag, the default is `maxParTask` (`SL_MAX_PAR_TASK`), which is 1, so tasks stay serial.
  - **Upgrade note**: a project that sets `SL_MAX_PAR_TASK` above 1, for the BigQuery native loader, now also runs its multi task `transform` commands in parallel. Add `--parallelism 1` to keep them serial.
  - A task listed twice runs its second time once everything listed before it has finished.
  - What gains the most is many tasks waiting on a remote warehouse. A chain of tasks gains nothing, as each one waits for the previous one.
  - A python task using Spark must be the first task to use Spark in its JVM, with or without this flag: it creates the SparkContext of the JVM, and fails with `Only one SparkContext should be running` if there is already one. Run such tasks with a `transform` command of their own.
  - Spark connections are not supported, as their tasks change settings shared by the whole JVM. The flag does not refuse them: keep a project using them at `--parallelism 1`, or `SL_MAX_PAR_TASK` at 1.

__Bug fix__:
- **`starlake.sh` no longer prints the password of a proxy**: `HTTP_PROXY` and `HTTPS_PROXY` were printed in full at the start of every command, and so were the proxy URL that cannot be parsed, the proxy of a download with `SL_INSECURE`, and the JVM flags when an AppCDS training failed. The password still reaches the JVM, as `-Dhttp.proxyPassword`.
  - **Rotate a proxy password that a shared log may hold.** A background rebuild of the AppCDS archive also wrote it to `.appcds/build.log` in the install directory: the next rebuild replaces that file, or delete it.
- **`setup.sh` no longer writes the password of a proxy into the launcher it installs**: with a proxy and `SL_INSECURE`, its first download message went into the `starlake` file, on line 1, in place of the `#!` line. The launcher still ran through the shell, printing `Downloading: command not found`. It also printed the password when it downloaded a JDK.
  - **An install made that way keeps it**: `starlake upgrade` does not replace that file. Remove line 1 of `starlake` in the install directory, and rotate the password.
- **Access tokens and other credentials no longer reach the logs**: `transform` logged its access token at info level, and the BigQuery jobs at debug level. Connection options only masked keys containing `password`, so `sl_access_token` and the `token` of a QoD connection were printed by what looked redacted, and an error on a connection without a driver printed them all. At debug level, loading `application.sl.yml` or `application.conf` also printed its whole content, which is no longer logged.
  - All the command configs now mask their credentials, including the ones added later. Keys containing `pass`, `token`, `access`, `aes`, `secret`, `private` or `credential` are masked, which can hide a harmless option in a log.
  - **Rotate any token that a shared log may hold**: logs written before this version keep it.
- **Reading YAML files no longer changes the default locale of the JVM**: each file read swapped the locale to get validation messages in English, then restored it. Two reads at the same time could leave the JVM on the empty locale for the rest of the run, which broke what depends on it, such as the creation of a Derby metastore. The locale is now given to the validator.
- **Running transforms in the same JVM at the same time is safer** (#1785). Tasks still run one at a time by default: this prepares for running them in parallel.
  - A Spark task writing to files or a table through a dataframe could write the rows of another task, without any error, because they shared a temp view name. Each task now has its own.
  - Reloading tasks of a job from several threads could lose or duplicate tasks, and a task was missing for other threads while it reloaded.
  - `SL_THIS` keeps its name, since python scripts and pre and post SQL refer to it, so python tasks and the Spark pre and post SQL of loads now run one at a time.
  - `CREATE SCHEMA IF NOT EXISTS` failed with a write-write conflict on DuckDB when two tasks created the same schema.
- **A BigQuery transform task creates its table with the partition expiration of its sink** (#1883): `sink.days` was ignored when a task running natively on BigQuery created its table, through the `create.j2` template. The table was partitioned, but its partitions never expired, whereas a load sets the expiration on the table it creates. The `CREATE TABLE` statement now carries `OPTIONS (partition_expiration_days = <days>)` when the sink of the task, possibly inherited from the `_config.sl.yml` of its folder, declares a partition and a positive `days`. A `days` of 0 or less sets no expiration, nor does a partitioning by integer range (`RANGE_BUCKET`), which BigQuery does not expire.
  - **Data**: BigQuery drops the partitions older than `days` as soon as the table is created, so a task that loads history into a new table keeps only the partitions of the last `days` days, as a load does.
  - As for a load, the expiration is set at creation only. The tables that earlier versions created keep no expiration: run `ALTER TABLE <table> SET OPTIONS (partition_expiration_days = <days>)` once.
  - A project that overrides `bigquery/create.j2` must add the option to its own template, from the `sinkDays` variable, after the `CLUSTER BY` clause.
  - A load computed a wrong expiration for a `days` beyond 24855 (68 years), which overflowed.
- **The first run of an SCD2 task creates its table when the SELECT returns a validity column** (#1884): when the table of a task does not exist, the `create.j2` template creates it from the SELECT, then added `startTs` and `endTs` with an `ALTER TABLE`, which failed when the SELECT already returned one of them, so every run failed. The template now adds only the validity columns that the SELECT does not return, matched on their name whatever its case, and with `ADD COLUMN IF NOT EXISTS` on BigQuery, DuckDB, PostgreSQL, Snowflake and Trino, so that a SELECT whose columns Starlake cannot list (`SELECT *` on BigQuery, for example) works there too.
  - The built-in `scd2.j2` templates inserted such a column twice on the next runs. They now insert it once, with the time of the run, as a column that the SELECT does not return: the values that the SELECT returns for it are kept on the first run only. A validity column that is also the `timestamp` or a key of the strategy is inserted from the SELECT, as before. A project template that calls the `renderColumnsWithoutScd2` macro is not affected: the built-in templates pass it the new `tableColumnNamesWithoutValidity` variable.
  - A validity column that the SELECT returns keeps the type of the SELECT: return the type that the task gives the column (#1885).
  - On Spark and on the JDBC engines, the schema of the table gets each validity column that it lacks, whatever the case of its name: on Spark, the end column was missing when the SELECT returned the start one.

__Improvement__:
- **Installing Spark no longer takes about 20 minutes**: 4.1.3 is no longer on the CDN of Apache, so the installer got its 570 MB from `archive.apache.org`, at under 1 MB/s. Measured after this change: 22 seconds, including the checksum and the extraction. It now comes from a copy in our GitHub releases, and from Apache for a version that we did not publish, set through `SPARK_VERSION`.
  - The tarball is now checked against the SHA-512 of Apache, wherever it comes from. A `SPARK_VERSION` without a pinned checksum is not checked, as before.
  - **Network rules**: a network allowing `archive.apache.org` must also allow GitHub, as for the Starflow jar. A connection that fails on GitHub stops the installation instead of trying Apache: only an HTTP error answer falls back.
- **The SCD2 validity columns take the type that the task declares or names** (#1885): `startTs` and `endTs` were always `TIMESTAMP` columns, and the built-in templates wrote `CURRENT_TIMESTAMP` into them. The type of each column now comes from, in this order:
  - the attribute that declares the column, matched on its name in the table whatever its case, when its type is a date or a timestamp type of the project: the attribute of the task, or of the table for a load;
  - the new `startTsType` and `endTsType` properties of the write strategy, which name a type of the project (`metadata/types`);
  - `TIMESTAMP`, as before.

  A column whose type is a `date` is created as `DATE` on every engine and in the BigQuery and Spark schemas; other types give `TIMESTAMP` (`DATETIME2` with the SQL Server templates), whatever their `ddlMapping`. The built-in `scd2.j2` templates write the date of the run into a `DATE` column (`CAST(CURRENT_TIMESTAMP AS DATE)`), in the time zone of the engine (UTC on BigQuery, the session one elsewhere). Versions opened and closed on the same day then share their date. The SQL of the other tasks is unchanged. The templates receive the column types as `strategyStartTsType` and `strategyEndTsType`: a project that overrides `create.j2` or `scd2.j2` must use them, and the `scd2Now` macro, to get these types.
  - `validate` reports, as errors, a property that names no type of the project, a property that names a type that is neither a date nor a timestamp, and a property that contradicts the declared type; as a warning, a column declared with another type, which is then ignored.
  - **Behaviour change**: the type of an existing column does not change. A table that an earlier version created with `TIMESTAMP` validity columns keeps them, while the templates now write dates into them when the task gives them a `date` type: engines that convert a date into a timestamp store midnight, while BigQuery, whose conversion rules coerce a `DATE` into a `DATETIME` but not into a `TIMESTAMP`, refuses them. Change the type of the columns, or declare them as `timestamp`.
- **A transform reports that it could not write its audit row** (#1910): it succeeded and exited with 0 when the audit table could not be written, leaving no trace of the run in it, while it reported a failure, and skipped what reads the task, when the audit connection could not be opened. In both cases the command now exits with 1, its summary shows `AUDIT LOST` with the reason, and what reads the task still runs, as its table is written. Loads already failed in these cases.
  - **Upgrade note**: a project whose audit table is broken without anyone knowing now sees its `transform` commands fail. An orchestrator retrying them runs the tasks again, so a task appending to its table adds its rows twice: repair the audit table before retrying.
- **A task no longer reads the `SL_THIS` left by an earlier task** (#1909): a python script that registers no view, because it does not use Spark, got the view of an earlier task of the JVM, whose rows were written to its table. The pre and post SQL of a Spark load on a table that does not exist yet read the view of an earlier load: they now fail on `SL_THIS`.
- **`starlake.cmd` works with a proxy on Windows**: with `HTTP_PROXY` or `HTTPS_PROXY` set, it stopped before doing anything, on `{ was unexpected at this time`. Its flags would have been lost anyway, and a `%` or a `&` in a password was read as batch syntax. It also printed the URL with its password, which it no longer does: rotate a password that a shared log may hold.
- **A failed `starlake.cmd` command reports its failure on Windows**: every command exited with 0, whatever happened, so that an orchestrator or a script saw a failed job as a success. It now exits with the code of the command.
  - **Upgrade note**: a Windows job that was failing unnoticed now fails, and an orchestrator may retry it: check that its tasks can run twice before relying on retries.

# 1.8.15:
__New feature__:
- **Several transforms in one JVM**: `transform --name a.b,a.c` and `transform --tags x` run a set of tasks in a single process. Upstream tasks run first, whatever the order of the list. A task runs as many times as it is listed, so `--name a.b,a.b` runs it twice, and once when it is only read by other tasks. Measured with ten chained DuckDB tasks, without AppCDS: 22s for ten `transform` commands, 2.8s for one command with the ten names.
  - Adding `--recursive` also runs what the listed or tagged tasks read. Without it, a task that is neither listed nor tagged does not run.
  - The command ends with one line per task: succeeded, failed, or skipped because a task it reads failed. It exits with 1 when a task failed. A skipped task does not stop the tasks on other branches.
  - An unknown name, or a tag no task has, fails before anything runs.
  - `--compile`, `--sync-apply`, `--sync-preview`, `--format`, `--dry-run`, `--interactive` and `--query` apply to one task, and are refused with several names or with `--tags`.
  - `--tags` could not be used before: `--name` was mandatory, and refused along with `--tags`.
  - Tasks run one at a time, because the transform paths are not safe to run concurrently in one JVM (#1785).

__Bug fix__:
- **`transform` no longer writes when it is asked not to**:
  - `--dry-run` is refused on engines other than BigQuery. They ignored it and wrote the table.
  - `--recursive` refuses `--dry-run`, `--interactive` and `--query`. They were dropped: the tasks ran with their stored SQL and wrote their tables, and no rows came back.
  - **Upgrade note**: these commands now exit with 1. Remove `--recursive` to preview one task or run another query on it.
- **`transform --recursive` reports the failures of its tasks**: a task whose upstream failed still ran and the command exited with 0, and when a sibling failed first the command stopped on `Should never happen` instead of the error of the task. A task behind a failure is now skipped, and the command exits with 1 and reports the error.

# 1.8.14:
__Bug fix__:
- **`install` and `upgrade` work behind a proxy without `SL_VERSION`**: the lookup of the latest release ignored `https_proxy`, timed out, and the installer then tried to download `releases/download/vnull`. It now uses the same proxy, credentials and `SL_INSECURE` settings as the downloads, and if the lookup still fails, the installer stops with an error asking for `SL_VERSION`.
- **The write strategy templates receive the `sink.options` of BigQuery and JDBC tasks** (#1877): the `sinkOptions` variable, which a template of the project can read to take parameters from the task, was never set on BigQuery and JDBC connections (DuckDB, PostgreSQL, Snowflake, ...): their sinks had no options, so those of the task were dropped without a warning. They now carry the options of the `sink` of the task. The options of the connection (URL, credentials), which the other sinks fall back to when the task declares none, are never passed. The built-in templates do not render them: they are not table options of the engine, and `sinkTableOptionsClause` stays empty for these sinks (Databricks over JDBC, for example, runs the Spark templates). `xls2ymljob` keeps them in the tasks it writes for these sinks.
- **The schema sync of a BigQuery SCD2 task uses the validity columns of its strategy** (#1878): before it runs an SCD2 task with typed attributes, Starlake added the global `scd2StartTimestamp` and `scd2EndTimestamp` columns (`sl_start_ts` and `sl_end_ts` by default) to its table when the first one was missing, even when the strategy names its own (`startTs`, `endTs`), which the SCD2 template writes. The table now gets the columns of the strategy, each one only when it lacks it, as on the JDBC engines. The global columns that earlier runs added stay in the table, empty: drop them when nothing uses them.
- **BigQuery `OVERWRITE_BY_PARTITION` restores the partition filter of the table** (#1880): the template turned `require_partition_filter` off before its transaction, and on again after the commit only when the sink declared `requirePartitionFilter: true`. A failed run, or a table whose filter was set outside Starlake, was left without it, so that the queries on the table could scan all its partitions. Starlake now reads the option of the table before the run, and the template turns it off only when it is on, then on again after the run, failed or not. A failed run still fails with its own error, which Starlake retries as before; a retry keeps the state read before the first attempt.
  - A sink that declares `requirePartitionFilter` sets the option after a successful run, as before: `true` turns it on, `false` leaves it off.
  - The statements run in a BigQuery scripting block (`BEGIN ... EXCEPTION WHEN ERROR THEN ... END`).
  - Limits: a job cancelled or timed out while the filter is off leaves it off, and the next runs, which read the table, do not turn it on again, unless the sink declares `requirePartitionFilter: true`. Two runs on the same table at the same time can turn the filter on while the other one deletes, which then fails, as with a declared filter before.
- **The expectation macros that `bootstrap` ships follow the rule of the expectations** (#1879): an expectation passes when its query returns one row holding `0`. In the macros that `bootstrap` copies into new projects (`metadata/expectations/`):
  - `expect_column_values_to_be_in_set`, `expect_column_values_to_not_be_in_set`, `expect_column_pair_values_to_be_in_set` and `expect_column_values_to_be_between` returned `0` when their rule was broken, and `1` when it held. They now return the number of offending rows. So does `expect_column_value_z_scores_to_be_less_than`, which passed as soon as one value was below the threshold; it now compares the absolute value of the z-scores, unless `double_sided` is `False`.
  - `expect_column_values_to_match_regex_list`, `expect_column_values_to_not_match_regex`, `expect_column_values_to_not_match_regex_list` and `unexpected_rows_expectation` returned the offending rows, so they failed on valid data. They now return their number.
  - Five macros were defined in several files, where the file read last won. Each one is now defined once, in `Validity.j2`:
    - `expect_column_values_to_be_in_set` no longer counts `NULL` values as offending;
    - `expect_column_pair_values_to_be_in_set` quotes the strings of its pairs, writes `None` as `NULL` and the other values as they are, compares them as `IS NOT DISTINCT FROM` does, and does not count the rows whose two values are `NULL`, as Great Expectations does;
    - `expect_column_most_common_value_to_be_in_set` now fails, unless `ties_okay` is set, when a value outside the set is as common as the most common one in it.
  - The regular expression macros use the `regexp_matches` function of DuckDB, the engine of the bootstrapped projects, and run on DuckDB only: `expect_column_values_to_match_regex` mixed `REGEXP` and `REGEXP_LIKE`, which DuckDB rejects. On another engine, replace the function with its own. The `mostly` of `expect_column_values_to_match_regex` is now a fraction, as in the other macros, and a value above 1 is still read as a percentage: a `mostly` of 1 now requires every value to match. It no longer counts `NULL` values, so that an empty or all-`NULL` column passes.
  - `expect_column_stdev_to_be_between` and `expect_column_value_z_scores_to_be_less_than` failed on DuckDB, which refuses an aggregate mixed with plain columns: they use `STDDEV_SAMP`.
  - The expectation handlers now read a result of any integral type, such as the `BIGINT` of a `COUNT(*)`, which the Spark one counted as a failure. A `NULL`, a fraction or a value that is not a number fails on every engine: the JDBC handlers read a `NULL` as `0`, a success, and truncated a fraction. A result beyond the range of an integer stays a failure, instead of wrapping around, possibly to `0`.
  - **Upgrade note**: the existing projects keep their copy of the macros. Copy the new ones from a project created by `bootstrap`.

- **Privacy is applied again when loading files**: the privacy levels that are not SQL (`HIDE`, `HIDE10X`, `APPROXLONG20`, `MD5`, `SHA1`, `SHA256`, `SHA512`, `INITIALS` and those declared in `privacy.options`) were checked against the attribute type but never applied, so these columns were loaded in clear text by every Spark load, whatever the format, since 1.5.16. The privacy is now applied to the input value of each attribute, after `trim` and `default` (including the default of a missing column), for nested fields, array elements and `variant` attributes too (stored as a JSON string), and its output is converted to the attribute type. SQL privacy (`privacy: "SQL: ..."`) is unchanged.
  - A row is rejected when the privacy engine fails on its value, when its output cannot be converted to the attribute type (typed JSON or Parquet input included), or when the output is null for a required attribute; `AcceptAllValidator` still accepts every row. An empty output, such as `HIDE`, is null for a non-string attribute. A failing engine used to make the whole load fail with a `NullPointerException`. `INITIALS` no longer fails on a value starting with spaces.
  - The native loaders (`loader: native`) only apply SQL privacy. A table with a non-SQL privacy is now loaded with Spark, with a `WARN` naming the attributes, instead of natively with clear values. Its scripts, SQL privacy and filter then run as Spark SQL, so expressions written in the dialect of the datawarehouse may have to be rewritten, and the load needs a Spark runtime that can write to the sink. The Snowflake orchestrator templates of `dag-generate`, which run the native SQL, refuse such a table with an explicit error: use a SQL privacy there.
  - The schema `filter` (except the filter of POSITION files, applied to their raw lines), scripted attributes, SQL privacy and expectations now see the transformed values.
  - **Upgrade note**: the tables loaded since 1.5.16 with a non-SQL privacy contain clear values. Reload them or transform the existing rows, then remove the clear values that remain elsewhere: time travel and table history (Delta, Iceberg, BigQuery), rejected and audit tables, downstream tables and exports. Until then, new rows are masked and old rows are not, so a merge key (`UPSERT_BY_KEY`, `SCD2`) or a join on such a column no longer matches the old rows.
  - Known limitations: the privacy of a scripted attribute is not applied (write it in the script); rejected records keep their input values; custom privacy engines do not receive the other columns of the row; typed input is transformed in its Spark string form (for example a timestamp in the session time zone).
- **`OVERWRITE_BY_PARTITION` runs the SELECT of the task once, and replaces the `NULL` partition** (#1875): the SQL templates ran the SELECT in the `DELETE` that removes the partitions it returns, then again in the `INSERT`, after the `DELETE`: inline on BigQuery and Snowflake, through a view on DuckDB, PostgreSQL, MySQL, Redshift and the generic JDBC engines. A task that computes a partition from its previous state reads its own target, so it wrote nothing for that partition, without an error. BigQuery also billed the SELECT twice. The SELECT is now written once to a temporary table, which the `DELETE` and the `INSERT` read.
  - **Behaviour change**: the `NULL` partition, which `NULL IN (...)` never matched, is now replaced like the others. Its rows were kept next to the incoming ones.
  - **Behaviour change**: a SELECT that does not return the partition column now fails. The `DELETE` read the partition of each row of the target instead, and deleted every partition. A partition given as an expression is not checked.
  - BigQuery and Snowflake insert the SELECT into a temporary table of the column types of the target, as they inserted it into the target, so its literals (an untyped `NULL`, for example) are converted as before. On BigQuery it is created inside the transaction. On Snowflake, creating it commits the presql; it is not dropped, so that the `DELETE`, the `INSERT` and the postsql commit together.
  - MySQL and the generic JDBC engines name the temporary table `SL_INCOMING_BY_PARTITION` and drop it first, since a failed run can leave it. MySQL needs the `CREATE TEMPORARY TABLES` privilege instead of `CREATE VIEW`, and Snowflake the right to create a table in the schema of the target.
  - The `sqlserver` templates already materialized the SELECT: only their `NULL` partition changes. The SQL Server engine of the reference configuration uses the generic JDBC templates.
  - Unchanged: BigQuery tables partitioned by ingestion time (`_PARTITIONTIME`, `_PARTITIONDATE`), whose pseudo-columns a table cannot hold, and Trino, which has no temporary tables, still run the SELECT twice and keep the `NULL` partition. Spark's `INSERT OVERWRITE` was not affected. A template of the project (`metadata/write-strategies/templates/...`) still replaces the built-in one, with its behaviour.
- **DuckDB native loads no longer fail with `Current transaction is aborted`** on a table that does not exist yet: since DuckDB 2.0 any failing statement aborts the open transaction, and the existence check probed the table with a query. DuckDB tables and views are now looked up in `information_schema`.
- **A failing DuckDB transform reports its own error** instead of `cannot rollback - no transaction is active`: the rollback is now skipped when no transaction is open, and a failing rollback is logged rather than hiding the original error.

__Improvement__:
- **The API lists QoD pools as the signed-in user** (starlake-api): it sends the QoD session of the user to `GET /api/profile/pools` and shows the answer of QoD as is, so it holds no QoD credential anymore. `QOD_API_KEY`, `QOD_SERVICE_USERNAME` and `QOD_SERVICE_PASSWORD` are no longer read. This needs a QoD manager that serves this route: pool listing fails on an older one.
- **`starlake.sh` warns on JDK 24 and newer**: the Hadoop bundled with Spark 4.1.3 fails on these JDKs with `UnsupportedOperationException: getSubject is not supported`, whatever the JVM flags. The launcher now says so and points to JDK 17 or 21. It reads the version from the `release` file of the JDK, so it starts no JVM. The command still runs.
- **Faster startup of the CLI on local Spark**: `starlake.sh` now builds an AppCDS class archive during `install`, `reinstall` and `upgrade`, and uses it when `SPARK_MASTER_URL` is `local*`. Measured on the demo project: `settings` from 3.0s to 1.9s, `validate` from 8.6s to 5.2s. Real Spark loads and transforms gain about 2.5s.
  - The archive adds about 15s to the install and takes about 176 MB in `.appcds/`. A failed build only prints a warning. Set `SL_APPCDS=false` to turn it off, or run `starlake.sh appcds-build` to rebuild it.
  - The archive is not used with a custom `SPARK_CONF_DIR`, with your own CDS flags in `SPARK_DRIVER_OPTIONS`, or when `bin/spark/conf` holds anything besides `log4j2.properties` and templates.
  - When the jars or the JDK no longer match the archive, the next command starts a rebuild in the background and does not wait for it, at low priority and with a 1 GB heap. Commands that run during the rebuild take about the same time as without the archive, or somewhat longer on a busy machine. A rebuild that fails, a read-only install or a path with spaces leaves you with a warning naming `starlake.sh appcds-build`, and a failed rebuild is only retried once the jars or the JDK change again. The old archive stays in place until the new one is ready.
  - Spark lists `slf4j-api` twice on its classpath, and JDK 21 to 24 reject an archive for that. The launcher therefore gives the archive its own classpath, without the duplicate and in the same order, kept in `.appcds/starlake.classpath`. With `HADOOP_CONF_DIR`, `YARN_CONF_DIR`, `SPARK_DIST_CLASSPATH` or a driver classpath in `SPARK_CONF_OPTIONS`, it keeps the classpath of Spark so that no entry goes missing, and on these JDKs the archive then goes unused, except with `SL_RUN_MODE=main`.
  - `starlake serve`, `starlake.cmd` and the Docker image do not use it.
- **Faster `transform` on JDBC connections, DuckDB included**: the launcher starts the JVM with the C1 compiler only when the task runs on a `jdbc` connection, since the database does the work and the JVM only orchestrates it. Measured on the quickstart: a transform from 3.3s to 2.6s of real time and from 9.9s to 3.4s of CPU, a 400 million row DuckDB query from 10.2s to 8.0s. Spark and BigQuery are unchanged.
  - The launcher reads the connection from `application.sl.yml` and the env files. It keeps the default compilers when it cannot tell, or when a file under `metadata/transform` holds a `connectionRef`, or `SL_CONNECTION_REF`, `SL_ACTIVE_CONNECTION_REF`, `SL_TRANSFORM_CONNECTION_REF` or `SL_METADATA` is set. Set `SL_JDBC_C1=false` to turn it off.
  - A task on a JDBC connection that sinks elsewhere without any `connectionRef` under `metadata/transform` still runs on Spark, and does so with C1: the results are the same, but it may be slower. Set `SL_JDBC_C1=false` for such a project.
- **Less startup work on every CLI command, and on DuckDB connections**: on the quickstart, a DuckDB transform takes about 23% less time (5.0s to 3.9s on the same machine and settings).
  - A DuckDB connection opens its driver directly, so the other JDBC drivers on the classpath no longer load. Other JDBC databases are unchanged.
  - The JSON schema of the config files is parsed once, not once per validated file.
  - The check for the API server no longer starts Scala reflection.
- **`SL_RUN_MODE=main` now runs the JVM of `spark-submit`, without `spark-submit`**: it uses the same classpath order, JVM flags and AppCDS archive, plus C1 for a transform on JDBC. Measured on the quickstart: 3.4s before, 1.8s now, against 2.0s for the default mode. `xls2yml` and `yml2xls`, which always run in this mode, start faster too.
  - It stays opt-in: `spark-submit` remains the default. `SPARK_CONF_OPTIONS` and `SPARK_EXTRA_PACKAGES` are not applied in this mode.
  - This changes which library wins when Starlake and Spark bundle the same one: Starlake's copy now comes first, as in the default mode. `SPARK_DRIVER_OPTIONS`, `HADOOP_CONF_DIR`, `YARN_CONF_DIR` and `SPARK_DIST_CLASSPATH` now apply. The heap stays the default of the JVM unless `SPARK_DRIVER_MEMORY` is set.
  - An existing archive is only used in this mode once rebuilt: run `starlake.sh appcds-build`, or let `install`, `reinstall` or `upgrade` do it.
- **`SPARK_DRIVER_OPTIONS` no longer drops the launcher's JVM flags**: the `HTTP_PROXY`, `HTTPS_PROXY` and IPv6 flags now reach the driver when this variable is set. Your own options come last, so they still win.
- **DuckDB JDBC driver upgraded to 2.0.0.0**, along with the installer pin. DuckDB 2.0 changes behavior in ways that reach Starflow projects:
  - **Database files written by Starflow can no longer be opened by DuckDB 1.x** (CLI, Python package, UI): new databases use storage version 69. Existing files created by 1.x are read and written without being upgraded, so they stay readable by 1.x. To keep a file readable by 1.x tools, set `storage_compatibility_version` (or `STORAGE_VERSION` in `ATTACH`) in the connection `preActions`.
  - **Arrow lambdas (`x -> x + 1`) are rejected** by default: write `lambda x : x + 1` in transforms run on DuckDB. `SET lambda_syntax = 'enable_single_arrow'` restores the old syntax until DuckDB 2.1.
  - **Integer division and modulo by zero (`//`, `%`) now fail** instead of returning NULL: wrap them in `TRY(...)` or set `error_on_division_by_zero = false`.
  - **Axis order sensitive spatial functions** (`ST_Distance_Sphere`, ...) fail until `geometry_always_xy` is set: `false` keeps the 1.x [latitude, longitude] order. `starlake test` sets it to `false` before installing the transpiler macros.
  - **S3 credentials passed in the URL query string are ignored** and become part of the object key: use secrets.
- **Native BigQuery loads use the BigQuery type of the attribute types** (#1836, part (a)): the tables and columns that the native BigQuery loader creates were typed from the Spark type of the primitive type, so the `ddlMapping.bigquery` of a custom type had no effect (a type mapped to `DATETIME` gave a `TIMESTAMP` column). The columns now take the BigQuery type of their attribute type mapping when it differs from the derived one, for example `DATETIME`, `TIME`, `JSON`, `GEOGRAPHY` or `STRING(n)`; `BYTES`, `INTERVAL`, `RANGE<...>` and `BYTES(n)` are accepted too. This applies to the temporary table of a two-step load, the target table it creates and the columns it adds.
  - The default types are unchanged: their mapping has the same BigQuery type as the derived one. `decimal` attributes keep the precision and scale of their zone (a `WARN` says when a decimal mapping is not applied), and the `variant` type stays `JSON` (a custom type of primitive `variant` takes its mapping, `JSON` for example).
  - A column that already exists in the target table keeps its type when it is the derived or the mapped one, with a `WARN`, since BigQuery cannot change the type of a column: recreate the column to use the mapping. A load that replaces the table (`OVERWRITE` in one step) uses the new type. Any other type difference is a type change of the attribute, rejected by BigQuery as before.
  - In the temporary table of a two-step load, the ignored, transformed and scripted attributes keep their derived type: their raw values are not loaded as such into the target. POSITION loads cast their values to the type of the target column. An archive table (`archiveTable`) keeps the types it was created with: recreate it with the target columns.
  - A mapping that is not a BigQuery column type (`STRUCT<...>`, `varchar(8000)`, `RANGE` without element type, parameters out of the BigQuery bounds) is ignored with a `WARN`.
  - Set `bigqueryNativeSchemaFromDdlMapping` (`SL_BIGQUERY_NATIVE_SCHEMA_FROM_DDL_MAPPING`) to `false` to create new columns with the derived types; the columns already created with the mapped types keep them, except in a load that replaces the table (`OVERWRITE` in one step).
  - **Behaviour change** for projects whose custom types already had such a mapping: their new tables and columns get the stricter type, and so do the existing tables of a one-step `OVERWRITE` load at their next load, while the other existing columns keep theirs: a new environment can have `DATETIME` where an older one has `TIMESTAMP`. A value that does not fit the column (a string longer than `STRING(n)`, an invalid `TIME` or `GEOGRAPHY`) is a bad record of the load, counted as rejected with the default `rejectMaxRecords`; POSITION loads store null instead (`SAFE_CAST`), and the value of a transformed or scripted attribute makes the second step fail. The scripts, SQL privacy and merge or partition SQL of a two-step load must work with the mapped type.
  - Updating the schema of an existing BigQuery table, for native loads and for the Spark loads and transforms that update their target table, no longer converts it to Spark, which failed on an unparameterized `BIGNUMERIC` or a `RANGE` column. The rule is unchanged: a nullable column stays nullable.
- **New `datetime`, `time` and `binary` types** (#1836, part (b)): a date and time without time zone, a time of day and a sequence of bytes, such as the BigQuery `DATETIME`, `TIME` and `BYTES` types, had no Starlake type. They are new primitive types, with a built-in type of the same name mapped to `DATETIME`, `TIME` and `BYTES` on BigQuery, `TIMESTAMP_NTZ`, `TIME` and `BINARY` on Snowflake, `TIMESTAMP`, `TIME` and `BYTEA` on Postgres, `datetime2`, `time` and `varbinary(max)` on Synapse, and `TIMESTAMP`, `TIME` and `BLOB` on DuckDB.
  - `datetime` is a Spark `TIMESTAMP_NTZ`. Its pattern is a date time pattern or one of `SQL_DATE_TIME` (the built-in type: a date, a space or a `T`, and a time whose seconds and fraction are optional, `2019-12-31 23:59:02.123456` for example), `BASIC_ISO_DATE`, `ISO_LOCAL_DATE`, `ISO_DATE`, `ISO_LOCAL_DATE_TIME`, `ISO_DATE_TIME`, `ISO_ORDINAL_DATE` and `ISO_WEEK_DATE`. A date without time is at the start of the day. A value with an offset or a time zone, or out of the years 1 to 9999, is rejected, and a pattern that cannot read the date and time it writes (an epoch, an offset or a time zone, no date) is not valid. A typed `timestamp` or `date` input, from a Parquet file for example, is converted in the Spark session time zone.
  - `time` has no Spark type: on Spark loads, its value is the text `HH:mm:ss`, followed by the microseconds when they are not 0. Its pattern is a time pattern or `ISO_LOCAL_TIME` (the built-in type) or `ISO_TIME`. Digits beyond the microsecond are dropped, a value with an offset is rejected, and a pattern that cannot read the time it writes is not valid. Spark cannot read the `TIME` columns of a Parquet file.
  - `binary` is a Spark `BINARY`. Its pattern is the text encoding of the values: `base64` (the built-in type, as BigQuery exports them, line breaks ignored) or `hex`.
  - The default value of a `datetime` or `binary` attribute is read with the pattern of its type, like a value.
  - Native loads read the values in the format of their engine, the pattern of the type is not applied. A table with a loaded `binary` attribute whose encoding the native engine does not decode is loaded with Spark, with a `WARN`, instead of storing other bytes: BigQuery decodes `base64` in DSV and JSON loads (not in POSITION loads), Snowflake decodes `hex`, DuckDB decodes neither, and a Parquet file holds the bytes themselves. A non-SQL privacy of a `binary` attribute is applied to the text of its value, and its output is decoded with the encoding of the type: use a SQL privacy. A Spark load into BigQuery or a JDBC database writes a `time` as a string, which a `TIME` column created by a native load refuses. Adding a `datetime` column to an existing Delta table requires its `timestampNtz` table feature.
  - The built-in types come after the types of the project, so that a project with a copy of `default.sl.yml` finds its own types first. A project type of the same name replaces the built-in one, with a `WARN` and a `validate` warning when its primitive type differs: older project templates define a `datetime` timestamp type and a `time` string type, which keep working as before. The type found for a Snowflake column from its SQL type is unchanged (`TIMESTAMP_NTZ` is still a `timestamp`, `TIME` and `BINARY` still a `string`), even in a project holding a copy of the built-in types. In `yml2ddl`, a custom type of these primitive types without a mapping for an engine takes the mapping of the first type of its primitive type that has one, the built-in type for example.
  - **Behaviour change**: a Spark load of a Parquet file with a `TIMESTAMP_NTZ` column, which failed, gives a `datetime`; infer-schema gives the `datetime` and `binary` types to the `TIMESTAMP_NTZ` and binary columns of a typed file (binary columns were `string`), or the first project type of that primitive type when the project replaces the built-in type, and keeps the name with a `WARN` when the project has no type of that primitive type; the attributes derived from the output of a Spark transform get these type names too, instead of `string` or a failure, and a Spark load or transform into BigQuery of a binary or `TIMESTAMP_NTZ` column without a Starlake schema no longer fails; `extract-bq-schema` extracts the `BYTES` columns as `binary` instead of skipping the table or view, and so do the schema sync and diff of BigQuery transforms; a SQL sync type `binary` is now a valid type. `DATETIME` and `TIME` columns: see part (c).
  - A typed value that Spark cannot cast to a `datetime`, `time`, `binary`, `date` or `timestamp` attribute, a JSON number for a `datetime` for example, is now read from its text with the pattern of the type, like a text value, instead of failing the whole load.
- **`BIGNUMERIC`, `GEOGRAPHY`, `INTERVAL` and `RANGE` columns, and an `extract-bq-schema` that never fails on a column type** (#1836, part (c)):
  - New built-in types, appended after the project types like those of part (b): `bignumeric`, a decimal of zone `76,38` mapped to BigQuery `BIGNUMERIC` and Postgres `NUMERIC`, and `geography`, `interval`, `range_date`, `range_datetime` and `range_timestamp`, strings mapped to BigQuery `GEOGRAPHY`, `INTERVAL` and `RANGE<DATE|DATETIME|TIMESTAMP>`, and to text on the other engines. A Spark load into BigQuery writes them as strings.
  - `validate` reports a decimal zone that is not `precision,scale` without spaces, which Spark ignores, whose scale is not between 0 and the precision, or whose precision is above 38 and out of the bounds of a BigQuery `BIGNUMERIC`: a scale of at most 38, a precision of at most the scale + 38. The scale of a zone was not checked.
  - For a decimal above the precision 38 of Spark, the native BigQuery loader creates a `BIGNUMERIC(p,s)` column from the zone, or an unparameterized `BIGNUMERIC` when its mapping is one, as for the built-in `bignumeric`, even when `bigqueryNativeSchemaFromDdlMapping` is `false`: it created a `NUMERIC(38,9)`, which an existing column keeps, with a `WARN`. Another mapping is not applied, with a `WARN` when the mappings are enabled. The temporary table of a two-step load holds such a column even for an ignored, transformed or scripted attribute, and POSITION loads cast the values to the column type.
  - Spark, DuckDB and Snowflake decimals have a precision of 38 at most: a Spark load, a native DuckDB or Snowflake load and the Snowflake orchestrator now refuse a table with a decimal attribute above it, scripted and nested attributes included, with an explicit message. `yml2ddl` and `starlake test` still give it the mapping of the first decimal type for an engine without one, now with a `WARN`.
  - POSITION loads read their `GEOGRAPHY` and `JSON` values, `variant` attributes included, with `ST_GEOGFROM` and `PARSE_JSON`: BigQuery cannot cast a string to these types. They build their `RANGE` values from the bounds of their text, `[lower, upper)`, a malformed text giving null: the SQL parser of the second step cannot parse a cast to `RANGE<T>`. An attribute without a BigQuery mapping no longer prevents the cast of the others.
  - `extract-bq-schema` reads the column types from the BigQuery schema instead of converting it to Spark, and no type makes it fail: `DATETIME` gives `datetime` (was `string`), `TIME` gives `time` (was `long`), `BIGNUMERIC` gives `bignumeric` (was `decimal`, and the extraction failed above the precision 38), `GEOGRAPHY` and `INTERVAL` give `geography` and `interval` (were `string`), `RANGE<...>` gives `range_date`, `range_datetime` or `range_timestamp` (failed), a repeated record of `key` and `value` fields is an array of structs (failed), and a type unknown to Starlake is a `string`. One `WARN` per table lists the parameters that the types do not keep (`STRING(n)`, `BYTES(n)`, `NUMERIC(p,s)`, `BIGNUMERIC(p,s)`) and the unknown types. When the project replaces a built-in type with a type of another primitive type, its columns get the first project type of the same primitive type, with the same BigQuery mapping if any, or keep the name when the project has none, with a `WARN`.
  - **Behaviour changes**:
    - a Spark, DuckDB or Snowflake load of a decimal above the precision 38, which stored its values with a precision of 38 and a scale of 9, now fails;
    - `validate` reports the zones it accepted although Spark could not use them, such as `10,12`, `50,5` or `10, 2`;
    - a project type named like a new built-in type replaces it, with a `WARN` when its primitive type differs;
    - the types above change in the output of `extract-bq-schema`, and in the schema sync and diff of BigQuery transforms, which use the same extraction, and the tables and views that failed are extracted. A `BIGNUMERIC(p,s)` column gives `bignumeric`, which only the native BigQuery loader loads, and an extracted `NUMERIC` column loads into a `NUMERIC(38,9)`: the same type, with its parameters written.
- **Native BigQuery load of Parquet files** (#1833): with `loader: native`, a `PARQUET` table was loaded by Spark (`Using spark as ingestion engine`), so a Spark runtime read every byte that a BigQuery load job reads by itself. It is now loaded by BigQuery load jobs, like `DSV`, `JSON`, `JSON_FLAT` and `POSITION`, with no Spark runtime. A table exported by `EXPORT DATA (format = 'PARQUET')`, with its `JSON`, `INTERVAL` and `RANGE` columns exported as strings, loads with its schema and values into the domain that `extract-bq-schema` extracts from it.
  - The load always gives BigQuery the schema of the table YAML, so the columns get the types of the contract instead of types inferred from the files: a schema-less load reads a `DATETIME` as a `TIMESTAMP` and narrows a `BIGNUMERIC` to a `NUMERIC`. Parquet columns are matched by name, ignoring case, with the source names of the attributes, and the columns that no attribute declares are ignored. From Cloud Storage, Parquet `LIST` columns, as `EXPORT DATA` and Spark write them, load as repeated fields (list inference), and `ENUM` columns as strings.
  - Top level `JSON`, `INTERVAL` and `RANGE` columns are read from the files as strings, then converted by the second step (`PARSE_JSON`, `CAST`, or the bounds of a `RANGE`): `EXPORT DATA` does not export `JSON` and `INTERVAL` columns to Parquet (`Type ... is not currently supported for parquet exports`), and Parquet loads document no conversion to these types. Export them as strings, `TO_JSON_STRING(column)` for `JSON` and `CAST(column AS STRING)` for `INTERVAL` and `RANGE`, whose texts the load reads. An invalid value fails the load.
  - Besides the usual cases, the load runs in two steps (a temporary table, then the SQL of the write strategy) when the table has a required attribute, at any level, a top level attribute of type `variant` or mapped to `JSON`, `INTERVAL` or `RANGE`, a `presql` or a `postsql`. The first step reads every column as nullable, and the second step rejects the rows without a value for a required attribute, at any level (a required field of a null record has no value to check): they are counted as rejected, as the bad records of the other native formats, and are not stored in the rejected table. The load fails instead when there are more than `rejectMaxRecords` of them over its files, or on the first one with `rejectAllOnError`; a load whose rows are all rejected succeeds, and an `OVERWRITE` then empties the table, as with Spark. Counting them takes one more query on the temporary tables. In two steps, each file or URI is loaded into its own temporary table, which records its name: a wildcard URI loads the files of an export with a single job.
  - A Parquet load job cannot add or relax columns: BigQuery refuses `ALLOW_FIELD_ADDITION` with `ignoreUnknownValues` for this format. Before a one-step `APPEND` into an existing table, the loader adds the new columns of the YAML to the table, at any level, and makes nullable the required columns that the YAML makes nullable.
  - Local files are uploaded through a single stream per load job, without the Parquet options: several local Parquet files are loaded by one job each, in two steps.
  - BigQuery cannot skip the other bad rows of a Parquet file: a value that does not fit its column fails the load, whatever `rejectMaxRecords`. Like the other native loads, it does not apply `emptyIsNull` or the patterns of the types, and the Parquet columns must have the type of their attribute: BigQuery does not parse a date from a string column, for example.
  - **Behaviour change** for projects with `loader: native` and a BigQuery sink: their Parquet tables were loaded by Spark and are now loaded natively. A row with a value that does not fit its column now fails the load instead of being rejected (a row without a value for a required attribute is still rejected, but unlike Spark, a null record with a required field or a null required array is accepted, as BigQuery does, and the rejected rows are not stored in the rejected table), and their scripts, SQL privacy and filter now run as BigQuery SQL, as for the other native formats, so expressions written in Spark SQL may have to be rewritten. Set `loader: spark` on a table to keep loading it with Spark. A Parquet table that uses a feature that a BigQuery load job would not apply as Spark does keeps being loaded by Spark, with a `WARN` naming its attributes: Spark read `options` (`format: orc`, `mergeSchema`...), array attributes in local files, a rename below the top level, a `default`, a `trim`, or nested or repeated `JSON`, `INTERVAL` or `RANGE` fields.
- **BigQuery transforms write their files with `EXPORT DATA`** (#1834): a transform running on BigQuery whose sink is a file sink was run by Spark, which read its rows through the Spark BigQuery connector, with a materialization dataset in the source location, and wrote the files from its executors. When the sink `path` is on Cloud Storage (`gs://`, after Jinja) and its `format` is `parquet`, `avro` or `json`, the transform now runs as an `EXPORT DATA` statement in the location of its connection, with no Spark runtime. From a dataset of views, it is the export of a relocation to another location, before a native Parquet load there (#1833).
  - The files of a table are written to the folder of its domain under the `path`, named after the table, the run and their number: `<path>/<domain>/<table>-<run>-000000000000.parquet`, which a table pattern such as `<table>-.*\.parquet` stages and loads. A `path` with a single `*` in the file name is the URI of the files of the task, the run being inserted before the number (`gs://bucket/folder/orders_*.parquet`): do not set such a path in a default shared by several tasks. The extension is the sink `extension`, or the one of the format.
  - The run is the scheduled date of the transform (`--scheduledDate`), or its start time, followed by a random suffix, so that a run overwrites no file of another. Once the export succeeded, `OVERWRITE` deletes the files of the previous runs, and `APPEND` the files of a previous run of the same scheduled date, which it replaces; the other files of the folder are kept. A failed run deletes the files it wrote, so that the folder keeps the files of the last successful runs. This needs the permission to list and delete the objects of the folder, with the credentials of the run connection or the access token of the run. `EXPORT DATA` overwrites the files of the same names and deletes none.
  - The other write strategies, and a sink `partition`, are refused by `validate` and fail the task. The sink `clustering` and `coalesce`, the ACL, the RLS and the expectations do not apply to files: they are ignored, with a `WARN`. Python tasks keep running with Spark.
  - The sink options `compression` and, for Avro files, `use_avro_logical_types` are options of the `EXPORT DATA` statement; the other options of the sink are ignored, with a `WARN`. Parquet and Avro files are compressed with Snappy by default, as Spark writes them: set `compression: none` for uncompressed files. The files are written by BigQuery in its own way: Avro files use logical types for dates and times, and JSON files write `INT64` values as strings.
  - `EXPORT DATA` does not export `JSON`, `INTERVAL` and `RANGE` columns to Parquet, nor `RANGE` columns to Avro and JSON. The top level columns of these types that are not repeated, read from a dry run of the SELECT, are exported as text (`TO_JSON_STRING`, `CAST(... AS STRING)`), which the native Parquet load converts back; a SQL `NULL` stays `NULL`. The other ones still fail the export, and so do these columns when the SELECT needs the presql, with a `WARN`.
  - The presql and postsql run in the same script as the export. The audit log counts the exported rows, and its message gives the number of files and the URI. A dry run (`--dry-run`) checks the statement and prints the bytes it would process, without deleting any file, and `transform --compile` prints the `EXPORT DATA` statement.
  - `csv` and `xls` exports, and the file sinks without a `path` on Cloud Storage, keep running with Spark. The sink `path`, documented in the JSON schema but dropped when the YAML was read, is now read: it only sets where BigQuery exports the files, the `csv` and `xls` exports keep the file of their `csv:path` and `xls:path` options.
  - **Behaviour change**: a BigQuery transform that has a Cloud Storage `path` with a Parquet, Avro or JSON format, which Spark wrote to a table of the warehouse, now writes its files to that path.
- **Native BigQuery loads keep their rejected rows, as the Spark loads do** (#1856): they only counted them, so the audit `rejected` table stayed empty and the rejected rows were lost with the temporary tables.
  - The rows of a Parquet load without a value for a required attribute (#1833) are written to the audit `rejected` table, at most `audit.maxErrors` of them, with the columns and the error text of the Spark loads: `ERR -> `, one line per attribute without a value (`` `record.code`  can't be null ``, without the index of the element of a repeated record), then `FILE -> ` and the file or URI of the load. With `rejectWithValue`, the row follows as JSON (`ROW -> {...}`), without the values of the ignored attributes and of the attributes with a privacy, still in clear before the second step.
  - With `sinkReplayToFile`, all of them are exported by BigQuery to Parquet replay files of the replay area of the domain, `<domain>.<table>.<timestamp>.replay-<id>-000000000000.parquet`, ...: they have the columns of the input files, so that the same table loads them again once corrected. BigQuery exports to Cloud Storage only: when the replay area is elsewhere, the files are exported to the `temporaryGcsBucket` or the `gcsBucket` of the connection, or to the `TEMPORARY_GCS_BUCKET` of the application, then moved there; without such a bucket, a `WARN` says that they are not written.
  - The bad records that a POSITION load job skipped, or that made a CSV, JSON or POSITION load job fail, are written with the message of BigQuery and their file. BigQuery reports a few of them only, and not their rows: those that a CSV or JSON load job skipped are found as rows (#1857, below). Its messages may quote the bad values, whatever `rejectWithValue`.
  - As with Spark, the rejected rows are kept before the load fails because of `rejectAllOnError` or `rejectMaxRecords`, and a failure to write them fails the load, before anything is loaded. The bad records of a one-step load are only known once its rows are written: a failure to write them is logged as an `ERROR` instead. The counts of the audit log are unchanged.
  - A BigQuery or JDBC audit sink is written with a parameterized `INSERT`, the audit table being created when missing, and a Cloud Logging one directly: none of them needs Spark. A file audit sink is written with Spark, as for the Spark loads. These writes are interactive whatever `bqAuditSaveInBatchMode`, so that their failure is known.
- **Native BigQuery loads of `DSV`, `JSON` and `JSON_FLAT` files find their rejected rows** (#1857): a BigQuery load job skips the bad records of these files and only counts them, reporting at most five of them and never their rows, so the audit `rejected` table only had BigQuery's messages and no replay file could be written.
  - When a load job of these formats succeeds with bad records, its files are loaded again into temporary tables of the dataset of the target, each CSV value or JSON line as a string, with the same CSV options. A query then finds the rows that the load job rejected, by applying to them the rules that BigQuery documents for its load jobs, for the type of each column of the load: `BOOL` as 1/0, true/false, t/f, yes/no or y/n in any case, `INT64` but in hexadecimal, `BYTES` in base64, a `TIMESTAMP` with a date and a time, a slash date or a Unix epoch, `GEOGRAPHY` in WKT, WKB or GeoJSON (a string in JSON files), `INTERVAL` in its canonical text in CSV files and in ISO 8601 in JSON files, the canonical text of `RANGE`, the length of `STRING(L)` and `BYTES(L)`, at most S decimals and P - S integer digits for `NUMERIC(P, S)` and `BIGNUMERIC(P, S)` (9 and 29 for `NUMERIC`: load jobs do not round), the other types as `SAFE_CAST` reads them. Without a null marker, an empty CSV value, quoted or not, is null in the columns of other types than `STRING` and `BYTES`. A JSON line must be a JSON object, whose fields have a value when they are required, an object when they are records and an array without null element when they are repeated, at every level. The rows that the temporary load rejects too have structural errors, such as an unterminated quote: they are only counted, with the message of BigQuery.
  - The rows found are written to the audit `rejected` table instead of the messages of BigQuery, at most `audit.maxErrors` of them, before the messages of the structural errors: `ERR -> `, one line per invalid attribute (`` `amount` is not a valid FLOAT64 ``, `` `id`  can't be null ``, `` `tags` holds a null element ``, `The line is not valid JSON`...), then `FILE -> ` and the file of the row. With `rejectWithValue`, the row follows as JSON (`ROW -> {...}`): the line of a JSON file, the values of a CSV row as strings. Without the values of the ignored attributes and of the attributes with a privacy: a JSON line is then rebuilt from the fields that the attributes declare, in their case, its wide numbers rounded.
  - With `sinkReplayToFile`, all of them are written to a replay file of the replay area of the domain, `<domain>.<table>.<timestamp>.replay-<id>.csv` or `.json`, so that the same table loads them again once corrected: the lines of a JSON file as they are, the rows of a CSV file with its header, separator, quote and null value, in its encoding, quoted as BigQuery reads them (a quote within a quoted value is doubled, BigQuery has no escape character), without the columns of the scripted attributes. A failure to write the replay file deletes it, with a `WARN`; a failure to write the audit deletes it too.
  - The rows found are exact when there are as many as the bad records that the load job counted, less the structural errors. Otherwise, a rule differs from BigQuery for some value: a `WARN` says so, the bad records that BigQuery reports for this load job are written to the audit too, and no replay file is written for the load, so that no loaded row is loaded twice.
  - The accepted rows and the counts of the audit log are unchanged. Nothing more runs when no record is rejected; otherwise, one more load job per file (BigQuery does not bill load jobs) and one billed query on the temporary tables, which are dropped. The temporary tables get the column-level security of the attributes, as the tables of the first step of a load: reading them needs the Fine-Grained Reader role on their policy tags. When finding the rows fails, a `WARN` says so and the messages of BigQuery are kept, as before. A load job that fails on its bad records (`rejectAllOnError`, `rejectMaxRecords`) keeps the messages of BigQuery, as before.
  - Limits: the count cannot tell when a rule rejects a loaded row and accepts a rejected one of the same load job. The field names of a JSON line are matched in their case, while BigQuery reads them in any case. Several local files loaded in one step are uploaded as one stream, whose header lines after the first one are bad records that the per-file temporary loads do not see: their rows are not exact. The rejected rows of `POSITION` files, whose invalid values become null, are not covered.
- **`extract-bq-schema` keeps the parameters of `NUMERIC(P, S)`, `BIGNUMERIC(P, S)`, `STRING(L)` and `BYTES(L)` columns** (#1853): Starlake types carry no parameters, so these columns were extracted with the built-in `decimal`, `bignumeric`, `string` and `binary` types, with a `WARN`, and the native BigQuery loader created `NUMERIC(38, 9)`, `BIGNUMERIC`, `STRING` and `BYTES` columns. A dataset relocated through Starlake lost the bounds and lengths that BigQuery enforces.
  - `extract-bq-schema`, and `extract-schema` on a BigQuery connection, now give each parameter set a type of its own, named after it (`numeric_10_2`, `bignumeric_50_20`, `string_10`, `binary_16`), and append it to the `types.sl.yml` of the project, after its own types, whose order is kept. The file keeps its text and comments when the types can be appended to it; otherwise it is written again, without its comments, with a `WARN`. A generated type is the type of the project that the built-in type of the column names, usually the built-in type itself, with the BigQuery mapping of the parameters (`NUMERIC(10, 2)`) and, for a decimal, the zone of its precision and scale (`10,2`), which the Spark loads use. The other engines keep the mapping of that type. A type of the project with the same name is reused when it has the same primitive type, pattern, zone and BigQuery mapping; otherwise the name gets a suffix (`numeric_10_2_extracted`). The other readers of BigQuery schemas (column completion, schema diffs, `autoExportSchema`) write no type: their columns keep the built-in types.
  - An unparameterized `NUMERIC` column is extracted with the new built-in `numeric` type (zone `38,9`, mapping `NUMERIC`), which creates an unparameterized `NUMERIC` column, while `decimal` keeps creating a `NUMERIC(38, 9)`. A declared `NUMERIC(38, 9)` is extracted as a `decimal`. A type `numeric` of the project replaces the built-in one, as for the other built-in types; the extraction uses it only when it is defined as the built-in one, and `decimal` otherwise, with a `WARN`. A type of the parameters of a column never replaces a built-in type of the project.
  - **Behaviour change**: the unparameterized `NUMERIC` columns, extracted as `decimal` so far, are extracted as `numeric`. The native BigQuery loader takes the BigQuery mapping of a decimal type when it has the precision and scale of its zone: a `BIGNUMERIC(P, S)`, which the zone gave as a `NUMERIC(P, S)` when S <= 9 and P - S <= 29, a `NUMERIC(P)` without scale, and an unparameterized `NUMERIC` for the zone `38,9`. New columns of the custom decimal types with such a zone and mapping change accordingly; the columns that already exist keep their type, except in a load that replaces the table (`OVERWRITE` in one step), as for any type change.
  - `POSITION` loads cast their values to a parameterized type without its parameters, which BigQuery refuses in `CAST`, and give NULL to a value beyond them, as to a malformed one. The generated types are not used to find the type of a database column from its SQL type, nor as the default type of a primitive type in `yml2ddl`.
  - Limit: two processes extracting into the same project at the same time can lose the types of one of them.
  - Limit: the columns of a view keep the built-in types, since BigQuery's dry run of a view reports no parameters (`NUMERIC(10, 2)` is extracted as `numeric`, `STRING(10)` as `string`).

# 1.8.13:
__Improvement__:
- jsqltranspiler upgraded to 1.15. It still pins jsqlparser 5.4.162, so the SQL parser is unchanged.

# 1.8.12:
__Improvement__:
- **`extract-bq-schema` extracts views, materialized views, external tables and snapshots on demand** (#1832): only standard tables were extracted, and every other BigQuery object was dropped without a log line, so a dataset made only of views (a BigQuery sharing linked dataset, for example) produced an empty domain. The object types to extract are now set with the `tableTypes` attribute of a `jdbcSchemas` entry of the extract config (`extract-schema` on a BigQuery connection), or with the new `--table-types` option of `extract-bq-schema`: `TABLE`, `VIEW`, `MATERIALIZED_VIEW` (or `MATERIALIZED VIEW`), `EXTERNAL` and `SNAPSHOT`, case insensitive. The schema, column descriptions and modes are read the same way whatever the object type.
  - BigQuery does not recompute the stored schema of a view when its underlying tables change, so its column types can be stale. The types and modes of a standard SQL view are therefore read from a free dry run of `SELECT *` on it, run in the dataset location and billed to the connection project, and its descriptions from its stored schema. A legacy SQL view (the dialect of the views that do not set it) keeps its stored schema, with a `WARN`: BigQuery returns no schema for a legacy SQL dry run. A `WARN` lists the columns whose stored type, parameters or mode were stale. When the dry run fails or returns no schema (no `bigquery.jobs.create` permission, a view over a table that requires a partition filter, for example), the stored schema is used, with a `WARN`. When the effective schema contains a type that cannot be converted, the view is not extracted rather than extracted with stale types.
  - The default is unchanged (`TABLE` only), but every skipped object is now logged as a `WARN` with its type and how to include it. An extract config that already sets `tableTypes`, which BigQuery used to ignore, is now honoured: `tableTypes: [TABLE, VIEW]` starts extracting views, with one dry run per view. The JDBC default table types, which a `default:` section of the extract config fills in when `tableTypes` is not set, still mean `TABLE` only on BigQuery. Types unknown to BigQuery (`SYSTEM TABLE`, ...) are ignored with a warning, and a list with no BigQuery type fails.
  - An object whose schema cannot be converted (an unsupported column type, see #1836) is now skipped with an error log, and one deleted since it was listed with a `WARN`, instead of failing the whole extraction. A final `ERROR` per dataset names the selected objects that could not be extracted; the command still succeeds.
  - `extract-schema` on BigQuery now extracts with the connection and access token it was given (extract config `connectionRef`, then `--connectionRef`, and `--accessToken`) instead of the default connection. The generated domain's BigQuery sink now carries that `connectionRef`, as `extract-bq-schema --connection` already did: change it before using the domain to load into another connection.

# 1.8.11:
__New feature__:
- **Database catalog browsing in `starlake serve`**: five new commands let an editor client (the VS Code extension first) browse the project's connections without leaving the IDE. `catalog-connections` lists the connections declared in `application.sl.yml`, marks the active one and shows their options with credentials masked. `catalog-schemas`, `catalog-tables` and `catalog-columns` walk the metadata of a connection, and `catalog-preview` returns the first rows of a table (`--limit`, 100 by default, capped at 1000). JDBC connections and BigQuery are supported; results come back as a JSON envelope with typed values.
  - BigQuery tables are previewed through `tabledata.list`, which is free. Views need a query, which is capped at 1 GiB billed and fails with an explicit message instead of scanning more.
  - Integers beyond 2^53 are sent as strings, so JavaScript clients do not silently round them.
  - Credentials are scrubbed from every error message, including those echoed by drivers and cloud clients, from password-like options, URL query parameters and URL userinfo (`user:password@host`).
- **`starlake serve` accepts an `ARGUMENTS` payload**, a JSON array of strings sent inline or encoded as a string, as the VS Code extension sends it. `PARAMS` keeps working.

# 1.8.9:
__Bug Fix__:
- **BigQuery transforms whose presql creates their target run on a new environment** (#1803): on the native BigQuery path, Starflow decided between `CREATE TABLE ... AS SELECT` and `INSERT`/`MERGE` by checking whether the table existed *before* the script ran, while the presql runs *inside* that script. A presql creating the target (`CREATE TABLE IF NOT EXISTS my_domain.my_table (...)`, typically followed by a `DELETE` of the re-computed window) therefore collided with the `CREATE TABLE ... AS SELECT` on the first run (`Already Exists ... at [3:1]`), and the task only succeeded from its second run on. When a top-level presql statement is a `CREATE [OR REPLACE] TABLE [IF NOT EXISTS]` of the task's own target (dataset and table names as in the sink, case-sensitive, project optional), the main query is now always an `INSERT`/`MERGE` into it: the first run behaves like every later one, and the table has the columns, partitioning and options the presql declares. The `INSERT`/`MERGE` still writes the columns of the SELECT, so a column the presql does not declare fails at the first run instead of being created.
  - A presql that only `DELETE`s from a table that does not exist yet still fails on the first run: add a `CREATE TABLE IF NOT EXISTS` for the target at the top of the presql. A `CREATE` nested in a scripting block (`IF ... THEN`, `BEGIN ... END`) is not taken into account, since it may not run.
  - `SCD2` tasks: the presql `CREATE` must declare the start/end timestamp columns.
  - Unchanged: tasks whose presql does not create their target, views, materialized views, audit tables, and runs on a data branch.
- **Spark starts again inside the Starflow UI/API**: the 1.8.8 api bundle shipped Netty 4.1 (pulled in by the AWS S3 SDK's async client), and the api's `lib/` precedes Spark's jars on its classpath. Spark 4.1 needs Netty 4.2, so every action that starts Spark in the api process, such as inferring a schema from the UI, failed with `NoSuchMethodError: io.netty.channel.SingleThreadEventLoop.<init>`. The unused async client and its Netty are no longer bundled.
- **Schema inference on files without an extension and on dotted column names** (#1815): an extension-less Parquet file was sniffed by its first line and parsed as delimited text; Parquet is now detected by its `PAR1` magic bytes. Headers containing a dot, such as `price.eur`, were read as nested fields and failed; column names are now quoted.

__Improvement__:
- DuckDB JDBC driver upgraded to 1.5.6.0 (#1823) and jsqlparser to 5.4.104 (#1821).

# 1.8.8:
__Removed__:
- **`starlake run` is withdrawn**: the in-process DAG runner shipped in 1.8.7, along with the task selection, `--dry-run` and exit-code work that were queued for this release, is removed pending a decision on whether Starflow should own scheduling at all. A project is still run end to end from the CLI with `starlake load` and `starlake transform`, and the orchestrators Starflow generates DAGs for (Airflow, Dagster, the cloud schedulers) keep doing the scheduling. Anyone who adopted `starlake run` in 1.8.7 should pin that version or move back to calling `load` and `transform` directly. The implementation is kept on the `feature/starlake-run-suspended` branch.

__Improvement__:
- **jsqlparser moves to 5.4.2 and jsqltranspiler to 1.12** (#1787): the two are upgraded together because jsqltranspiler's pom pins the jsqlparser it was built against, and resolving a different parser than the transpiler expects is how subtle SQL-parsing differences creep in. `jsqlformatter` stays at 5.4.1, already the latest; it pins an older jsqlparser transitively, but the explicit dependency still wins, as it did before.

__Bug Fix__:
- **BigQuery transforms no longer break when the task declares a presql** (#1792): on the native BigQuery path the presql statements and the main query were joined with `;` as a *separator*, so the last presql statement was glued to the `CREATE`/`INSERT` that followed it and BigQuery rejected the whole script with `Syntax error: Expected end of input but got keyword CREATE`. Adding a trailing `;` in the YAML could not work around it, since every presql is stripped of its terminator when the project is loaded. Each statement now carries its own terminator, and a task with no presql is unaffected.

# 1.8.7:
__New feature__:
- **`starlake run`, an in-process DAG runner**: resolves the project's task graph from the lineage Starlake already computes, detects cycles before executing anything, and runs the tasks in dependency order inside a single JVM, printing a summary table and returning `0` (all succeeded), `1` (a task failed or was skipped behind a failure) or `2` (the graph has a cycle). It is a runner, not an orchestrator: Airflow, Dagster and the cloud schedulers keep scheduling and can simply shell into it. A whole project now runs end to end with one command and no external service beyond the target warehouse. Progress goes to stderr and the summary to stdout, so the output can be piped. Execution is serial by default, following the `maxParTask` setting; `--parallelism` raises it explicitly.

__Improvement__:
- **DuckDB connections default to the native loader**, instead of going through Spark.

__Bug Fix__:
- **BigQuery no longer breaks when Snowflake is enabled**: from 4.0.1 `snowflake-jdbc` stopped relocating its bundled Conscrypt, leaving ~296 classes at the real `org.conscrypt` package. The BigQuery SDK finds that private, outdated copy, takes it for an installed Conscrypt and calls a method it does not have, so every BigQuery call in the JVM fails with `NoSuchMethodError` — on Linux only, since the bundled native library has no Apple-silicon build. The installer now fetches a repackaged `snowflake-jdbc` 4.3.4 with those unused entries removed. Temporary: upstream removed them too ([snowflakedb/snowflake-jdbc#2756](https://github.com/snowflakedb/snowflake-jdbc/issues/2756)), and this reverts once that ships.
- **A failed two-step DuckDB load no longer leaks temporary tables**: each `zztmp` table is now registered before it is created, so a failure partway through still drops the ones already made.
- **FlightSQL connections accept a token from `SL_QOD_TOKEN`** when none is supplied in the options, for a CLI spawned by starlake-api with no session to inject it. An explicit `token` option still wins.

# 1.8.6:
__Improvement__:
- **Airflow orchestration templates move to starlake-airflow 0.6.17**: the DAG REST client now authenticates on Google-managed Airflow (Cloud Composer), its knobs (endpoint, auth, timeouts) are exposed as DAG options declared in the dag templates, and Cloud Run jobs honour `cloud_run_async_poke_interval` on the operator path, not just the sensor path. The wheels shipped with the installer are updated accordingly.
- **README restructured**: the front page now opens with a 30-second pipeline and surfaces the VS Code extension and the Starlake Skills.

# 1.7.3 (maintenance):
__Bug fix__:
- **DuckDB extraction finds its tables again** (#1737): the 1.8.3 fix backported to the 1.7 line. duckdb_jdbc 1.5.3+ reports base tables with the JDBC standard type `TABLE` instead of `BASE TABLE`, which made `starlake extract-data` against DuckDB abort with `SL_LAST_EXPORT table not found` after finding 0 tables. Both spellings are now passed, which works on old and new drivers alike.

__Improvement__:
- **Airflow orchestration templates move to starlake-airflow 0.6.17**: same update as 1.8.6, from 0.6.14 on this line. The bundled dagster (0.5.9) and orchestration (0.5.6.1) wheels are resynced with the versions the build pins.
- **Bootstrapped projects brief every assistant**: `starlake bootstrap` now ships AGENTS.md, GEMINI.md and copilot-instructions.md alongside CLAUDE.md, so Copilot, Gemini and any AGENTS.md-aware assistant get the same project context Claude does, and the sample project's README tells the StarBake story.

# 1.8.5:
__Bug fix__:
- **`starlake upgrade` installs the connector versions the release actually pins** (#1766): the installer keeps its own copies of the dependency versions, and the 1.8.4 dependency refresh updated only the build, so an upgrade to 1.8.4 kept provisioning the old artifacts (spark-4.1-bigquery 0.44.2-preview instead of 0.45.0, snowflake-jdbc 4.3.3, spark-snowflake 3.2.1, postgresql 42.7.11, and confluent 7.7.2, which had drifted even earlier). The installer pins are now synced, and a new test fails the build on any future mismatch between the build's versions and the installer's. Because the launcher fetches the installer from the release tag being installed, this fix reaches users through this release.
- **No more spurious GitHub error during upgrades** (#1765): the installer looked up "the latest starlake-api release in the line" on every install, a leftover from when the api released on its own schedule. The api now releases in lockstep with core, so the lookup could never return anything different and only added a network call plus a harmless but alarming stderr line whenever the GitHub API hiccuped. Removed; the api version simply follows the core version (the `SL_API_VERSION` override is unchanged).

# 1.8.4:
__Improvement__:
- **Dependency refresh** (#1756, #1759, #1760, #1762): among others, spark-4.1-bigquery moves to 0.45.0 (the first GA build for the Spark 4.1 line), google-cloud-bigquery to 2.71.0 (the 2.68.0 cap is retired, see the Conscrypt fix below), delta-spark to 4.4.0, kafka/confluent to 7.9.3, jsqltranspiler to the released 1.11 with its pinned jsqlparser 5.3.336 (no more SNAPSHOT coupling), gcs-connector to 4.0.5, protobuf-java to 4.36.1, google-cloud-datacatalog to 1.102.0 and google-cloud-logging to 3.38.0.
- **Reject capture and replay files for DuckDB native loads**: DuckDB native loads now have the same rejection story as Spark loads. Malformed input lines are captured, counted in `rejectedCount`, written one row per line to the `audit.rejected` table, and, when `sinkReplayToFile` (`SL_SINK_REPLAY_TO_FILE`) is on, collected into a replay file under the domain's replay area that can be dropped back into the landing area and ingested again. A load whose reject count breaches `rejectMaxRecords` (`SL_REJECT_MAX_RECORDS`) fails and leaves the target table untouched, but still writes the replay file since the data is the user's repair input. JSON loads keep `rejectedCount = -1`: DuckDB's `read_json` exposes no rejects table.
- **Installs and upgrades download only what changed** (#1740): every `starlake install` and `starlake upgrade` used to delete and re-download every dependency, so an upgrade that only moved the core jar still pulled about 1.2 GB. The installer now diffs what it wants against what is already on disk and fetches only the difference, keeping a file when its name matches and its size matches the server's `Content-Length`. Re-running an install at the same version drops from roughly 4m15s to 15s and downloads nothing; a version change fetches the core assembly and any genuinely changed connector instead of all 25 artifacts. A single plan is printed before anything is touched, listing what is kept, downloaded and removed. Jars you copied into `bin/deps` yourself are never touched. `starlake reinstall` is unchanged and still wipes `bin/spark`, `bin/deps` and `bin/sl` for a clean re-provision, so it remains the way to heal a poisoned install. Two new flags: `--force` (or `SL_FORCE_DOWNLOAD=true`) restores the old unconditional re-download for one run, and `--dry-run` (or `SL_DRY_RUN=true`) prints the plan and exits without downloading, deleting or rewriting `versions.sh`. Note that the launcher fetches `setup.jar` from the release being installed, so this takes effect once a release ships the new installer.

__Behavior change__:
- **A malformed DSV line no longer aborts a DuckDB native load**: the load used to fail on the first line DuckDB could not parse. The bad line is now skipped, counted as rejected, recorded in `audit.rejected`, and written to the replay file when replay is enabled; the good lines load. If you relied on a bad line failing the whole load, set `rejectAllOnError` (`SL_REJECT_ALL_ON_ERROR`) to true, or cap `rejectMaxRecords` (`SL_REJECT_MAX_RECORDS`).
- **A POSITION cell that fails its type cast now rejects the whole line**: fixed-width native loads previously loaded a non-castable cell as NULL, so the row landed with silently missing data. The line is now rejected and dropped, matching the Spark loader. Loads whose files contain such cells will see row counts drop where NULLs used to appear; the rejected lines are in `audit.rejected` and the replay file.

__Bug fix__:
- **Audit and expectation sinks escape SQL literals consistently** (#1741): the audit trail and the expectations sink inline values into generated SQL, and a value carrying a single quote, a `$`, a backslash or a Jinja delimiter could break the statement or be re-interpreted by the Jinja pass the statement goes through. DuckDB error messages embed the offending input verbatim, so arbitrary loaded data reached that path. Both sinks now share one escaping routine: quotes are escaped, replacements are inserted literally (never as regex patterns), and Jinja delimiters are stripped from audit literals.
- **BigQuery jobs no longer crash the JVM on macOS arm64: Conscrypt is off the classpath** (#1762): google-cloud-bigquery 2.69.0+ activates Conscrypt whenever it is on the classpath, and a version skew made Conscrypt's native initialization abort the whole JVM on macOS arm64, with no exception and no diagnostic (a forked test JVM just dies silently, which is why it long read as a hang and kept google-cloud-bigquery capped at 2.68.0). The skew comes from snowflake-jdbc, which bundles unshaded Conscrypt 2.5.2 classes that pair with the 2.6.x native library of `conscrypt-openjdk-uber`; upstream reports: googleapis/google-cloud-java#14151. `conscrypt-openjdk-uber` is now excluded from the classpath and the assembly, so the Google SDK falls back to the standard JSSE provider everywhere, which also unfroze the spark-4.1-bigquery 0.45.0 and google-cloud-bigquery 2.71.0 upgrades. TLS behavior of BigQuery/GCS traffic is unchanged in practice; it simply always uses the JVM's default provider now.
- **Spark replay files are collision proof and real files again** (#1742): the Spark loader named its replay file `{domain}.{table}.{yyyyMMddHHmmss}.replay`, second resolution only, so two loads of the same table inside one wall-clock second (which autoload produces) silently overwrote each other's rejected lines. Both loaders now write `{domain}.{table}.{yyyyMMddHHmmss}.{jobid}-{inputfile}.replay`; adjust anything that pattern-matches on replay file names. The part-file merge was also dead since Spark 4: the replay "file" was left as a Spark part directory that could not be replayed. It is a plain file again.
- **Superseded dependencies no longer pile up** (#1740): the installer identified a file on disk by an artefact label that did not always match the file it downloads, so some artifacts were never cleaned up. Every python wheel bump left the previous wheel behind in `bin/deps/python-libs`, and every AWS SDK bump left the previous 611 MB `bundle-*.jar` next to the new one. Ownership is now derived from the download URL, so an upgrade removes exactly the versions it replaces. The deliberate cross-major cleanups still work: upgrading from a Spark 3 install still removes the old v1 `aws-java-sdk-bundle-*.jar` and `spark-bigquery-with-dependencies_*.jar`.
- **Failed downloads no longer leave a partial file** (#1740): a download interrupted mid-stream left the bytes it had written in `bin/deps`, where they surfaced much later as an unexplained `ClassNotFoundException`. The partial file is now removed and the install fails with the artifact name and the byte counts.
- **Installing into a path containing a dependency name** (#1740): `deleteDependencies` matched the full path rather than the file name, so installing into a directory such as `/opt/postgresql/starlake` matched every file in `bin/deps` and deleted all of them.
- **Google Cloud Storage authentication outside GCE** (#1739): gcs-connector 4.0.4, new with the Spark 4 migration, defaults `google.cloud.auth.type` to `COMPUTE_ENGINE`, so Spark jobs reading or writing `gs://` failed anywhere outside Google infrastructure with `ComputeEngineCredentials cannot find the metadata server`. The `authType` declared on the connection reached the storage handler but never the Spark session; it is now applied to both, and still defaults to `APPLICATION_DEFAULT`.
- **Spark to BigQuery sinks authenticate to GCS outside GCE**: the #1739 fix covered sessions built from a BigQuery connection, but a Spark session sinking to a BigQuery connection (a Spark transform or load whose target is BigQuery while the default connection is not) still had no `google.cloud.auth.*` keys on its Hadoop configuration, so the spark-bigquery connector's indirect write staged data to the temporary GCS bucket with the `COMPUTE_ENGINE` default and failed outside Google infrastructure with the same metadata-server error. The sink connection's `authType` is now applied to the session's Hadoop configuration before the write.
- **Java sources compiled against the build JDK** (#1736): `javacOptions` used `-source`/`-target` 17, which pins the bytecode version but still compiles against the build machine's class library. On a JDK 21+ machine a source could link against a post-17 API, compile cleanly, and fail at run time for users on JDK 17, the documented minimum. `--release 17` makes that a build error instead.

# 1.8.3:
__Bug fix__:
- **DuckDB extraction finds its tables again** (#1734): `starlake extract-data` against DuckDB aborted with `SL_LAST_EXPORT table not found. Please create it.` after reporting `Found 0 tables`, whatever `SL_CREATE_SCHEMA_IF_NOT_EXISTS` was set to. duckdb_jdbc 1.5.3 (shipped since 1.6.0) reports base tables with the JDBC standard type `TABLE` instead of `BASE TABLE`, so the DuckDB workaround that rewrote `TABLE` to `BASE TABLE` made every table-metadata lookup return nothing: neither the audit table nor the tables to extract were ever found. Both spellings are now passed, which works on old and new drivers alike.

# 1.8.2:
__Rebrand__:
- **Starlake Starflow**: the product is now named Starflow (Starlake is the umbrella brand). The CLI version banner, help text, installer messages, and documentation say Starflow. **Nothing technical changes**: the binary is still `starlake`, packages and Maven coordinates stay `ai.starlake`, and `SL_*`/`STARLAKE_*` environment variables, config keys, and YAML formats are untouched. The repository moved to `github.com/starlake-ai/starflow`; old URLs redirect, and all download URLs now point at the new location.

__Bug fix__:
- **OVERWRITE transforms insert by name, never by position** (#1722): overwriting an existing table used a positional `INSERT` on most engines, so a SELECT whose column order diverged from the table's could silently write every value into the wrong column, or fail with a confusing count/cast error. All engines now pass the explicit column list resolved from the SELECT: values land in the columns of the same name regardless of SELECT order, and a column the table does not have fails loudly with a clear message.

__Improvement__:
- **Actionable schema-mismatch errors**: when a transform fails because the SELECT returns columns the target table lacks, the error now names the missing columns and prints the exact commands that fix it (`starlake transform --name <task> --sync-apply`, then re-run).
- **Automatic SQL-to-YAML sync (opt-in)**: with `SL_SYNC_SQL_WITH_YAML=true`, a transform aligns the task's YAML attributes with its SQL before running, so adding a column anywhere in the SELECT evolves the target table with no manual step. Off by default because it rewrites `.sl.yml` files in your project.

# 1.7.2 (maintenance):
__Bug fix__:
- **OVERWRITE transforms insert by name, never by position** (#1722): same fix as 1.8.2, backported to the 1.7 line.

__Improvement__:
- **Actionable schema-mismatch errors** and the opt-in `SL_SYNC_SQL_WITH_YAML` sync, backported from 1.8.2.

# 1.8.1:
__Improvement__:
- **Smarter upgrades**: `starlake.sh`/`starlake.cmd upgrade` gained a `--version` flag, re-provisions Spark and its connectors whenever the target version changes, and guards against mixing artifacts from different versions in one installation.
- **API version resolution**: `SL_API_VERSION` now defaults to the latest starlake-api release published for `SL_VERSION`'s branch, so core and api stay aligned without pinning it manually.

__Bug fix__:
- **Upgrade honors recorded ENABLE flags**: the upgrade no longer re-enables everything through a faulty `ENABLE_ALL` short-circuit, reads the MariaDB flag from its actual file key, and never disables dependency categories introduced after the source install.
- **Windows upgrade**: fixed two batch pitfalls that broke `starlake.cmd`'s non-interactive upgrade.
- **Reproducible installs**: pinned jsqltranspiler/starlakejdbc versions ship verbatim in releases, and spark-redshift 7.0.0 is provisioned from its GitHub release.

# 1.8.0:
__Improvement__:
- **Spark 4.1.3**: core, streaming and api all run on Spark 4.1.3 (Hadoop 3.4.2, Jackson 2.21.2). XML loading now uses Spark's built-in XML data source (the `com.databricks:spark-xml` dependency is gone), ANSI mode stays off for Spark 3 behavior parity, and the installer provisions Spark 4 era connectors (Iceberg 4.1 runtime, spark-redshift 7.0.0, starlake-streaming 1.4.0, Snowflake JDBC 4.3.3, Redshift JDBC 2.2.8, PostgreSQL 42.7.11).
- **POSITION files in native loaders**: fixed-width (POSITION format) files are now loaded natively by the DuckDB and Snowflake loaders, no Spark required.
- **Load engine introspection**: the native-vs-Spark loader decision is exposed as `IngestionJob.selectLoader`/`loadRequiresSpark`.
- **UI in the api zip**: the release flow builds starlake-ui and injects the static export into the starlake-api zip.
- **Per-project DuckDB pool clearing**: `clearDuckdbPool` accepts a predicate so one project's connections can be cleared without touching the rest.
- **DuckDB 1.5.5.1**: aligned across build, installer and docker images; docker images now include python3 so PySpark transform tasks run out of the box.

__Bug fix__:
- **Autoload**: tables already defined in the project are skipped during inference instead of failing the whole autoload.
- **Validate**: duplicate schema-validation errors are collapsed again (regression from the json-schema-validator 2.0.4 upgrade).
- **Bootstrap**: the sample project ships a valid schedule and an autoload-ready data layout.
- **DuckDB nested JSON**: the nested-JSON insert in the DuckDB native loader was built but never executed.
- **Setup**: the API zip is installed for real (right file moved, overwritten, verified); the launcher follows the OS address ordering instead of forcing IPv4 first.
- **BigQuery CLS**: the DataCatalog policy client is only built when column-level security is actually used.

# 1.7.1:
__Improvement__:
- **All artifacts on GitHub Releases**: SNAPSHOT builds of starlake-core (assembly jar) and starlake-api (zip) are now published to a rolling pre-release tagged `v<version>-SNAPSHOT` on starlake-ai/starlake, with sha256 companions, replacing Sonatype snapshot publishing entirely. Setup and CI download scripts use one URL scheme for snapshots and releases. The release flow deletes the stale snapshot pre-release when the version ships.

# 1.7.0:
__Improvement__:
- **Quack server CLI**: New `starlake quack` command — host a Quack DuckDB query server (exposing a DuckLake without sharing object-storage credentials with clients) directly from the Starlake JVM. Actions: `serve` (foreground), `start` (detached daemon, state under `$SL_ROOT/.quack/`), `stop`, `list`, `stop-all`. Companion client-side recognition: connections whose `preActions` contain a `'quack:` ATTACH are pooled distinctly so multiple Quack clients don't collide. Token + bind + port can be set via connection options (`quackServerToken`, `quackBind`, `quackPort`) or per invocation (`--token`, `--bind`, `--port`). Default bind is `127.0.0.1` — use a reverse proxy with TLS to expose on the network.
- **Upgrade DuckDB**: Update DuckDB JDBC to 1.5.3 so the `quack` extension is available as a core extension (it lives in `core_nightly` on 1.5.2).
- **Arrow Flight SQL client**: Any Flight SQL endpoint (quack-on-demand gateway, GizmoSQL, Dremio, ...) is now a regular Starlake JDBC connection: `url: "jdbc:arrow-flight-sql://host:port?useEncryption=true&tenant=acme&pool=bi"`. The query string is passed to the Arrow driver untouched (TLS flags consumed by the driver, gateway routing params forwarded to the server). The driver class defaults to the official Arrow Flight SQL JDBC driver, downloaded by setup when `ENABLE_FLIGHTSQL` is on (version via `FLIGHT_SQL_JDBC_VERSION`). Flight SQL is a transport: the SQL dialect of the backing engine is chosen with the `dialect` connection option (default `duckdb`). The client stays fully remote: client-side ducklake/quack ATTACH rewriting and local DuckDB session setup (S3 secrets, home_directory) are skipped for Flight connections.

__Breaking change__:
- **`gizmosql` command removed**: The GizmoSQL process-manager integration (`starlake gizmosql start|stop|list|stop-all`, the `gizmosql.url` / `gizmosql.apiKey` settings and `SL_GIZMO_URL` / `SL_GIZMO_API_KEY` env vars) is gone. Expose DuckDB/DuckLake through any Arrow Flight SQL server and connect with a `jdbc:arrow-flight-sql://` connection instead.

__Bug fix__:
- **Domain lookup with shared physical schema**: Fix nine sites that picked the first logical domain matching a `finalName` and scoped table search inside it, silently dropping tables owned by sibling logical domains renamed to the same physical schema. Affected paths: `AutoTask.attDdl` (missing DDL mappings in temp tables), `SchemaHandler.findTableNames`, `AutoTaskDependencies.enrichItemWithColumns`, three sites in `TaskViewDependency` (schedule, parent-table resolution, writeStrategy/freshness), `ExtractBigQuerySchema` (incomplete exclusion list), and `FreshnessJob` (skipped freshness probes). In `AclDependencies`, `.toMap` on a key keyed by `finalName` collapsed duplicates — replaced with `groupBy` merge so RLS/ACL data from all matching domains is preserved.

# 1.5.15-SNAPSHOT:
__Improvement__:
- **REST API extraction**: New generic REST API extractor for SaaS/API data ingestion. Two new CLI commands: `extract-rest-schema` (infer table schemas from API responses) and `extract-rest-data` (fetch data to CSV or JSON Lines files). Features:
  - **Authentication**: Bearer token, API key, HTTP Basic, OAuth2 client credentials with automatic token refresh.
  - **Pagination**: Offset, cursor, Link header (RFC 5988), and page number strategies.
  - **Rate limiting**: Configurable requests-per-second throttling.
  - **Retry**: Configurable max retries with exponential backoff on 429/5xx/connection failures.
  - **Timeouts**: Configurable connect and read timeouts.
  - **Proxy**: HTTP proxy support with optional authentication.
  - **TLS/mTLS**: Custom CA certificates, client certificates, and insecure mode for development.
  - **Incremental extraction**: Track last extracted value via `incrementalField`, state persisted between runs.
  - **Resume on failure**: `--resume` flag skips already-extracted pages and continues from where extraction failed.
  - **Parent-child endpoints**: `{parent.fieldName}` path placeholders for dependent sub-resources.
  - **JSON Lines output**: `--outputFormat jsonl` preserves nested JSON structure without flattening.
  - **Response validation**: `errorPath` detects error indicators in HTTP 200 responses.
  - **XML support**: Automatic XML-to-JSON conversion for APIs returning `application/xml`.
  - **Schema evolution detection**: Warns when API response structure changes between extractions.
  - **Conditional requests**: ETag/If-Modified-Since support to skip unchanged data.
  - New `REST` connection type (aliases: `HTTP`, `API`).
  - JSON schema validation for `restAPI` extract configurations.
  - Sample extraction configs for 7 SaaS APIs: Slack, Jira, Twitter/X, Salesforce, HubSpot, Stripe, and GitHub (`samples/api/`).
- **Preload sentinel path**: The `preload` command now supports `--notReadySentinel <path>` to write a zero-byte marker file when no files match the expected pattern. Orchestrators can check for the sentinel to distinguish "not ready, retry later" (sentinel present, exit 0) from actual failures (no sentinel, non-zero exit). Supports local filesystem, GCS, S3, and HDFS paths.
- **BigQuery data branching**: New `SL_DATA_BRANCH` support for BigQuery native API. When set (via env var or connection options), writes are redirected to a branch dataset using BigQuery zero-copy `CLONE`, mirroring starlakeJDBC's branching mechanism. Works for both Spark and native execution paths on transforms and loads.
- **BigQuery JDBC branching**: Extend starlakeJDBC driver wrapping to BigQuery JDBC connections (alongside existing Snowflake support).
- **Upgrade DuckDB**: Update DuckDB to 1.5.2.0.
- **Upgrade starlakeJDBC**: Update starlakeJDBC to 0.7.
- **CI PySpark support**: Install Python 3.12 and PySpark 3.5.8 in CI workflows for PySpark-based tests.
- **Upgrade self-update**: The `starlake upgrade` command now downloads the latest starlake script from GitHub before proceeding, ensuring the upgrade logic itself is always up to date.
- **CI**: Trigger `snapshot-docker-no-tests` workflow automatically after `snapshot-jar-only` succeeds.
- **Bootstrap DuckDB extensions**: Install configured DuckDB extensions in `datasets/duckdb.db` during project bootstrap.
- **Site ReactFlow toggle attributes**: Add show/hide attributes button on lineage and relation diagrams. When hidden, edges fall back to table-level connections.
- **Site transform relations attributes**: Populate columns in transform relation diagrams from load table schemas and task attribute definitions.

__Bug fix__:
- **Spark BigQuery location**: Pass all connection options (including `location`) to the Spark BigQuery reader, ensuring queries run in the correct region instead of defaulting to US.
- **Spark BigQuery materializationDataset**: Fix `application.sl.yml` to respect `SL_SPARK_BIGQUERY_MATERIALIZATION_DATASET` env var via Jinja, preventing region mismatch when the hardcoded dataset is in a different location.
- **Spark BigQuery validation**: Fail early with a clear error if `materializationDataset` is not configured before running a BigQuery SQL query via Spark.
- **DuckDB JDBC sink**: Use parquet intermediate format for all DuckDB write paths.
- **DuckDB secret_directory**: Fix setting order to prevent Secret Manager error.
- **PySpark to BigQuery sink**: Fix `SparkAutoTask.buildDataFrameToSink()` to support PySpark tasks sinking to non-FS targets (BigQuery, JDBC). Previously PySpark tasks only worked with filesystem sinks.
- **DuckDB on Windows**: Fix JDBC URL parsing and path normalization for Windows paths.

# 1.5.14:
__Improvement__:
- **ACL export command**: New `starlake acl --export` command to export ACL/RLS definitions as YAML using Jackson serialization.
- **ProjectCompare enhancements**: Support deep nesting in diff with qualified field paths, show field names in compare report metadata changes, recurse into nested case classes.
- **Upgrade command overhaul**: Install `starlake-api` from zip archive instead of individual JARs (matching Setup.java behavior). Self-update the starlake script on upgrade before proceeding.
- **Download progress bar**: Display curl progress bar during artifact downloads in starlake.sh and starlake.cmd.
- **Windows support**: Add Windows installation instructions to README. Fix CRLF line endings for starlake.cmd. Ensure CRLF normalization in setup.ps1 after downloading starlake.cmd.
- **Bootstrap CLAUDE.md**: Add starlake CLI path guidance to bootstrap CLAUDE.md templates.
- **Default SL_API_STARLAKE_CORE_PATH**: Automatically default to starlake script location.
- **Code quality**: Close resource leaks, add custom exceptions, replace assert with require, add pool shutdown. Refactor LocalStorageHandler and HdfsStorageHandler.

__Bug fix__:
- **BigQuery foreign keys**: Check referenced table exists before adding foreign key constraint.
- **Jinjava templates**: Fix syntax replacing is-not-empty with length filter.
- **Assembly shading**: Resolve MethodTooLargeException during assembly.
- **SchemaHandler caching**: Fix caching issue in ProjectCompare.

__Dependencies__:
- Bump starlake-jdbc from 0.4 to 0.6
- Bump jSqlParser from 5.3.210 to 5.3.218
- Update DuckDB JDBC to 1.5.1.0

# 1.5.13:
__Improvement__:
- **IngestionJob refactoring**: Decomposed the monolithic IngestionJob trait into focused single-responsibility traits: IngestionAudit (audit logging), IngestionExpectations (expectations and metrics), IngestionAcl (Hive/JDBC ACL management), SparkIngestionPipeline (Spark DataFrame pipeline methods).
- **IngestionCounters.aggregate**: Extracted counter aggregation logic into a companion object method for reuse.
- **Ingestion performance**: Use localCheckpoint to ensure source files are read only once during ingestion, truncating lineage for better performance.
- **Data-driven isNativeCandidate**: Replaced repetitive match arms with Map lookup.
- **Code cleanup**: Removed unused imports in Settings.scala.
- **In-place ingestion**: New `--inPlace` flag on the `load` command to ingest files directly from their current location without moving or deleting them.
- **Bidirectional Kafka-BigQuery**: The `kafkaload` command now supports BigQuery as both a source and sink format. Use `--write-format bigquery` to offload Kafka topics to BigQuery tables (batch and streaming), or `--format bigquery` to load BigQuery tables/queries into Kafka topics. Streaming writes use `foreachBatch` for Spark 3.5+ compatibility.

__Bug fix__:
- **Upgrade command**: Derive snapshot version from Maven Central latest release instead of querying stale Sonatype snapshots repository, matching setup.sh logic (starlake.sh and starlake.cmd).
- **Temp table cleanup in native loaders**: Temporary `zztmp_` tables used during two-step native loads (DuckDB, Snowflake, BigQuery) are now cleaned up in a `finally` block, ensuring they are dropped even when the second step fails.

# 1.5.12:
__Improvement__:
- **Standalone site generation**: The `site` command now generates a self-contained responsive HTML website instead of Docusaurus MDX. Features sidebar navigation, tabbed views, and modern CSS.
- **ReactFlow diagrams**: Relations, Lineage, and Access Control tabs render interactive diagrams using ReactFlow with dagre layout (ported from starlake-ui2), replacing static SVG images.
- **SQL/Python syntax highlighting**: Code blocks in task pages display with syntax coloring (Material Oceanic palette) and line numbers.
- **Jinjava template engine**: All templates migrated from SSP (Scalate) and Mustache to Jinja2 (.j2) via Jinjava. Scalate dependency removed.
- **Setup installer**: Snapshot versions removed from the version selection menu in setup.sh/setup.ps1.

# 1.5.11:
- Code cleanup (unused imports)

# 1.5.10:
- Skipped

# 1.5.9:
__Improvement__:
- Setup auto-resolves starlake version from Maven Central when SL_VERSION is not set
- All Setup dependencies (BigQuery, Snowflake, DuckDB, etc.) are now enabled by default
- Setup proceeds immediately to installation after version selection — no interactive dependency menu
- Windows support for Setup installer

__Bug fix__:
- Fix URL query string leaking into downloaded filenames during setup
- Fix local-release.sh failing silently when sourcing bash profile under `set -u`

# 1.5.7:
__Improvement__:

__Bug fix__:
- Expectations on BigQuery should be merged using UNION ALL
- Orchestration uses now the rest instead of the gRPC api to avoid issues on some operating systems  

# 1.5.6:
__Improvement__:
- add support for inferring starlake schema from json schema file
- add agent skills
- generate documentation as json files using the format parameter in the site command. Used but starlake-site-builder to expose documentation in a website.
__Bug fix__:
- Fix foreign key display in GraphViz/ Reactflow diagrams


# 1.5.3:
__Improvement__:
- handle jsonSchema type in openapi schema extraction
- enable concurrency for duckdb connection
- add PollException to bigquery retryable exception 
- add new parameters SL_ON_EXCEPTION_RETRIES to specify the number of attempts of a retryable task on eligible exceptions
- support rename on nested fields using spark engine
- Use port 9900 for starlake serve by default to avoid conflict with minio when running locally on trino
- **BREAKING CHANGE** OPS renamed to OP
- Airflow 3 Support

__Bug fix__:
- drop empty headers or null in native loader
- ingestion failure when detailed load audit is enabled
- infer-schema with complex recursive arrays of struct
- validation on null array with spark engine



# 1.5.1:

__Improvement__:
- look at bigquery job's exceptions recursively to check for a retry
- **BREAKING CHANGE** New column has been added to the AUDIT table to handle state aware orchestration inside Snowflake Tasks

__Bug fix__:
- schema and data extraction runs in parallel again
- bigquery native load didn't merge file's DSV schema with starlake schema before checking for two steps load
- reenable string literal escape during ingestion

# 1.5.0:
__Improvement__:
- add `SL_PRUNE_PARTITION_ON_MERGE` settings to prune partition on merge. Currently for bigquery only. Recommended to be set to true for load scenarios with merge.
- add `partitionPruningKey` and `quotedPartitionPruningKey` variables in write strategy templates. They are only set when target table's partition column is one of the merge keys and feature is enabled.
- chunk log entries for gcp logs in order to avoid `INVALID_ARGUMENT: Request payload size exceeds the limit: 10485760 bytes`
- retry on `TimeoutException` wrapped into `VerifyException`
- It is now possible to run starlake in server mode without installing the API separately.

__Bug fix__:
- fix index out of bound exception when extracting table name from file name
- add rate limit exception retry during table deletion
- fix premature shutdown of parallel executions
- fix incoming data kept for current partition day only when table is partitioned with bq native and requires temporary tables. Now, it follows target expiration. Affected jobs met the criteria below and is recommended to upgrade to this version:
  - target table is partitioned
  - incoming data partitions are older than yesterday 
  - and one of:
    - any load job with scripted fields or ignored fields
    - use merge strategy: scd2, upsert_by_key, delete_then_insert, upsert_by_key_and_timestamp
    - filter incoming data
    - archiveTable
    - detailedLoadAudit is enabled with multiple files to ingest at once (SL_GROUPED set to true)

# 1.4.0

__New Feature__:
- add the ability to have ingestion audit per input file by setting SL_DETAILED_LOAD_AUDIT to true. Useful when there is too many files that generates log entry or sql query higher than the limit.

__Improvement__:
- add rawDomains variable in dag templates in order to have access to the whole domain configuration
- add rawDomain variable to filename variable.
- minimize memory usage inference-schema and adjust attributes types
- inference-schema detects more timestamp pattern
- add confluent setup that can be enabled via ENABLE_KAFKA
- when variant is detected inside a schema for bigquery, intermediate format is forced to AVRO. Indirect mode still needs to be set manually.
- **BREAKING CHANGE** flat and tree row validator have been unified and is optimized by spark
- **BREAKING CHANGE** schema inference consider Numbers starting with 0 as String, such as for company identifier
- **BREAKING CHANGE** schema inference consider Numbers starting with + as String, such as a telephone number
- Move files in parallel during ingestion phase. In order to increase parallelism, set SL_MAX_PAR_COPY. Default to 1.
- add encoding option to schema-inference

__Miscellaneous__:
- **BREAKING CHANGE** default value don't apply on empty string directly. It depends on the definition of emptyIsNull instead. So if emptyIsNull=true then default value is used
- removed RDD usage
- revamped validation phase.

__Bug fix__:
- Fix file pattern inference when last character is not a letter or digit.
- JSON type ingestion in bigquery are now created with JSON type instead of String.
- excluded table during data extraction defined in jdbcSchema are now taken into account
- if column is renamed, check pattern of renamed column instead of original name since it is the target table column's name during schema extraction
- restore time expiration for temporary tables
- **BREAKING CHANGE** when no fields could be inferred from input, inferred schema now fails


# 1.3.0
__New Feature__:
- Extract Starlake schema from OpenAPI definition
- Fallback to variant type when struct's attribute has invalid field names 

# 1.2.2
__Bug Fix__:
- fix usage of technical columns when load table is set to overwrite
- fix gcp log serialization
- fix tree validation
- fix intermediate format to orc rules
- fix conversion from spark schema to starlake schema
- fix template resolution
- fix merge statement when used with quoted column

# 1.2.1

__Bug Fix__:
- propagate final name and variant type for nested struct

# 1.2
__New Feature__:
- Custom DDL mapping for JDBC datawarehouses (Postgres, Snowflake, Redshift, Synapse ...)
- Unit tests for transforms
- Excel export
- Custom write strategies using Jinja2
- The following commands now use HDFS client to interact with files and enables cloud storage support such as S3 or GCS:
  - extract-schema
  - extract-data
  - infer-schema
  - yml2xls
- add stringPartitionFunc attribute to table extraction definition
- Support load unit tests
- add data and schema extraction from sql query for JDBC connection
- migrate command added in order to ease migration between version
- domain template used during schema extraction is now splitted in two files: domain-template and table-template. Table-template are prefixed with `_table_` and domain template may be prefixed with `_domain_` with the config file name. Ex: `_table_config.sl.yml`.
- CURRENT_DATE, CURRENT_TIME and CURRENT_TIMESTAMP are now supported on a per call level during tests
- make comet_input_file_name in bigquery native load as precise as in spark when files are grouped
- Support VIEW materialization
- Testing for load & transform

__Bug Fix__:
- Amazon RedShift write strategy templates
- Add support for Int and Short result in stringHashFunc. Some database don't support implicit cast.
- Fix incremental next query
- Fix restricted renamed column and pk renaming
- Fix comet_input_file_name usage in native bigquery load
- Inherit property from default transform

__Improvement__:
- add log during long extraction around every 30 seconds
- primary and foreign keys extraction failure are not considered as errors anymore
- make data extraction in parallel on schema's level

__Miscellaneous__:
- log level switched to error instead of info. In order to restore previous behavior, set `SL_LOG_LEVEL` to `info`.

__Deprecations removal__:
- `tables` attached to domain description or table description in load stage is not authorized starting from 1.2.0 but a config migration is automatically done for prior configs

# 1.1.1:
__Improvement__:
- add git hash or timestamp if no git info to printed SNAPSHOT version. Requires SBT reload to get new settings.

# 1.1.0:
**BREAKING CHANGE** 
- Data extraction didn't fail on table's extraction failure. In order to keep behaviour, use `--ignoreExtractionFailure`
- Default data extraction output dir is now in 'metadata/extract' instead of 'metadata/load'.
- Defining yaml config file without specifying explicitly one container root attribute is now prohibited
- In load files, can't use `schemas` anymore. Use `tables` instead.
- Default timestamp pattern for data extraction is now the iso format 'yyyy-MM-dd'T'HH:mm:ss.SSSXXX'. To restore previous behavior, set timestamp pattern to 'yyyy-MM-dd HH:mm:ss'

__Bug Fix__:
- concurrent schema extraction close resource prematurely
- fix versions.sh file for linux
- update dockerfile to take environment variable into account
- Throw expected exception when no connection ref found.
- turn missing additional columns optional on native bigquery csv data ingestion
- fix quote on data extraction when no partition is given. Failure occurs when query don't quote with '"'
- table's metadata merge during schema extraction now takes `sink`, `ignore` and `directory` attribute into account.
- Use default load format during native ingestion
- Mysql extraction could fetch wrong table's information
- Data extraction fresh enough was done on any success state, it now only consider successful extractions
- Align infered schema primitive's type with the one declared `types.sl.yml`.
- Fix dockerfile for latest Alpine by adding bash package
- Fix precedence of data extraction mode
- Handle null pointer exception on json schema inference
- Infer schema from complex json with arrays and struct

__Improvement__:
- added `auditConnectionRef` to jdbc extract schemas to be on pair with connectionRef behavior
- warn when starlake version is not installed yet and user want to use it
- added support for mysql extraction
- add the ability to rename column during schema and data extraction
- enhance user error message when defined types is not declared in types
- Schema inference for DSV files improved in type inference

__Feature__:

- generic templating framework for dag generation through the definition of a python library for starlake jobs
- load gzip compressed files (.gz extension) into bigquery
- add adaptive load and supports the following strategy: OVERWRITE, APPEND, UPSERT_BY_KEY, UPSERT_BY_KEY_AND_TIMESTAMP, OVERWRITE_BY_PARTITION

# 1.0.0:
- **BREAKING CHANGE**
  - STAGE no more used in MetricsJob and Expectations. Existing Metrics Database need to be updated.
  - Remove deprecated metadata.partition property. Now part of Sink
  - Remove deprecated metadata.xml property. Now part of metadata.options

__Feature__:
- CLI now support multiple version of starlake at once and use the correct one based on sl_versions.sh/cmd in SL_ROOT
- CLI can now upgrade all components except HADOOP extra elements on windows 
- Support any JDBC compliant database
- Add archive table support for BigQuery
- Configure CSV data extraction output format
- Amazon Redshift support
- Expectations macro support

__Improvement__:
  - Count null partition rows as rejected with dynamic partition overwrite
  - **BREAKING CHANGE** Extract-schema sanitize domain name if sanitizeName is true. Have same value for domain name and its folder. By default sanitizaName is false.
  - 'directory' is not mandatory in extract template
  - load individual domain only in extract-schema

__Bug Fix__:
- Data extraction retrieve last extraction date time but didn't get the right one for partitionned tables.

# 0.8.0:
- ** DEPRECATED **
  - All date time related variables are now deprecated aka; sl_date, sl_year ...

- **BREAKING CHANGE** 
  - extract-schema command line option 'mapping' replaced by 'config' 
  - kafkaload takes now a connection ref parameter
  - application.conf replaced with application.sl.yml or application.yml in metadata folder
  - SL_FS no more used. Set SL_ROOT to an absolute path instead
  - SL_ENGINE no more used. engine is derived from connection
  - format renamed to sparkFormat in connections.
  - COMET_* env vars replaced definitely with SL_* 
  - Sinks "name" attribute renamed to "connectionRef"
  - extensions no more used in file detection. Table patterns are directly applied to detect correct extensions 
  - Default connection ref may be defined in the application.yml file
  - Sink name in XLs files is now translated to a connection ref name
  - "domains" and "jobs" folders renamed to "load" and "transform" respectively
  - "load" and "watch" commands are now merged into one command. They both watch for new files and load them
  - globalJDBCSchema renamed to default
  - SL_DEFAULT_FORMAT renamed to SL_DEFAULT_WRITE_FORMAT
  - SINK_ACCEPTED and SINK_REJECTED  duration are not logged anymore. Only full time LOAD and TRANSFORM are logged
  - configuration files have now the .sl.yml extension
    - On Linux/MacOS, you may have to run the following command to make it work: 
    ```find . -name "*.comet.yml" -exec rename 's/\.comet.yml$/.sl.yml/' '{}' +``` # On MacOS install first with brew install rename
    - On Windows, you may have to run the following command to make it work: 
    ```Get-ChildItem -Path . -Filter "*.comet.yml" -Recurse | Rename-Item -NewName { $_.name -replace '\.comet\.yml$','.sl.yml' }```

__Feature__:
- Databricks on Azure is now fully documented
- Auto merge support added at the task level. MERGE INTO is used to merge data into the target table automatically.
- Use Refs file to configure model references
- Support native loading of data into BigQuery
- Define JDBC connections and audit connections in metadata/connections.sl.yml
- schema extraction and features relying on it benefit from parallel fetching
- use load dataset path as default output dir if not defined for schema inference
- have same file ingestion behavior as spark with big query native loader. Loader follows the same limit as bq load.
  Don't support the following ingestion phases:
  - line ignore filter
  - pre-sql
  - post-sql
  - detailed rejection
  - udf privacy
  - data validation
  - expectations
  - metrics
  - distinct on all lines
  - unique input file name with grouped ingestion

- sink become optional in spark job and can fallback into global connection ref settings
- add dynamicPartitionOverwrite sink options. Available for bigquery sink and file sink. No need to set
  spark.sql.sources.partitionOverwriteMode.


__Bug Fix__:
- **BREAKING CHANGE** the new database and tenant fields should be added to the audit table.
- forceDomainPattern renamed in order to be overridable with environment variable
- audit log was not in UTC when loaded from local
  Please run the following SQL to update your audit table on BigQuery:
```
  ALTER TABLE audit.audit ADD COLUMN IF NOT EXISTS database STRING;
  ALTER TABLE audit.audit ADD COLUMN IF NOT EXISTS tenant STRING;
```

__Feature__:
- extract-schema keep original scripted fields and merge attributes' parameters
- extract-schema quote catalog, schema and table name. 

__Deprecated__:
- **BREAKING CHANGE** Views have their own sections. Views inside jobs are now deprecated.

__Fix__:
- Take into account extensions in domain / metadata attribute
- Deserialization of privacy level was 'null' instead of its default value PrivacyLevel.None 
- log failure in audit during ingestion job when unexpected behavior occurs
- switch audit log and RLS queries as interactive to wait for job output to avoid any async exception and improve job output result accuracy
- escape string parameters while using native query

# 0.7.4:
__Deprecated__:
- **BREAKING CHANGE** Env vars that start with COMET_ are now replaced with SL_ prefix for starlake.cmd

__Feature__:
- Add SL_PROJECT and SL_TENANT env vars to be used in audit table

__Improvements__:
- retry on retryable bigquery exception: rateLimitExceeded and duplicate
- avoid table description update if it didn't change
- avoid table's column description update if it didn't change

__Bug Fix__:
- avoid swallowed exception related to BigquerySparkJob

# 0.7.3:
__Feature__:
- **BREAKING CHANGE**: Rename "cleanOnExtract" to "clean" in ExtractData CLI
- Imply SL_HIVE=true implicitly when running on Databricks
  
__Bug Fix__:
- report correct JSON accepted lines in audit and added unit test
- Resolve env vars in metadata/application.conf

# 0.7.2:
__Feature__:
- allow full export for tables and use partition column only to speed up extraction
- allow to force full export. Useful for re-init cases.
- allow to change date and timestamp format during data extraction
- allow to prevent extraction if last extraction is recent enough
- allow to clean all files of table only when it is extracted
- allow to in/exclude schemas and/or tables from extraction
- allow to filter table data before sinking it.

__Bug Fix__:
- Use audit connection settings while fetching last export and its column quotes
- Division by zero when computing progress bar
- Human Readable throw exception when elapsed time is 0
- **Breaking Change** Make table's fetchSize to have higher precedence than the one defined in jdbcSchema.
- list command for internal ressources doesn't work for yml2dag
- **Breaking Change** Make default configuration of CSV writer in extract-data to match default value of Metadata.
- keep original args in starlake.sh  when they have spaces

# 0.7.1:
__Feature__:
- add support for parallel fetch with String in some databases and give the ability to customize it.
- Add support for running as a standalone docker image on any cloud
 
__Performance__:
- disable table remarks fetch during data extraction
- add parallelism option to data extraction and fetch tables in parallel along with their partitions fetching

__Refactor__:
- rely on a csv library during data extraction

__Bug Fix__:
- use different quote for audit connection

# 0.7.0
__Deprecated__:
- Env vars that start with COMET_ are now deprecated. replace prefix with SL_

__New Feature__:
- Add Project diffs and produce HTML report
- Import existing BigQuery Datasets and Tables
- Generate Dataset and Table statistics
- upsert table description
- Support freshness in command line mode (getting ready for dependency mode)
- Extract BigQuery Tables infos to dataset_info and table_info tables
- Import BigQuery Project into external metadata folder
- Automatically switch to ORC when ingesting complex structures (array of records) into bigquery (https://github.com/GoogleCloudDataproc/spark-bigquery-connector/issues/251)
- Turn schema extract pattern to a template
- Add global jdbc schema attributes in order to set common attributes once
- Always propagate domain's metadata to tables
- Order column extraction from extract-schema according to database column order
- Set domain description if given on bigquery
- Add the ability to consider empty string as valid value for required String
- Apply trim on all numeric during schema extraction. Have higher precedence than the one defined in the template.
- **BREAKING CHANGE** Add `normalized_domain` variable for schema extraction. `domain` keep the original name.
- keep user changes if set in domain's metadata or table information. Domain-template and other rules that apply to it still have higher precedence.
- Generate domain dags from yml via yml2dag command
- Env vars should start with SL_. Starting with COMET_ is snow deprecated
- Extract database data using multi threading
- Extract Database data in delta mode

__Bug Fix__:
- **BREAKING CHANGE**: Make directory mandatory only when feature require it. If you rely on exception while generating YML files from xls and vice-versa for any missing directory, you'll have to change. 
- Upsert table description for nested fields
- Restore the ability to override intermediate bq format
- Exclude specific BQ partitions when applying Merge with a BQ Table
- Apply spark options defined in the job description (sink) when saving into file
- archived Spark versions may be now referenced in starlake CLI (@sabino).
- Use gs if full uri is given even if default fs is file
- Remove lowercase on various name in extract-script in order to make it coherent with extract-schema
- remove strip comments
- **BREAKING CHANGE**: support other projectId for bqNativeJob:
- close resources for schema extraction
- escape replacement value
- **BREAKING CHANGE** domain template in extract-schema is no more interpolated since we plan to use domains accross multiple environment
- **BREAKING CHANGE** use original domain and table's name. Applies to starlake folder and audit logs. 

# 0.6.3
__New Feature__:
- Support task refs in job definition files
- Support multiple buckets for between domain files and between domain files and metadata

# 0.6.2
__Bug Fix__:
- allow bigquery job to work on a dataset of another project based on dataset name combined with projectId

__New Feature__:
- Support BigQuery IAM Policy Tags
- Support task refs in autojob file
- Support materialized views in autojob

- __ Breaking Changes__
  XLS and YML readers renamed. Breaking change if you are calling them outside the starlake command line

__Bug Fix__:
- beauty fail when no SQL is defined for a transform task
- make it build on windows
- fix quickstart bootstrap

__Build__:
- add default sbt options and force test file encoding to be UTF-8

__Doc__:
- enhance quickstart guide
- fix some typos

# 0.6.1
__ Breaking Changes__
- Extract has been refactored to 3 different scripts: extract-schema, extract-data and extract-script

# 0.6.0
__New Feature__:
- Support for Jinja templating everywhere
- area property is now ignored in YAML files
- Support for Amazon Redshift and Snowflake
- Quickstart documentation upgraded
- single command setup and run using starlake.sh / starlake.cmd
- Updated quickstart with docker use
- Infer schema now recognize date as date not timestamp

# 0.5.2
__New Feature__:
- Domain & Jobs delivery in rest api

# 0.5.1
__Bug Fix__:
- Support dynamic value for comet metadata through rest api.


# 0.5.0
__New Feature__:
- Add Server mode
__Bug Fix__:
- Extensions may be defined at the domain level

# 0.4.2
__Bug Fix__:
- Use Spark Project Jetty shaded class to remove extra jetty dependency in Starlake server

# 0.4.1
__New feature__:
- Added "serve --port 7070" to start starlake in server mode and wait for requests

# 0.4.0
__New feature__:
- Support any source to any sink using kafkaload including sink and source that are not kafka. This has been possible at the cost of a breaking change
- Support table and column remarks extraction on DB2 iSeries databases

__CI__:
 - remove support of github registry
 - Remove scala 2.11 support

# 0.3.26
__New feature__:
- Support JINJA in autojob
- Support external views defined using JINJA
- File Splitter allow to split file based on first column or position in line.

# 0.3.25
__New feature__:
- Add ACL Graph generation

# 0.3.24
__Bug Fix__:
- Improve GraphViz Generation

# 0.3.23
__Bug Fix__:
- Generate final name in Graphiz diagram

# 0.3.22
__New feature__:
- Improve cli doc generation. Extra doc can be added in docs/merge/cli folder
- prepare to deprecate xml tag in metadata section.

__Bug Fix__:
- Code improvement: JDBC is handled as a generic sink
- add extra parenthesis in BQ queries only for SELECT and WITH requests


# 0.3.21
__New feature__:
- Reduce assembly size
- Update to sbt 1.7.1
- Add interactive mode for transform with csv, json and table output formats
- Improve FS Sink handling

__Bug Fix__:
- Support empty env files

# 0.3.20
__Bug Fix__:
- Keep retrocompatibility with scala 2.11

# 0.3.19
__New feature__:
- Handle Mixed XSD / YML ingestion & validation
- Support JSON / XML descriptions in XLS files
- Support arrays in XLS files

__Bug Fix__:
- Support file system sink options in autojob

# 0.3.18
__New feature__:
- Enhance XLS support for escaping char
- Support HTTP Stream Source
- Support XSD Validation
- Transform  jobs now report on the number of affected rows.

__Bug Fix__:
- Regression return value of an autojob

# 0.3.17
__New feature__:
- Support extra dsv options in conf file
- support any option stored in metadata.options as an option for the reader.
- Support VSCode  Development


# 0.3.16
__New feature__:
- Upgrade Kafka libraries
- Simplify removal of comments in autojobs SQL statements.

# 0.3.15

__New feature__:
- deprecate usage of schema, schemaRefs in domains and dataset in autojobs. Prefer the use of table and tableRefs

__Bug Fix__:
- fix regression on Merge mode without Timestamp option

# 0.3.14
__Bug Fix__:
- Xls2Yml - Get a correct sheet name based on the schema name field

# 0.3.13
__New feature__:
- Improve XLS support for long name
- Handle rate limit exceeded by setting COMET_GROUPED_MAX to avoid HTTP 429 on some cloud providers. 

# 0.3.12
__Bug Fix__: reorder transformation on attributes as follows:
- rename columns
  - run script fields
  - apply transformations (privacy: "sql: ...")
  - remove ignore fields
  - remove input filename column

# 0.3.11 
__Bug Fix__:
- Handle field relaxation when in Append Mode and table does not exist.

# 0.3.9 / 0.3.10 / 0.3.11
__Bug Fix__:
- Make fields in rejected table optional

# 0.3.8
__New feature__:
- Rollback on support for kafka.properties files. It is useless since we already have a server-options properties.

# 0.3.7
__New feature__:
- Improve XLS support for metadata

# 0.3.6
__New feature__:
- Autoload kafka.properties file from metadata directory.

# 0.3.5
__New feature__:
- Parallel copy of files when loading and archiving
- Support renaming of domains and schemas in XLS

# 0.3.3 / 0.3.4
- Fixing release process

# 0.3.2
__New feature__:
- import step can be limited to one or more domains

# 0.3.1
__New feature__:
- Update Kafka / BigQuery libraries
- Add new  [preset env vars](https://docs.starlake.ai/configuration/environment#predefined-variables)
- Allow renaming of domains and schemas

# 0.3.0
__New feature__:
- Vars in assertions are now substituted at load time
- Support SQL statement in privacy phase
- Support parameterized semantic types
- Add support for generic sink
- Allow use of custom deserializer on Kafka source

# 0.2.10
__New feature__:
- Drop Java 1.8 prerequisite for compilation  
- Support custom database name for Hive compatible metastore
- Support custom dataset name in BQ

# 0.2.9
__New feature__:
- Drop support for Spark 2.3.X
- Allow table renaming on write
- Any Spark supported input is now allowed
- Env vars in env.yml files

# 0.2.8
__New feature__:
- Generate DDL from YML files with support for BigQuery, Snowflake, Synapse and Postgres #51 / #56
- Improve XLS handling: Add support for presql / postsql, tags, primary and foreign keys #59
- Add optional application of row & column level security
- Databricks Support
- Signification reduction of memory consumption
- Support application.conf file in metadata folder (COMET_METADATA_FS and COMET_ROOT must still be passed as env variables)

__Bug Fix__:
- Include env var and option when running presql in ingestion mode #58

# 0.2.7
__New feature__:
- Support merging dataset with updated schema
- Support publishing to github packages
- Reduce number of dependencies
- Allow Audit sink name configuration from environment variable
- Dropped support for elasticsearch 6

__Bug Fix__:
- Support timestamps as long in XML & JSOn FIles

# 0.2.6
__New feature__:
- Support XML Schema inference
- Support the ability to reject the whole file on error
- Improve error reporting
- Support engine on task SQL (query pushdown to BigQuery)
- Support last(n) partition on merge
- Added new env var to control parititioning COMET_SPARK_SQL_SOURCES_PARTITION_OVERWRITE_MODE
- Added env var to control BigQuery materialization on pushdown queries COMET_SPARK_BIGQUERY_MATERIALIZATION_PROJECT, COMET_SPARK_BIGQUERY_MATERIALIZATION_DATASET (default to materalization)
- Added env var to control BigQuery read data format COMET_SPARK_BIGQUERY_READ_DATA_FORMAT (default to AVRO)
- When COMET_MERGE_OPTIMIZE_PARTITION_WRITE is set and dynamic partition is active, only write partition containing new records or records to be deleted or updated for BQ (handled by Spark by default for FS).
- Add VALIDATE_ON_LOAD (comet-validate-on-load) property to raise an exception if one of the domain/job YML file is invalid. default to false
- Add custom file extensions property in Domain import ```default-file-extensions``` and env var ```COMET_DEFAULT_FILE_EXTENSIONS```
__Bug Fix__:
- Loading empty files when the schema contains script fields
- Applying default value for an attribute when value in the input data is null
- Transformation job with BQ engine fails when no views block is defined
- XLS2YML: remove non-breaking spaces from Excel file cells to avoid parsing errors
- Fix merge using timestamp option
- Json ingestion fails with complex array of objects
- Remove duplicates on incoming when existingDF does not exist or is empty
- Parse Sink options correctly 
- Handle extreme cases where audit lock raise an exception on creation
- Handle files without extension in the landing zone
- Store audit log with batch priority on BigQuery

# 0.2.4 / 0.2.5
__Bug Fix__:
- Handle [Jackson bug](https://www.google.fr/url?sa=t&rct=j&q=&esrc=s&source=web&cd=&ved=2ahUKEwjo9qr3v4PxAhWNohQKHfh1CqoQFjAAegQIAhAD&url=https%3A%2F%2Fgithub.com%2FFasterXML%2Fjackson-module-scala%2Fissues%2F218&usg=AOvVaw02niMBgrqd-BWw7-e1YQfc)

# 0.2.3
__New feature__:
- Add ability to ignore some fields (only top level fields supported)
- **BREAKING CHANGE**: Handle multiple schemas during extraction. Update your `extract` configurations before migrating to this version.
- Improve InferSchemaJob
- Include primary keys & foreign keys in JDBC2Yml

__Bug Fix__:
- Handle rename in JSON / XML files
- Handle timestamp fields in JSON / XML files
- Do not partition rejected files
- Add COMET_CSV_OUTPUT_EXT env var to customize filename extension after ingestion when CSV is active.  

## 0.2.2
__New feature__:
- Use the same variable for Lock timeout
- Improve logging when locking file fails
- File sink while still the default is now controlled by the sink tag in the YAML file. The option sink-to-file is removed and used for testing purpose only.
- Allow custom topic name for comet_offsets
- Add ability to coalesce(int) to kafka offloading feature
- Attributes may now be declared as primary and or foreign keys even though no check is made.  
- Export schema and  relations(PK / FK) as dot (graphviz) files.
- Support saving comet offsets to filesystem instead of kafka using the new setting comet-offsets-mode = "STREAM"

__Bug Fix__:
- Invalid YAML files produce now an error at startup instead of displaying a warning.

## 0.2.1
- Version skipped

## 0.2.0
__New feature__:
- Export all tables in JDBC2Yml generation
- Include table & column names when meeting unknown column type in JDBC source schema
- Better logging on forced conversion in JDBC2Yml
- Compute Hive Statistics on Table & Partitions
- DataGrip support with implementation of substitution for ${} in addition to {{}}
- Improve logging
- Add column type during for database extraction
- The name attribute inside a job file should reflect the filename. This attribute will soon be deprecated
- Allow Templating on jobs. Useful to generate Airflow / Oozie Dags from job.sl.yml/job.sql code
- Switch from readthedocs to docusaurus
- Add local and bigquery samples
- Custom var pattern through sql-pattern-parameter in reference.conf

__Bug Fix__:
- Avoid computing statistics on struct fields
- Make database-extractor optional in application.conf


## 0.1.36
__New feature__:
- Parameterize with Domain & Schema metadata in JDBC2Yml generation 
__Bug Fix__:

## 0.1.35
__New feature__:
- Auto compile with scala 2.11 for Spark 2 and with scala 2.12 for Spark 3. [[457]](https://github.com/ebiznext/comet-data-pipeline/pull/457)
- Performance optimization when using Privacy Rules. [[459]](https://github.com/ebiznext/comet-data-pipeline/pull/459)
- Rejected area and audit logs support can have their own write format (default-rejected-write-format and default-audit-write-format properties)
- Deep JSON & XML files are now validated against the schema
- Privacy is applied on deep JSON & XML inputs [[461]](https://github.com/ebiznext/comet-data-pipeline/pull/461)
- Domains & Jobs may be defined in subdirectories allowing better metatdata files organization [[462]](https://github.com/ebiznext/comet-data-pipeline/pull/462)
- Substitute variables through CLI & env files in views, assertions, presql, main sql and post sql requests [[462]](https://github.com/ebiznext/comet-data-pipeline/pull/462)
- Semantic type Date supports dates with _MMM_ month representation [[463]](https://github.com/ebiznext/comet-data-pipeline/pull/463)
- Split reference.conf into multiple files. [[460]](https://github.com/ebiznext/comet-data-pipeline/pull/460)
- Support kafka Source & Sink through Spark Streaming [[460]](https://github.com/ebiznext/comet-data-pipeline/pull/460)
- Add an alternative way for applying privacy on XML files.[[466]](https://github.com/ebiznext/comet-data-pipeline/pull/466)
- Generate Excel files from YML files
- Generate YML file from Database Schema

__Bug Fix__:
- Make Jackson lib provided. [[457]](https://github.com/ebiznext/comet-data-pipeline/pull/457)
- Support Spark 2.3. by not using Dataframe.isEmpty [[457]](https://github.com/ebiznext/comet-data-pipeline/pull/457)
- _comet_input_file_name_ missing when ingesting Position files [[466]](https://github.com/ebiznext/comet-data-pipeline/pull/466)
- Apply postsql queries on the accepted DataFrame [[466]](https://github.com/ebiznext/comet-data-pipeline/pull/466)
- Check that scripted fields are defined at the end of the schema in the YML file [#384]

## 0.1.34
__New feature__:
- Allow sink options to be defined in YML instead of Spark Submit. [#450] [#454]

__Bug Fix__:
- Parse dates with yyyyMM format correctly [#451]
- Fix error when saving a csv with an empty DataFrame [#451]
- Keep column description in BQ tables when using Overwrite mode [#453]

## 0.1.29
__Bug Fix__:
- Support correctly merge mode in BQ [#449]
- Fix for sinking XML to BQ [#448]

## 0.1.27
__New feature__:
- Kafka Support improved

## 0.1.26
__New feature__:
- Optionally sink to file using property sink-to-file = ${?COMET_SINK_TO_FILE}

__Bug Fix__:
- Sink name was ignored and always considered as None

## 0.1.23
__New feature__:
- YML files are now renamed with the suffix .sl.yml
- Comet Schema is now published on SchemaStore. This allows Intellisense in VSCode & Intellij
- Assertions may now be executed as part of the Load and transform processes
- Shared Assertions UDF may be defined and stored in COMET_ROOT/metadata/assertions
- Views mays also be defined and shared in COMET_ROOT/metadata/views.
- Views are accessible in the load and transform processes.
- Domain may be now prefixed by the "load" tag. Defining a domain without the "load" tag is now deprecated
- AutoJob may be now prefixed by the "transform" tag. Defining a autojob without the "transform" tag is now deprecated

__Breaking Changes__:
- N.A.

__Bug Fix__:
- Use Spark Application Id for JobID information to make auditing easier

## 0.1.22
__New feature__:
- Expose a REST API to generate a Yaml Schema from an Excel file. [#387]
- Support ingesting multiline complex JSON. [#391]
- Support nested fields when generating schema for BigQuery tables. [#391]
- Enhancements on Spark to BigQuery schema. [#395]
- Support merging a part of a BigQuery Table, rather than all the Table. [#397]
- Enable setting BigQuery intermediate format when sinking using ${?COMET_INTERMEDIATE_BQ_FORMAT}. [#398] [#400]
- Enhancement on Merging mode: do not depend on parquet files when using BigQuery tables.

__Dependencies__:
- Update sbt to 1.4.4 [#385]
- Update scopt to 4.0.0 [#390]
