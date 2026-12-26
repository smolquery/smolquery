# HTTP API v1

`SmolqueryApi` is the entry point for the application programming interface (API). It is a Phoenix endpoint served by Bandit. The web user interface's `SmolqueryWeb` runs on the same stack. The `:api` role starts the endpoint.

The endpoint routes only to service client modules and the catalog. The services hold each other to the same boundary rule.

Every `/v1` route requires the static **Bearer key** (`SMOLQUERY_API_KEY`). A node with the `:api` role and no configured key fails the boot. It does not serve an open API. `/healthz` and `/v1/docs.json` are the unauthenticated routes.

```sh
curl http://127.0.0.1:4000/healthz

auth='authorization: Bearer '$SMOLQUERY_API_KEY
json='content-type: application/json'
curl -H "$auth" -H "$json" -d '{"id": "analytics"}' http://127.0.0.1:4000/v1/datasets
curl -H "$auth" -H "$json" -d '{"id": "events", "schema": [
      {"name": "id", "type": "INT64", "nullable": false},
      {"name": "ts", "type": "TIMESTAMP"},
      {"name": "amount", "type": "NUMERIC(38,2)"}
    ]}' http://127.0.0.1:4000/v1/datasets/analytics/tables
curl -H "$auth" http://127.0.0.1:4000/v1/datasets/analytics/tables/events
printf '%s\n' '{"id": 1, "ts": "2026-08-01T10:00:00Z", "amount": "12.50"}' '{"id": 2}' \
  | curl -H "$auth" -H 'content-type: application/x-ndjson' --data-binary @- \
    http://127.0.0.1:4000/v1/datasets/analytics/tables/events/insert
curl -H "$auth" -H "$json" -d '{"query": "SELECT count(*) AS n FROM analytics.events"}' \
     http://127.0.0.1:4000/v1/queries
```

## Routes

| route | |
|---|---|
| `GET /healthz` | Liveness check. Unauthenticated. |
| `GET /v1/docs.json` | This API described as JSON, for agents (`SmolqueryApi.Docs`). Unauthenticated. The web UI serves the same document on its own host, behind its basic auth. |
| `GET /metrics` | Prometheus text. The *internal* secret (`x-smolquery-internal`) gates this route, not the API key. Metrics are for operators, not for tenants. Every node also serves this route on its own metrics listener (`SMOLQUERY_METRICS_PORT`, default 4003). Thus a node without the `:api` role is also scrapable. |
| `GET /v1/datasets` | List the datasets. |
| `POST /v1/datasets` | Create a dataset. The route is idempotent. |
| `GET /v1/datasets/:ds/tables` | List a dataset's tables. |
| `POST /v1/datasets/:ds/tables` | Create a table. A re-create with the same schema answers 200. A re-create with a different schema answers 409. The route is never a silent no-op. |
| `GET /v1/datasets/:ds/tables/:t` | Answer a table's schema, retention policy, clustering key, and partition count. A `null` partition count means the deployment default. |
| `PATCH /v1/datasets/:ds/tables/:t` | Set or clear retention, clustering, or partitions. Retention: `{"retention": {"column": "ts", "ttlMs": 2592000000}}` ages rows out of `ts` after 30 days. Retention is segment-grained and conservative: the system drops a segment only after *every* row in it has aged out. `{"retention": null}` keeps rows forever again. Clustering: `{"clustering": ["project_id", "ts"]}` sorts future writes by those columns (the ClickHouse `ORDER BY` analog). `{"clustering": []}` clears it. The columns must exist on the schema; an unknown name is a 422. A clustering change does not rewrite existing segments. Partitions: `{"partitions": 3}` sets the table's own write-partition count (T-304), at most 64. The effective count is never below the deployment's `SMOLQUERY_WRITE_PARTITIONS`. The count is raise-only: a lower value is a 422. The catalog write itself is monotonic, so concurrent raises converge on the maximum. Two caveats: (1) an `insertId` retry that straddles the raise is at-least-once while the writers' schema caches converge (up to one `schema_cache_ttl_ms`); (2) during a rolling deploy, a query node on a pre-T-304 release ignores catalog counts — raise a count only after the full fleet runs this release. A body with several fields applies them atomically. An error response means none changed. |
| `POST /v1/datasets/:ds/tables/:t/columns` | Add a column: `{"name": "country", "type": "STRING"}`. With `"materialized": "epoch_ms(ts_int)"` the column is computed from the row rather than supplied — see [materialized columns](#materialized-columns). It is appended last and is always nullable — DuckLake cannot add a constrained column, and nullable is the only claim that is true of the rows that already exist; `"nullable": false` is a 422. Nothing is rewritten: a segment written before the add reads the column as `NULL`, in both tiers. A name the table has is a 409. A name it *once* had is fine: the column that takes it is a new column, and every file is read by column id, so a segment still carrying the old column reads `NULL` in the new one — even one of a different type. The one caveat is an upgrade: a segment written before column ids existed is read by name, so after deploying, wait one seal cycle before re-adding a name dropped earlier. Answers the table body, as `PATCH` does. |
| `DELETE /v1/datasets/:ds/tables/:t/columns/:name` | Drop a column. Refused (422) for the last column, for a clustering column, and for the retention column — clear the key or the policy with `PATCH` first. A partition ref (`events__p1`) is a 422 too: columns belong to the table. Also refused (422) for a column another column is materialized from — drop that one first. Files are not rewritten: the column stays visible to a read pinned at an earlier snapshot, and its name is free to use again (above). An unknown column is a 404. Answers the table body. |
| `DELETE /v1/datasets/:ds/tables/:t/segments` | Drops sealed segments from a table's current snapshot by path: `{"paths": ["analytics/events/01ABC....parquet"]}`. This is the operator route for a segment `Smolquery.StorageService.Scheduler` quarantined as permanently corrupt (T-310) — the segment stays registered and keeps breaking every reader until an operator drops it. The route is idempotent: a path the table does not currently hold is not an error. The response separates `dropped` (paths the snapshot held) from `notFound` (paths it did not), so a typo'd path is visible instead of echoed as dropped. A catalog commit race answers 409; retry the request. Dropping does not delete the file; GC reclaims it once no snapshot references it. |
| `POST /v1/datasets/:ds/tables/:t/flush` | Seal what the buffer holds for the table now, past the seal size and age thresholds. The answer comes when those rows are in sealed segments in the catalog. An acked row is already durable and readable, so this is for an operator or a test that wants sealed files now: before a backup, a measurement, or a schema change. The call waits for the rows the buffer held when it began, not for later writes, so it ends under live traffic too. It runs on the buffer owner of each of the table's write partitions, all at once. The answer gives `unsealedBefore` and `unsealedAfter` (`entries`, `bytes`) summed over the partitions, `elapsedMs`, and `partitions`, one entry per partition with its `node`. `{"timeoutMs": 60000}` in an optional body bounds the wait (at most 900000). At the timeout the answer is 504 with the depth left in `flush`; the seals go on, and a second call waits on the same claims. 503 means the owner changed or is down: retry. A force lifts no limit: the seals still queue behind the sealer's concurrency bound and its backoff, and no more than `max_live_claims` claims are outstanding per partition. Rows written during the call stay in group commit; the call does not claim them. A tail that a former owner kept after a ring change seals by its own seal check, not by this call. |
| `POST /v1/datasets/:ds/tables/:t/compact` | Run one compaction pass of the table now, on every storage node, instead of after `SMOLQUERY_COMPACT_INTERVAL_MS`. Each node owns part of a table's time buckets, so each runs its part. The pass is the sweep's pass, hour level then span level, and keeps every limit of a sweep: the size and row caps, the spill gate, the cooldown after a failure, and the quarantine. A force cannot run a merge the sweep would not. The answer lists each node: `compacted` (each swap's `key`, `replaced`, `rows`, `snapshot`, `level`), `failed`, `quarantinedGroups`, `cooling`, `deferred`, and `more`, true when the pass left work. The top-level `more` is true when any node says so: to compact the table fully, call again until it is false. `{"timeoutMs": 300000}` in an optional body bounds each node's pass (at most 900000). A merge cannot be cancelled, so at the timeout the pass goes on; the answer is 504, and a call while it runs answers that node `busy` with 409. 503 means a node did not answer, or its pass could not run: that node says `"status": "error"` with a `reason`. |
| `GET /v1/datasets/:ds/tables/:t/background` | Whether background work is left for the table, without reading its data: poll it instead of a `count(*)` to know a load has settled. `buffer` is the unsealed depth of every write partition of the table, read on every buffer node, one counter read per partition. `unsealedEntries` and `unsealedBytes` are what the partitions' owners hold. `heldEntries` and `heldBytes` are what other nodes hold for them: a follower's copies, or a tail a former owner adopted after a ring change. `buffer.nodes` gives each node's part. `compaction.nodes` lists each storage node's last compaction pass over the table: `lastPassAt` (when it began), `workLeft` (it compacted something, which may leave more, or it left the table deferred, waiting, or cooling after a failure) and `lastChangeAt`, its last seal or compaction commit of the table. A node that has not passed over the table since it started says `unknown`. `compaction.lastChangeAt` is the newest change on any node. All times are epoch milliseconds. A storage node whose read failed says `error`, with a `reason`. `settled` is true when every buffer node answered and holds nothing unsealed, owned or held, every storage node answered, no node has work left, and every node's last pass began after `lastChangeAt`. It turns true up to one `SMOLQUERY_COMPACT_INTERVAL_MS` after the last change, because it waits for a real pass; `POST .../compact` makes that sooner. The reads are ETS lookups on each node, never a call to a scheduler, so a long merge does not hold the answer. Retention and GC are not counted. Node clocks are compared, so they must agree to well within a sweep interval. |
| `POST /v1/flush` | The table flush for every table, on every buffer node at once. The answer lists each node with its tables `sealed` and `timedOut`. 200 when every table is sealed, 504 when a table timed out, 503 when a node did not answer; the other nodes still finish. |
| `POST /v1/datasets/:ds/tables/:t/insert` | Streaming insert. The body is **`application/x-ndjson` only**: one JavaScript Object Notation (JSON) object per line, the same bytes ClickHouse takes as `JSONEachRow`. `insertId` is a query parameter. A JSON-array body is a 415. Two content types were two ingest paths. The array path measured 3-4x slower, with nothing to announce which path you got. A 200 means the buffer service has every accepted row durable and queryable. Rejected rows come back per-index in `insertErrors`; a partial failure is a 200, BigQuery-style. A row without a value for a `"nullable": false` column, its key missing or `null`, is rejected like a row with a value of the wrong type: `column id must not be null`. A full or overloaded buffer answers 429. A batch whose column ids the catalog has moved since this node cached the schema — a name dropped and added again — is refused by the buffer and retried once with the fresh schema; a second refusal is a 409 `ABORTED`, and a buffer that cannot reach the catalog to check is a 503 with `retry-after` (T-439). Its `retry-after` header says how far behind the write path is. A node with too many ingest-body bytes already in flight also answers 429, with `retry-after: 1`, before it reads the body (`SMOLQUERY_INSERT_MAX_IN_FLIGHT_BYTES`, T-245). A buffer node whose unsealed hot tier is at its ceiling answers 429 with `retry-after: 5`, naming the table and the depth (`SMOLQUERY_BACKLOG_MAX_ENTRIES`, T-457); it drains at the seal's pace, so back off rather than hammer. A body over `SMOLQUERY_INSERT_MAX_NDJSON_BYTES` (`8000000`) is a 413. Split a file into smaller bodies. Fan them out over concurrent inserts: that is the measured fast path ([benchmarks](benchmarks.md)). An optional `insertId` makes the request idempotent: a retry after a timeout or a dropped response, with the same id and the same rows, cannot double-count. Without an `insertId`, retries are at-least-once. `skipInvalidRows=false` makes a request all or nothing: when any row is refused, by the schema or by the flush, no row is written, the answer is a 200 with `insertedRows` 0 and the refused rows in `insertErrors`, and an `insertId` sent with it is not spent. During a rolling deploy, a buffer node on an older release answers that request 503 with `retry-after` rather than writing part of it (T-474). One exception: a retry that straddles a partition-count raise (`PATCH {"partitions": N}`) can hash to a different partition than the original while the writers' schema caches converge. That retry is at-least-once for the window. |
| `GET /v1/connections` | List the registered federated connections, Postgres databases and DuckLakes. No route ever returns a password or an S3 secret. |
| `POST /v1/connections` | Register a connection: `{"name": "warehouse", "host": "db.internal", "database": "app", "username": "reader", "password": "...", "port": 5432, "sslmode": "require"}`. `name` becomes the catalog a federated query qualifies with (`warehouse.public.users`), so it must be an identifier. `port` defaults to 5432 and `sslmode` to `require` — libpq's own default, `prefer`, silently accepts plaintext when the server declines TLS, so it is not the default here. A name that already exists is replaced, and the status says which happened: 201 for a new connection, 200 for a replacement. The password is sealed with `SMOLQUERY_CREDENTIAL_KEY` before it reaches the catalog; a node without that key answers 503. **Another DuckLake** (T-610): `"kind": "ducklake"` with the same fields naming the lake's Postgres metadata database, plus `"data_path"` (required: an `s3://` URL, or a local path under a root named by `SMOLQUERY_FEDERATION_LOCAL_ROOTS`) and optionally `"s3_key_id"` with `"s3_secret"` (both or neither), `"s3_region"`, `"s3_endpoint"` (`https://host:port`, or `http://` for plaintext) and `"s3_url_style"` (`path` or `vhost`). The lake attaches read-only at its data path; a query reads it as `name.schema.table`. The S3 secret is sealed like the password and never returned; the body answers `"s3": {"keyId", "region", "endpoint", "urlStyle", "hasSecret"}`. Register only a lake whose catalog you trust: its files are read wherever its catalog says they are. |
| `GET /v1/connections/:name` | One connection, without its password. |
| `PATCH /v1/connections/:name` | Change the fields the body names. An **absent** `password` leaves the stored one untouched, which is what lets you correct a host or a port without re-entering a credential you cannot read back. An empty-string password is a 400, not a clear: a connection with no password cannot open. `kind` cannot change. For a DuckLake connection, an absent `s3_secret` keeps the stored one, and an empty `s3_key_id` with an empty `s3_secret` removes the credentials. |
| `DELETE /v1/connections/:name` | Remove a connection. Removing one that is already absent is a 200. |
| `POST /v1/connections/:name/test` | Attach the connection in a throwaway engine and read one row through it — for a DuckLake, one row of its first table, which checks its storage as well as its catalog. A DuckLake is read with the node's own `SMOLQUERY_S3_*` credential first, as a query job reads it, so a lake whose files live in the bucket that credential covers probes without S3 fields of its own (T-659). 422 when the remote database does not answer. The reason names the connection and never quotes its connection string — a failed `ATTACH` otherwise echoes the password back. |
| `POST /v1/queries` | Sync query. The response is the finished job plus its first page of rows (`maxResults`, default 1000). The server cancels a query that outlives `timeoutMs`. It answers that query with a 504. `"explain": "plan"` answers the engine's query plan instead of rows. `"explain": "analyze"` executes the query, then answers the profiled plan. In both cases the text arrives as `explain` on the job. The response carries no rows. `"trace": true` returns the query's phase spans on the job, for a waterfall view. The query may also be one `ALTER TABLE` statement — see [DDL](#ddl). |
| `POST /v1/jobs` | The same query as an async job — an `ALTER TABLE` too ([DDL](#ddl)). The response returns the job pending. The route takes the same `explain` and `trace` options. Their output lands on `GET /v1/jobs/:id`. |
| `GET /v1/jobs/:id` | Status and stats, with `statementType` (`SELECT` or `ALTER_TABLE`) and, for DDL, the `ddl` outcome. Once the result time to live (TTL) expires, the answer comes from durable job history. |
| `GET /v1/jobs/:id/results` | Page a finished job's rows with `max_results` + `page_token`. Expired results are a 410. Unknown jobs are a 404. An explain or DDL job has no rows: 409. |
| `DELETE /v1/jobs/:id` | Cancel the job. A cancel of a finished job is still a 200. |

## Schema types

`INT64`, `FLOAT64`, `STRING`, `BOOL`, `TIMESTAMP`, `TIMESTAMP_NS`, `DATE`, `NUMERIC(p,s)`, `MAP(STRING, STRING)`, `ARRAY<T>`, and `VARIANT`.

The last three are compound, and each has limits a caller must know. The limits are listed here, once. The sections on values and results below refer back here. There is no `JSON` type: `VARIANT` covers it, and `attrs::JSON` gives the text.

### `MAP(STRING, STRING)`

ClickHouse's `Map(String, String)`: an open set of string keys with string values, the shape OpenTelemetry attribute bags arrive in. Query it with DuckDB's map functions: `attrs['host']` (a string, or NULL for a missing key), `map_contains(attrs, 'host')`, `map_keys(attrs)`, `cardinality(attrs)`, and `to_json(attrs)`.

Limitations:

- **Values are strings.** A value that is not a string is stored as its JSON text: `1` becomes `"1"`, `true` becomes `"true"`, `["a","b"]` becomes `"[\"a\",\"b\"]"`.
- A value that is not a JSON object is rejected.
- A `NULL` map reads back as `{}`. The result frame cannot tell the two apart.
- No stats pruning. A filter on a key reads every row of the table.
- Only an NDJSON load can carry a map. A Parquet load into a table with a map column answers `400`. A CSV load works when the CSV has no map column.
- A map cannot be a clustering column: nothing prunes on it.
- In a result, a computed `LIST(STRUCT(key, value))` of strings arrives folded as an object, and a computed map with values that are not strings arrives as its entries. A stored map always arrives as an object.
- A value that is not a string is stored as its JSON text as this node encodes it. The passthrough path keeps the client's bytes. The two can differ on a float's exponent form and on the key order of a nested object.

### `ARRAY<T>`

A list of one scalar type: `ARRAY<INT64>`, `ARRAY<FLOAT64>`, `ARRAY<STRING>`, `ARRAY<BOOL>`, `ARRAY<TIMESTAMP>`, `ARRAY<TIMESTAMP_NS>` or `ARRAY<DATE>`. It is ClickHouse's `Array(T)` and DuckDB's `T[]`, the shape an OpenTelemetry histogram's `BucketCounts` and `ExplicitBounds` arrive in. Query it with DuckDB's list functions: `counts[1]` (one-based; past the end is `NULL`), `len(counts)`, `list_contains(counts, 3)`, `list_sum(counts)`, `unnest(counts)`, and lambdas such as `list_transform(counts, lambda x: x * 2)`.

Limitations:

- **One element type, and a scalar.** `ARRAY<NUMERIC(p,s)>`, `ARRAY<MAP(...)>`, `ARRAY<VARIANT>` and an array of arrays are refused. An element may be `null`.
- A value that is not a JSON array of the element type is rejected: `[1, "x"]` fails an `ARRAY<INT64>` column, as does `"1,2,3"`.
- No stats pruning. A filter on an element reads every row of the table.
- An array arrives through the NDJSON insert only; Explorer's fixture writer refuses a schema that has one, as it does a map.
- An array cannot be a clustering column: nothing prunes on it.
- A `NULL` array reads back as `null`; an empty one as `[]`. The two are kept apart.

### `VARIANT`

DuckDB's semi-structured type: any JSON value, with each value's own type kept. An integer stays an integer, an array stays an array, an object nests. Query it with DuckDB's variant functions:

- `attrs['host']::VARCHAR` — a key, cast to a scalar.
- `attrs['a']['b'][1]` — nested access. Array indexes start at 1.
- `variant_typeof(attrs)` — `OBJECT(host, n)`, `ARRAY(2)`, `VARCHAR`, `INT64`, `VARIANT_NULL`, and so on.
- `attrs::JSON` — the document as JSON text.

Limitations:

- **Stored as JSON text**, in both tiers. DuckLake cannot yet register a Parquet file with DuckDB's variant encoding, so each query parses the JSON of every row it scans. A key is not a column on disk.
- No stats pruning. A filter on a key reads every row of the table.
- **Casts are strict.** `attrs['n']::BIGINT` errors if any scanned row holds a string in `n`. Use `TRY_CAST(attrs['n'] AS BIGINT)` for a key with mixed types.
- A `VARIANT` result column crosses the engine boundary as JSON text and arrives decoded: an object, an array, or a scalar. A `NULL` arrives as `null`.
- The runner refuses a `VARIANT` nested in a struct or list in a result (`SELECT {'v': attrs}`) with a `400`, before the query runs. Select the variant on its own, or cast it with `::JSON`. An `EXPLAIN` of the same query still answers.
- A query that returns a `VARIANT` column does not use the distributed (scatter) path. The runner answers it from one engine.
- A `VARIANT` made without a table (`SELECT '1'::VARIANT`) is not cast at the boundary, and the query fails.
- Only an NDJSON load can carry a variant; a Parquet load answers `400`; a CSV load works when the CSV has no variant column.
- A variant cannot be a clustering column.

Choose `MAP(STRING, STRING)` for ClickHouse parity and string-only attributes. Choose `ARRAY<T>` for a list of one scalar type. Choose `VARIANT` when values must keep their types or nest.

### Materialized columns

A column can be computed from the row instead of supplied — ClickHouse's `MATERIALIZED` (PL-61 L4). The case it exists for is a timestamp from an integer:

```json
{"name": "ts", "type": "TIMESTAMP", "materialized": "epoch_ms(ts_int)"}
```

on a field in `POST /v1/datasets/:ds/tables`' schema, on the body of `POST .../columns`, or as `ADD COLUMN ts TIMESTAMP MATERIALIZED epoch_ms(ts_int)` in [DDL](#ddl). `GET` echoes the expression as written. The web UI's table page marks the column and shows the expression beside it. In `SELECT *`, in a `WHERE`, in a clustering key, it is a column like any other: the buffer computes the value as each batch is written, the file carries it, and the planner reads and prunes on it like the rest. The one client-visible difference is on insert: the column takes no value. The HTTP insert is NDJSON and parses nothing per row, so a key naming the column is ignored at the write; the row-validating path (`Smolquery.IngestService.Client.insert/4`) rejects such a row at its index in `insertErrors`. A row whose values the expression cannot take — `epoch_ms` of an integer past the timestamp range, say — stores `NULL` for it rather than failing the batch.

The expression is user SQL that the buffer's write engine evaluates, so it is checked once, when the column is defined, and immutable after. Three gates: (1) DuckDB parses it as one bare expression — no `FROM`, `WHERE`, alias or modifier — and every node is on an allowlist: functions, operators, casts, `CASE`, `BETWEEN`, constants, and references to this table's regular columns; a subquery, a window, a `*`, a parameter, a lambda, a reference to another materialized column, a cast to a time-zoned type are 400s; (2) every function is a *scalar* function and `CONSISTENT` in `duckdb_functions()` — an aggregate, `now()`, `random()`, `gen_random_uuid()` are 400s, because the value is recomputed at every rewrite (PL-61 L5) and must come out the same, and the wall-clock and environment readers DuckDB calls consistent (`current_localtimestamp()`, `version()`, `to_timestamp()` and the time-zone functions) are refused by name; (3) the expression binds, casts to the column's type, and yields no time-zoned value on a locked-down engine — an unknown function, or one that needs the file system, is a 400. What the write path evaluates is DuckDB's canonical rendering of the parsed expression, never the raw text.

The expression reads each column as a query does, in every place it is evaluated: the buffer's write, a seal, a compaction, and the read that fills a row written before the column. So a `VARIANT` is a `VARIANT` there, and `host STRING MATERIALIZED attrs['host']::VARCHAR` stores `web-1` — the scalar the same expression answers in a query, so `host = attrs['host']::VARCHAR` holds — and `NULL` for a JSON `null` or a missing key (T-508). A JSON function straight over a variant (`attrs->>'host'`, `json_extract_string(attrs, '$.host')`) is a 400 at definition: it fails in a query too, and under the writer's `TRY` it would store `NULL` for every row. Cast first if you want one: `attrs::JSON->>'host'`. **A column defined over a variant before T-508 changes meaning on upgrade, and nothing converts it for you.** One over a key (`attrs['host']::VARCHAR`) stored the JSON text of the value, quotes included (`"web-1"`); files written then still carry it, since a stored value is read as stored, while every new write and every rewrite stores `web-1` — so until each file has been rewritten the column holds both, `WHERE host = 'web-1'` finds only the newer rows, and a `GROUP BY host` splits one host in two. One that passed the variant to a JSON function (`attrs->>'host'`), which the gates then accepted, now stores `NULL` for every new row, and a compaction rewrites its older values to `NULL`. In both cases drop the column and add it again — the same expression for a key cast, `attrs::JSON->>'host'` for a JSON function. The new column has a new id, so every existing file reads as the expression at once, and each rewrite then stores it. Do it after every node runs the new version: a buffer still on the old one keeps writing the old form.

A materialized column is nullable unless it is declared otherwise, and rewrites nothing when added. Declare it with `"nullable": false` beside `"materialized"`, or `ADD COLUMN ts TIMESTAMP NOT NULL MATERIALIZED epoch_ms(ts_int)` in DDL, and it never holds `NULL` (T-515). Where the expression gives nothing — a `NULL` input, a value it cannot take — depends on when the row was written (T-516). **A row inserted after the column exists is refused**, as a row with no value for a regular `nullable: false` column is: it comes back in `insertErrors` at its index, with `column ts is NOT NULL and its expression gave no value for the row`, and the other rows of the request land. **A row that was already in the table when the column was added takes its type's default**, as ClickHouse gives a column that is not `Nullable`: `0`, `''`, `false`, `1970-01-01 00:00:00`, `1970-01-01`. There is no insert to refuse for such a row, and the seal or compaction that rewrites it must not fail. So check what the expression gives for the rows you have before adding one: `SELECT count(*) FROM t WHERE <expr> IS NULL`. `GET`, `DESCRIBE` and `system.columns` then answer the plain type (`DateTime64(6)`, not `Nullable(DateTime64(6))`), which is what HyperDX needs of a timestamp column. It is part of the definition, so immutable like the expression: drop and re-add to change it. A `MAP` or a `VARIANT` has no default and stays nullable (422). A plain added column must still be nullable. **Define one only after every node runs a version that knows the declaration.** It lives in a side table an older build does not read: an older buffer or merge node sees the column as nullable and stores a real `NULL` where the expression gives nothing, in a file that carries the column, so nothing refills it until a compaction on a new node rewrites it, while `GET` and `system.columns` say the column is never `NULL`. A row that predates it reads as the expression at once: a read renders the column as `coalesce(stored, expression)` wherever a file in the read may lack it, so a query is exact the moment the column exists. Every rewrite — the seal of a micro-segment, a compaction of sealed ones — then stores the value (PL-61 L5), and once no file in a read predates the column the stored column is read plainly, which is what lets the sealed tier prune on its row-group stats again; the two never disagree, and there is no `MATERIALIZE COLUMN` to remember to run. That is why the expression must be deterministic (gate 2). A column it reads cannot be dropped while it exists (422). It is tracked by column id, so dropping it and re-using its name for a plain column leaves nothing behind.

## Values

Insert rows are JSON objects keyed by column name. Values coerce by the table's schema:

- `INT64` accepts integers or digit strings. JavaScript clients lose precision past 2^53.
- `TIMESTAMP` and `DATE` take ISO 8601 strings. Offsets convert to Coordinated Universal Time (UTC).
- `TIMESTAMP_NS` takes the same strings with up to nine fractional digits and stores every one, from 1677-09-22 to 2262-04-11 23:47:16.854775806. Query results over HTTP and the Postgres wire carry microseconds; `CAST(ts AS VARCHAR)` shows all nine digits (T-475).
- `NUMERIC` prefers strings; floats round.
- `MAP(STRING, STRING)` takes a JSON object. Every value is stored as a string — see its limits under [Schema types](#schema-types).
- `ARRAY<T>` takes a JSON array whose elements are what `T` takes, or `null`.
- `VARIANT` takes any JSON value, unchanged.

The ingest edge validates each row against a **cached schema** (`schema_cache_ttl_ms`). Create, read, update, and delete (CRUD) operations on the same node invalidate the cache. A column added or dropped — through the column routes or an `ALTER TABLE` — is broadcast cluster-wide (`Smolquery.Lifecycle`), and every node's cache drops the table as the broadcast lands, so the new schema is insertable everywhere within a message hop. The TTL is the backstop for a node the broadcast does not reach: until it expires there, an insert that carries a just-added column is rejected per row as an unknown column (in `insertErrors`, not silently), and one that carries a just-dropped column is accepted and the value discarded at the write. One case is exact rather than eventual: a name dropped and added again. The buffer that owns the table confirms every batch's column ids against the catalog before it writes them (one `schema_version` read per micro-segment — a number that moves only when a table's columns change — and the schema again only when it moved), so a stale cache cannot store a row under the old column; the ingest edge drops its cache and retries once, and if the columns are still moving the insert is a 409 `ABORTED` to retry — never a 200 for a row the new column will read as `NULL` (T-439). The edge forwards one request as one forward-batch. It never acknowledges from memory: the response returns when the rows are on the buffer node's disk and in its hot manifest.

Query results page from the frame the runner holds until `result_ttl_ms`. Temporal values arrive as ISO 8601 strings; decimal values arrive as decimal strings; a map arrives as a JSON object; an array as a JSON array; a variant arrives as the JSON value it holds. This mirrors what inserts accept. The limits of a map, an array or a variant in a result are under [Schema types](#schema-types). A result larger than `result_max_rows` (default 10,000, the same as the `maxResults` ceiling — see [configuration](configuration.md)) fails the query with `400 RESULT_TOO_LARGE` instead of materializing: add a `LIMIT` or aggregate.

## DDL

The query routes take one `ALTER TABLE` statement as well as one `SELECT` (PL-61 L3):

```sql
ALTER TABLE analytics.events ADD [COLUMN] [IF NOT EXISTS] country STRING [[NOT NULL] MATERIALIZED expr]
ALTER TABLE analytics.events DROP [COLUMN] [IF EXISTS] country
```

It is the column routes' change with the same rules — appended last, always nullable, nothing rewritten, a dropped name free to use again — as a query job: same submit, same `GET /v1/jobs/:id`, same history row. Types take the API's spelling (`INT64`, `STRING`, `NUMERIC(38,2)`) or DuckDB's (`BIGINT`, `VARCHAR`, `DECIMAL(38,2)`); `NOT NULL` and `DEFAULT` are refused with the clause named, not ignored. The finished job carries `statementType: "ALTER_TABLE"` and its outcome on **`ddl`**: `{"operation": "ADD_COLUMN", "targetTable": "analytics.events", "column": "country", "performed": true}`. `performed` is `false` only under `IF [NOT] EXISTS`, when the column already was, or already was not, there. `rowCount` and `snapshot` are null; there is nothing to page, and `GET /v1/jobs/:id/results` answers 409. `explain`, and bind parameters over the Postgres wire, are refused: the statement has nothing to plan.

The refusals are the column routes': 404 for a table or column that does not exist, 409 for a name the table has, 422 for the last column, a clustering column, the retention column, a column another is materialized from, or a partition; 400 for a statement the parser does not accept, or a `MATERIALIZED` expression the gates refuse ([materialized columns](#materialized-columns)); and 503 when the throwaway engine the gates run on could not start. `explain`, and bind parameters over the wire, are refused for DDL (400 / `0A000`).

Each statement is one catalog commit — two for a `MATERIALIZED` column, whose expression is recorded beside the column in the metadata database's own commit, with a compensating drop if that fails. There is no transaction around several, and a `BEGIN` block over the Postgres wire refuses it (`25001`). Dropping a table is not supported. A DDL job is not interrupted: the commit runs in the catalog's own process, so a cancel could only lose the answer, and the job settles when the catalog answers, which a commit retry bounds. A sync request whose `timeoutMs` expires first is still answered 504 (the wire, `57014`) while the `ALTER` lands anyway — re-read the table before retrying. There is no separate privilege for it: the API key that can query can change a table's columns.

## Explain

`"explain": "plan"` plans the query for real: the same views, the same snapshot pin, the same lockdown. It then asks DuckDB for the plan instead of executing the query. `"explain": "analyze"` executes the query under the profiler. It reports per-operator rows and timings.

An explain job finishes `done`. The text is on the job's **`explain`** field. `rowCount` is null. There is nothing to page: `GET /v1/jobs/:id/results` answers 409.

Any other `explain` value is a 400. To run a query silently, when the caller asked to explain it, would be the worst result of a typo.

History does not persist `explain`, the same as `statistics`. The text is gone once the result TTL expires. After that, `GET /v1/jobs/:id` answers the job with `explain` null. The results route then answers the generic 410, not the explain 409: history cannot tell an explain job from a job whose rows expired.

## Tracing

`"trace": true` (default false) collects the query's **phase spans**. The job returns them as a waterfall-ready list. Offsets and durations are in microseconds, rebased to the earliest span:

```json
{"trace": {"spans": [
  {"name": "engine_start",   "startUs": 0,     "durationUs": 41210, "meta": {"source": "warm"}},
  {"name": "serialize",      "startUs": 41400, "durationUs": 803,   "meta": {}},
  {"name": "snapshot",       "startUs": 42250, "durationUs": 1100,  "meta": {}},
  {"name": "resolve",        "startUs": 43380, "durationUs": 2900,  "meta": {}},
  {"name": "manifests",      "startUs": 46300, "durationUs": 8100,  "meta": {}},
  {"name": "members",        "startUs": 54400, "durationUs": 20,    "meta": {}},
  {"name": "manifest_fetch", "startUs": 46310, "durationUs": 7900,  "meta": {"url": "http://buffer-0:4321"}},
  {"name": "prune",          "startUs": 54420, "durationUs": 60,    "meta": {}},
  {"name": "build",          "startUs": 54500, "durationUs": 350,   "meta": {}},
  {"name": "statements",     "startUs": 54900, "durationUs": 4200,  "meta": {}},
  {"name": "execute",        "startUs": 59200, "durationUs": 812000,"meta": {}}
]}}
```

A query the Top-N bound applies to (T-400) — one SELECT over one table with `ORDER BY col LIMIT n` — also emits a `top_n` span between `prune` and `build`. Its meta says what the probe found: `{"bounded": true, "rounds": 1, "candidates": 2}` — whether a bound was applied, how many probe rounds ran, and how many hot entries the last round read. A probe that was skipped or raised reports the same three keys with `bounded` false. `engine_start`'s meta says where the job's engine came from — `{"source": "warm"}` from the pool, `"cold"` when it was started on the request path, `"failed"` when neither worked (T-548). `members` is the membership rule — which micro-segments the snapshot has not sealed yet, or exactly the ids a pinned caller named — and `prune` is the WHERE pruner, on every query.

A query over a table with a `VARIANT` column also emits a `variants` span inside `execute`: the `DESCRIBE` that finds which result columns need the cast to JSON. It appears only then.

A query that scattered (see Distributed execution) emits three more inside `execute` (T-691). `gather` is the wait for every shard, with `{"shards": 3, "outcome": "ok"}`. `merge` is the final query over the partials, with its `outcome`. When spilled partials merged on runners first (T-685), a `tree_merge` span between them says how many `levels` ran, how many merge `shards` and how many of them were `peer_shards`, and the `spilled_bytes` it started from against the `left_bytes` the final still read from the store, and each merge shard is a `shard` span with `merge_level` and `inputs`, the partial files it took, and `partitions` when it took whole hash buckets instead of whole partials. A merge shard that failed is retried once on a peer, a second `shard` span with `retry` (T-703); one that failed twice leaves its inputs to the final, the `tree_merge` outcome is `partial` and `failed_shards` counts them. Either phase that failed, which is what sends the query down the single-engine fallback, says `"outcome": "error"` and carries `error`, so the trace explains why the local execution that follows it is there. And each shard is one `shard` span, timed on the coordinator from dispatch to reply, whose meta says where it ran and what the worker measured there:

```json
{"shard": 0, "target": "smolquery@query-1", "node": "smolquery@query-1", "kind": "peer",
 "files": 41, "hot_files": 2, "sealed_bytes": 3203302024, "rows": 1,
 "engine": "warm", "engine_us": 1200, "describe_us": 8400, "scan_us": 271000, "worker_us": 290300,
 "wait_us": 4100, "scan_bytes": 41820160, "read_bytes": 40108032, "requests": 14}
```

`scan_bytes` is what the plan says the shard reads of its files, the referenced columns' bytes (T-706); `read_bytes` and `requests` are what the shard's engine fetched over HTTP and how many requests it took, measured on the shard (`SMOLQUERY_QUERY_READ_BYTES`), so the two accountings sit side by side on every shard. A shard that read only local files fetched nothing.

`engine` says where the shard's engine came from, as `engine_start`'s meta does for the job: `warm` or `cold` from a peer's pool, `standalone` for a burst runner's cold start, which is why `engine_us` differs by orders of magnitude between kinds. `worker_us` is the whole of the worker's time from engine to reply; `wait_us` is the rest of the span, which on a peer is the wire and on a runner is the lease, the boot when the pool had to grow, and the wire. `kind` is `peer` for a node of the query service, whose `target` is its node name, and `runner` for a burst runner (PL-77), whose `target` is the name of the pool it was leased from (`"Smolquery.Burst.Pool"`) and whose `node` is the runner's own node name. `sealed_bytes` counts the shard's sealed files only; hot-tier entries count in `files` and in `hot_files` but carry no size, and `hot_files` is always `0` on a runner, because hot units are dealt to peers alone. A shard that failed carries `error` instead of the timings. A shard still running when another shard failed is stopped, and leaves no span: `gather`'s `shards` says how many there were. Nothing crosses to the worker but the request: the worker returns its timings in the reply and the coordinator emits the span, so a shard on another node, or on a burst runner, needs no trace context and no exporter.

Every phase always emits an `[:smolquery, :query, :span]` telemetry event. The `trace` option only decides whether this job collects them. A job that failed or was cancelled still settles with the spans it got: the partial trace is exactly what explains the failure. History does not persist the trace, the same as `statistics` and `explain`. A non-boolean `trace` value is a 400.

## Distributed execution (PL-49)

`"distributed": true | false` overrides the deployment's `SMOLQUERY_DISTRIBUTED_QUERY` default (on) for this job only. One query node with no burst runners never scatters, even with `true`, and the `local` burst backend's runners do not count, since they share its machine (T-769). `POST /v1/queries` and `POST /v1/jobs` both take it. A distributed answer carries a **`scatter`** object on the job — `{"shards": 5, "partialBytes": 41210, "peers": 3, "burst": 2, "burstWaitMs": 2140, "burstRefused": null, "backend": "lambda", "scanBytes": 41820160, "readBytes": 40108032}` (the burst fields are PL-77; `backend` is `null` on a node that leases no runners) — and `"scatter": null` means the ordinary single-engine scan answered, including every fallback. A query that does not decompose, or any distributed failure, falls back silently and answers the same rows. A bare `SELECT count(*) FROM t` never scatters: the engine answers it from file metadata without a scan, and distribution only added the fixed costs (T-448). History does not persist `scatter`. A non-boolean `distributed` value is a 400.

`"burst": false | "auto" | n` says whether a distributed query may also fan out to burst runners, ephemeral compute leased for the seconds it scans (PL-77), and how many. `false` keeps the query on the cluster's own nodes. `"auto"`, the deployment default (`SMOLQUERY_BURST_DEFAULT`), bursts when the sealed scan is at least `SMOLQUERY_BURST_MIN_SCAN_BYTES`, with one runner per `SMOLQUERY_BURST_TARGET_BYTES`. A count asks for exactly that many. Every answer is capped by `SMOLQUERY_BURST_MAX_PER_JOB` and by the node's pool. The job records what it got, never what it asked: `scatter` carries `peers` and `burst`, the shards that ran on each, the longest runner wait in `burstWaitMs`, and `burstRefused` when the request, explicit or the default, got no runner: an object with a `reason` (`under_threshold`, with the `scanBytes` and `thresholdBytes` it was judged against; `no_pool` for a count asked of a node that leases no runners; `too_few_files` when the sealed files all fit on the peers; `runners_unreachable` when every lease failed and the shards ran on peers instead), or `null`. A job that stays on one engine has `"scatter": null` and so no `burstRefused`. The `smolquery_query_burst_refused_total` metric still counts it when the job asked for more than the node could give: `no_pool`, `same_machine` for a count asked of one query node whose runners share its machine, `too_few_files`, or `runners_unreachable`. An `auto` job under the threshold on one query node counts nothing, because that is how most queries run there. A runner shard that fails is retried once on a peer when enough of the deadline remains; otherwise the query falls back to one engine like any other distributed failure. With one query node it falls back at once, with no retry, and a failed runner merge shard leaves its inputs to the final merge. A runner partial larger than `SMOLQUERY_BURST_SPILL_INLINE_MAX_BYTES` is written to the sealed store and read from there by the merge, then deleted, so `partialBytes` counts it either way. Hot-tier data is read by the peers alone, so a burst answer is as fresh as any other. `burst` is ignored when `distributed` is `false`. Any other value is a 400.

`"fileCache": true | false` controls the node's sealed-tier read cache for this job only (T-629), where the deployment runs one (`SMOLQUERY_QUERY_FILE_CACHE_DIR`). Unset, a scan whose live sealed files the cache has never read add up to more than `SMOLQUERY_QUERY_FILE_CACHE_BYPASS_BYTES` (512 MiB) skips the cache and reads the object store directly; every other scan reads through it. A file counts as read once any block of it is cached: the cache holds only the columns a query read. `true` reads through it whatever the size, which fills it for the next run; `false` skips it. The job reports what it did as **`fileCache`**: `"used"`, `"bypassed"`, `"off"`, or `null` when the node has no cache. A distributed job reports `"used"` when any shard read through its own node's cache; each shard decides against its own node (T-630). History does not persist `fileCache`, so a job read back from history has `null`. A non-boolean `fileCache` value is a 400.

## Query statistics

A finished job carries a **`statistics`** object. It appears on the `job` in a `POST /v1/queries` response. It also appears on `GET /v1/jobs/:id` while the runner holds the job. History does not persist it, so an expired job answers `"statistics": null`:

```json
{
  "filesTotal": 12, "filesScanned": 4,
  "rowsScanned": 100000, "bytesScanned": 6815744, "mibScanned": 6.5, "fileBytes": 52428800,
  "bytesRead": 6520832, "bytesAccounted": 6815744, "accounting": "plan",
  "hot":    {"filesTotal": 9, "filesScanned": 1, "rowsScanned": 1000, "bytesScanned": 4096, "fileBytes": 4096},
  "sealed": {"filesTotal": 3, "filesScanned": 3, "rowsScanned": 99000, "bytesScanned": 6811648, "fileBytes": 52424704}
}
```

The numbers are plan-derived. They report the files the planner decided the query needs, plus those files' catalog and manifest sizes. They are not engine-measured input/output (I/O). The tiers prune by different mechanisms, so the report keeps them separate.

`bytesScanned` is what the query reads of those files (T-704): the bytes of the columns it references, summed from the catalog's per-file column stats, since Parquet is columnar and the engine reads only those chunks. It is the number to bill on, as BigQuery's bytes processed is: `SELECT count(*)` over a 92 GB table scans 0 bytes, `SELECT UserID` one column of a hundred, `SELECT *` all of it. `fileBytes` is the whole size of the same files, the upper bound. On the hot tier the two are equal, since a micro-segment is small and served whole by its buffer pod; they are also equal when the catalog has no per-column sizes. The count is by column name over the whole statement, so a join whose tables share a column name counts it for both.

For the hot tier, `filesTotal` counts the micro-segments that passed the membership rule. `filesScanned` counts what survived the WHERE pruner and the Top-N bound (T-400): the planner's pruning, counted. For the sealed tier, `filesTotal` counts the segments listed at the pinned snapshot and `filesScanned` the ones the planner keeps after pruning by the catalog's per-file bounds (T-705): a bound on an integer, double, timestamp or date column skips the files whose minimum and maximum put every row outside it, so a query over a table sorted by time reads, counts and bills only the files its window touches. `rowsScanned`, `bytesScanned` and `fileBytes` count the kept files only. A bound on a string or decimal column does not prune here, and DuckDB may prune further at scan time, inside a file by row group; the planner cannot see that, so the sealed numbers are an upper bound on what is read.

`bytesRead` is the one measured number (T-706): what the query fetched over HTTP, summed from the shards' engines when it scattered and from the job engine when it ran on one, as DuckDB's own request log recorded it. It is what the object store sent: a local-disk store and a file-cache hit fetch nothing. It is `null` while the job runs, on a deployment with `SMOLQUERY_QUERY_READ_BYTES=false`, and when any shard of a scattered job did not measure, since a partial sum would pass for the whole. Both numbers are always present so the two accountings can be compared; `accounting` says which one the deployment treats as the bytes the query is accounted for (`SMOLQUERY_QUERY_BYTES_ACCOUNTING`, `plan` by default) and `bytesAccounted` is that number. A job that measured nothing is accounted by plan whatever the setting.

## Errors

Failures answer one JSON envelope everywhere:

```json
{"error": {"code": 401, "status": "UNAUTHENTICATED", "message": "missing or invalid API key"}}
```

A `503 UNAVAILABLE` from a query means a buffer node the reader expected could not answer. The result would have been silently short. See [fan-out](architecture.md#clustered-fan-out).

A `503 UNAVAILABLE` from a `/v1/connections` route means this node holds no `SMOLQUERY_CREDENTIAL_KEY`, so it can neither seal a new password nor open a stored one. Set the key and restart the node. A `422 FAILED_PRECONDITION` on the same routes means the stored password does not open with the key this node holds — the key changed, and the connection must be registered again.

## ClickHouse HTTP insert

ClickHouse's insert, `POST /?query=INSERT INTO db.table FORMAT RowBinary`, is not on this listener. The `:clickhouse` role serves it on its own port, 8123, the way the `:pg` role serves the Postgres wire. See [clickhouse.md](clickhouse.md).
