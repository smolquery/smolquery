# Configuration

Environment variables configure a release. Application config configures a Mix
project. `config/runtime.exs` resolves the environment variables at boot. The
environment variables are the deployment surface. The application config is the
full set of settings behind them.

The release validates environment values before any service subtree starts:

- A numeric operational value must be a positive decimal integer. The exception
  is a setting that documents zero as a switch, such as
  `SMOLQUERY_COMMIT_SIBLINGS` or `SMOLQUERY_SEAL_BACKOFF_BASE_MS`.
- A listener port must be in `1..65535`.
- An IP (Internet Protocol) value must be a valid IPv4 or IPv6 address.
- `SMOLQUERY_MAX_RESULT_ROWS` also accepts `infinity`.

An invalid value fails the boot. The boot error names the variable, the
received value, and the accepted shape.

## Environment variables

### Roles and the front door

| variable | effect (default) |
|---|---|
| `SMOLQUERY_ROLES` | Selects the service subtrees that start (`all`). Use `all`, `none`, or a comma-separated subset of `api,ingest,buffer,storage,query,web,pg,clickhouse,victoriametrics`. An unknown name fails the boot. `none` starts no service: the node still joins the cluster and runs the role-independent children, which is what a node that only leases burst runners needs |
| `SMOLQUERY_API_KEY` | The Bearer key that every `/v1` route requires. It is also the credential that changes a table's columns: there is no separate privilege for `ALTER TABLE` or the column routes. A node with the `:api` role and no key refuses to boot |
| `SMOLQUERY_API_IP` / `SMOLQUERY_API_PORT` | The API (application programming interface) bind address and port (`0.0.0.0` in the prod image / `4000`) |
| `SMOLQUERY_INSERT_MAX_IN_FLIGHT_BYTES` | The most ingest-body bytes that an API node admits at once (T-245). `SmolqueryApi.Admission` counts `POST .../insert` bodies by the declared `content-length` before it reads any body. Past the limit, it refuses a request with a 429 and `retry-after: 1`. The refusal costs a header read, never a body. A client burst thus sheds load instead of an out-of-memory (OOM) kill of the pod. Unset, the limit is a quarter of the container's cgroup memory limit, with a floor of one NDJSON (newline-delimited JSON) body (`SMOLQUERY_INSERT_MAX_NDJSON_BYTES`). Without a cgroup limit, the value is `268435456`. An idle counter always admits one request; the route's own body cap decides what is too large |
| `SMOLQUERY_INSERT_MAX_NDJSON_BYTES` | The largest `POST .../insert` body an API node reads (`8000000`). A larger body is a 413 that names the cap. The value is also what `SmolqueryApi.Admission` reserves for an insert that declares no `content-length`, and the floor of the derived in-flight limit. Raise it only with the memory to match: the route holds the whole body in heap before it parses |
| `SMOLQUERY_PG_PASSWORD` | The password every Postgres wire client must present (PL-58). It opens `ALTER TABLE` as well as `SELECT`. Unset, the edge takes the API key, so one credential opens both front doors. A node with the `:pg` role and neither refuses to boot |
| `SMOLQUERY_PG_AUTH` | How the Postgres wire password crosses: `scram-sha-256` (default — it does not cross at all) or `cleartext` for a legacy client |
| `SMOLQUERY_PG_IDLE_TXN_TIMEOUT_MS` | Terminates a Postgres wire connection that sits idle inside a transaction block (`300000` ms; `0` disables). A block pins its snapshot (PL-58 layer 7), and an abandoned block would hold that pin; the refusal is Postgres's own `FATAL 25P03`. A session may `SET idle_in_transaction_session_timeout` lower, never higher, and cannot disable it |
| `SMOLQUERY_PG_TLS_CERT` / `SMOLQUERY_PG_TLS_KEY` | PEM certificate and key for the Postgres wire listener. Set both and `SSLRequest` upgrades the connection; set neither and the edge declines it. One without the other fails the boot |
| `SMOLQUERY_PG_IP` / `SMOLQUERY_PG_PORT` | The Postgres wire listener bind address and port (`127.0.0.1` / `5432`). Expose the listener beyond the node only with TLS set, or behind a TLS terminator. See [postgres-wire.md](postgres-wire.md) |
| `SMOLQUERY_CLICKHOUSE_PASSWORD` | The password every ClickHouse HTTP insert and query must present (T-477), as `X-ClickHouse-Key`, basic auth, the `password` parameter, or a `Bearer` token. Unset, the edge takes the API key. A node with the `:clickhouse` role and neither refuses to boot |
| `SMOLQUERY_CLICKHOUSE_UNANSWERED_LOG` | How a statement the ClickHouse edge could not answer is logged (T-480): `redacted` (the default; string literals become `'?'`), `verbatim`, or `off`. It is counted in `smolquery_clickhouse_unanswered_total` either way. See [clickhouse.md](clickhouse.md) |
| `SMOLQUERY_CLICKHOUSE_TOTAL_ROWS_MAX_TABLES` | The most tables one statement may read `system.tables.total_rows` from (T-513, `256`). Each is one plan in the query service, two at a time, with no scan. HyperDX sums `total_rows` over every table with no `WHERE`, so set it at or above the deployment's table count; a statement over more is a 400 (code 36) rather than a sum that is short |
| `SMOLQUERY_CLICKHOUSE_CATALOG_CHECK_MS` | How often, at most, a `system.*`, `DESCRIBE`, `SHOW` or `EXISTS` statement on the ClickHouse edge reads the lake's schema version (T-529, `1000`). A new dataset, table or column is seen within it. The read is one statement; the `system` tables are rebuilt only when the version has moved |
| `SMOLQUERY_CLICKHOUSE_CATALOG_REBUILD_MS` | How long the ClickHouse edge's `system` tables may go without a rebuild when the schema version has not moved (T-529, `30000`). A clustering key moves no version, so `system.tables.sorting_key` can be this stale. A rebuild reads every table's schema and every catalog statement waits behind it: raise it on a lake of many tables. `smolquery_clickhouse_catalog_refresh_microseconds_total{result="rebuilt"}` over `smolquery_clickhouse_catalog_refreshes_total{result="rebuilt"}` is what one costs |
| `SMOLQUERY_CLICKHOUSE_IP` / `SMOLQUERY_CLICKHOUSE_PORT` | The ClickHouse HTTP listener bind address and port (`127.0.0.1` / `8123`). It speaks plain HTTP, so expose it beyond the node only behind a TLS terminator. See [clickhouse.md](clickhouse.md) |
| `SMOLQUERY_VICTORIAMETRICS_PASSWORD` | The password every Prometheus remote write must present to the VictoriaMetrics edge (PL-70), as a `Bearer` token (vmagent's `-remoteWrite.bearerToken`) or with basic auth under any user name. Unset, the edge takes the API key. A node with the `:victoriametrics` role and neither refuses to boot |
| `SMOLQUERY_VICTORIAMETRICS_TABLE` | The table every remote-written sample lands in, as `dataset.table` (`metrics.samples`). The edge creates the dataset and the table, clustered by `name, ts`, on the first write that finds them missing. Anything but two identifiers fails the boot |
| `SMOLQUERY_VICTORIAMETRICS_LOOKBACK_MS` | How far back a MetricsQL instant selector looks for a sample on the VictoriaMetrics edge (PL-70, `300000`). A query step longer than it is the lookback instead |
| `SMOLQUERY_VICTORIAMETRICS_MAX_SERIES` | The most series one MetricsQL selector, or one `/api/v1/series` request, may match on the VictoriaMetrics edge (`10000`). A query past it answers 422 instead of running |
| `SMOLQUERY_VICTORIAMETRICS_MAX_SAMPLES` | The most raw samples one MetricsQL selector may read into the node to compute its rollups (`5000000`, about 250 MB held while the query runs). A query past it answers 422 instead of running; `smolquery_victoriametrics_query_samples_total` is what to size it by |
| `SMOLQUERY_VICTORIAMETRICS_MAX_SAMPLES_PER_QUERY` | The most raw samples all the selectors of one MetricsQL query may read between them (`10000000`; `a / b + c` reads three selectors, and a selector written twice over one range is read once). A query past it answers 422 |
| `SMOLQUERY_VICTORIAMETRICS_MAX_QUERY_DURATION_MS` | The longest a MetricsQL query, or a metadata request, may run on the VictoriaMetrics edge, VictoriaMetrics' `-search.maxQueryDuration` (`30000`). A request's `timeout` is held to it; a query past it is cancelled and answers 503 `timeout` |
| `SMOLQUERY_VICTORIAMETRICS_MAX_CONCURRENT_FETCHES` | How many of one MetricsQL query's reads run at once (`4`, T-633): the selectors and pushed aggregates of `a / b` or `a or b or c` each run as a query service job, together, so the query waits for the slowest. The query service refuses a job past its `max_concurrent_jobs` (`8`) |
| `SMOLQUERY_VICTORIAMETRICS_COLUMNAR` | Writes the samples and the labels of a remote write to two tables, `metrics.samples_points` and `metrics.samples_series`, instead of the labels beside every sample (`false`). Set it only when every node runs a release that has it: an earlier one leaves the new samples out of its answers. The new tables need a retention of their own. See [victoriametrics.md](victoriametrics.md#labels-once-a-series) |
| `SMOLQUERY_VICTORIAMETRICS_LABEL_CHECK_INTERVAL_MS` | How often a node that writes with `SMOLQUERY_VICTORIAMETRICS_COLUMNAR=true` compares the series it knows to have a label row with the table (`60000`). Labels that were lost are written again within this time |
| `SMOLQUERY_VICTORIAMETRICS_SERIES_CACHE_BYTES` | The most memory that the ids of known label sets take on a node that writes with `SMOLQUERY_VICTORIAMETRICS_COLUMNAR=true`. Unset, an eighth of the container's cgroup memory limit, `536870912` (512 MiB) at most. Without a cgroup limit it is `536870912`. A series that finds no room costs CPU with every body, and nothing is lost. `smolquery_victoriametrics_label_cache_bytes` shows what is used |
| `SMOLQUERY_VICTORIAMETRICS_DESCRIBED_SERIES_ENTRIES` | The most series that such a node remembers to have a label row (`1000000`, about 40 bytes each, and as many again for a sender of samples older than two days). A series past it writes its labels with every body. A tenth of the series that all nodes together write in a day is the least that works: with fewer, the check of the labels fails |
| `SMOLQUERY_VICTORIAMETRICS_MAX_POINTS_PER_SERIES` | The most points of a `query_range` step grid, VictoriaMetrics' `-search.maxPointsPerTimeseries` (`30000`; Grafana asks for about 1,000). A grid past it answers 422 |
| `SMOLQUERY_VICTORIAMETRICS_IP` / `SMOLQUERY_VICTORIAMETRICS_PORT` | The VictoriaMetrics listener bind address and port (`127.0.0.1` / `8428`, VictoriaMetrics' own). It speaks plain HTTP, so expose it beyond the node only behind a TLS terminator. Its write bodies are held to `SMOLQUERY_INSERT_MAX_NDJSON_BYTES` as sent, and counted against an in-flight limit of its own that derives as the API's does |
| `SMOLQUERY_VICTORIAMETRICS_MAX_QUERY_BYTES` | The longest MetricsQL text the VictoriaMetrics edge parses, in `query` or in each `match[]` (`16384`), VictoriaMetrics' `-search.maxQueryLen`. A longer one, or one that is not UTF-8, answers 400 `bad_data` before it is parsed |
| `SMOLQUERY_VICTORIAMETRICS_MAX_DECODED_BYTES` | The most a remote write block may inflate to on the VictoriaMetrics edge (`33554432`, 32 MiB: four times vmagent's largest default block, 8 MiB). A block past it answers 400, which vmagent drops rather than retries. Each write holds its inflated size against the edge's in-flight limit while it is decoded and written |
| `SMOLQUERY_WEB_IP` / `SMOLQUERY_WEB_PORT` | The web UI (user interface) bind address and port (`127.0.0.1` / `4002`). Expose the listener only on purpose |
| `SMOLQUERY_METRICS_IP` / `SMOLQUERY_METRICS_PORT` | The metrics listener bind address and port (`127.0.0.1` single-node, `0.0.0.0` in the prod image / `4003`). Every node serves `GET /metrics`, whatever its roles. The internal secret gates the endpoint |
| `SMOLQUERY_WEB_USERNAME` / `SMOLQUERY_WEB_PASSWORD` | The basic-auth credential that every UI route requires. A node with the `:web` role and no credential refuses to boot |
| `SMOLQUERY_WEB_HOST` | The public host of the UI (`localhost`). It is also the default `check_origin` source |
| `SMOLQUERY_WEB_CHECK_ORIGIN` | Set `false` to accept any websocket origin. Or set a comma-separated origin list (default: the `SMOLQUERY_WEB_HOST` value). Each entry needs a scheme or a leading `//`, for example `https://ui.example.com` |
| `SMOLQUERY_SECRET_KEY_BASE` | Signs the web UI session that guards the LiveView socket. **Required** on a node with the `:web` role. The value must be at least 64 bytes (`mix phx.gen.secret`). Set the same value on every `:web` node |
| `SMOLQUERY_INTERNAL_SECRET` | The secret that internal HTTP uses to prove itself. A single node generates it per boot. A cluster requires a non-empty shared value before it boots |
| `SMOLQUERY_CREDENTIAL_KEY` | The key that seals the passwords of federated Postgres connections (T-322). The value is 32 bytes, base64 encoded (`openssl rand -base64 32`). Set the same value on every node. The catalog stores only ciphertext, so the key never reaches the metadata database; a lost key invalidates every stored connection and the operator re-enters the passwords. A deployment that registers no connection needs no key |

### Storage and the catalog

| variable | effect (default) |
|---|---|
| `SMOLQUERY_DATA_DIR` | The one directory that holds everything durable (`/data` in the image) |
| `SMOLQUERY_BUFFER_DIR` / `SMOLQUERY_SEALED_DIR` | Splits a tier onto its own disk (default: under the data dir) |
| `SMOLQUERY_CATALOG` | The DuckLake metadata database, for example `postgres:dbname=smolquery` (default: the data dir's SQLite). Every role that starts resolves it — the buffer too, since T-439: a buffer node attaches the metadata database to confirm a batch's column ids before writing them, so a buffer-only node needs the same reach to it that a storage node has. The boot step puts a SQLite catalog in WAL (write-ahead log) mode (T-698), so a long query no longer blocks catalog commits. WAL keeps `catalog.sqlite-wal` and `catalog.sqlite-shm` beside the file. Back up all three files together, or stop the node first |
| `SMOLQUERY_CATALOG_READER` | With Postgres metadata, whether the catalog's reads go over Postgrex instead of DuckDB's postgres extension (`true`, T-608). The extension copies whole metadata tables to the client for each read, and on the sandbox that was 0.3-3.3 s of every query's planning. `false` sends reads back through DuckDB. Writes always go through DuckLake. A metadata string with a key Postgrex has no equivalent for (such as `sslmode`) keeps the DuckDB path. The indexes its reads want are a catalog migration the boot step applies (T-609); see the rollout note in deployment.md |
| `SMOLQUERY_CATALOG_READER_POOL_SIZE` | Connections in each lake's Postgrex read pool (`4`, T-608). Plans on one node read in parallel up to this many. Every role that resolves a lake opens its own pool |
| `SMOLQUERY_CATALOG_AUTOMATIC_MIGRATION` | `true` lets the boot step migrate the catalog to the extension's newer format, once, under its lock (`false`). No other attach migrates. The migration is one-way. Nodes on the old extension cannot read the result. See [deployment.md](deployment.md#catalog-format-upgrades) |
| `SMOLQUERY_SNAPSHOT_KEEP_MS` | The time-travel promise (`86400000`). The value must exceed the longest pinned query. It must also exceed `retire_grace_ms` |
| `SMOLQUERY_SEAL_ROW_GROUP_SIZE` | Sets `ROW_GROUP_SIZE` on every sealed Parquet `COPY`, for seal and compaction alike (`1048576`, T-280). A sealed-tier scan over `httpfs` pays roughly one range request per row group. This value thus sets a query's request count per segment. Smaller groups buy finer clustered-key pruning at that cost. The setting applies to newly written segments only. Compaction never revisits a healthy-sized segment, so old data keeps its old row groups. The seal path has no OOM adaptation. A claim's inputs are frozen. A seal `COPY` that deterministically OOMs at this size therefore retries forever. On a memory-tight node, lower this value or raise `SMOLQUERY_STORAGE_MEMORY_LIMIT` |
| `SMOLQUERY_SEAL_ROW_GROUP_BYTES` | Adds `ROW_GROUP_SIZE_BYTES` to every sealed Parquet `COPY` and the merge's scratch files (unset, T-727). A row group then closes at this many bytes, even before `SMOLQUERY_SEAL_ROW_GROUP_SIZE` rows. The minimum is `1048576` (1 MiB), so a value meant in megabytes fails at boot. DuckDB 2.0 reads each Parquet data page with a buffer per thread. On a long, compressible JSON column, 102k-row groups (`SMOLQUERY_SEAL_ROW_GROUP_SIZE=100000`) needed about 11 GB to read at 32 threads. 400k- and 1M-row groups of the same data read within 8 GB. With `33554432` (32 MB), it read in 2 GB. The cap applies to every table, so on wide tables it also cuts the large row groups that keep `httpfs` request counts low. `SMOLQUERY_SEAL_DATA_PAGE_BYTES` bounds the same reads without shrinking row groups, so prefer it where compactions have memory to spare. Applies to newly written segments only: compaction never revisits a healthy-sized segment, so files already written keep their pages |
| `SMOLQUERY_SEAL_DATA_PAGE_BYTES` | Adds `DATA_PAGE_SIZE_LIMIT` to every sealed Parquet `COPY` and the merge's scratch files (unset, T-757). Each column chunk is then cut into data pages of about this many bytes; row groups keep `SMOLQUERY_SEAL_ROW_GROUP_SIZE` rows. Unset, DuckDB writes pages of up to `104857600` (100 MB), which is also the largest value it takes. The value must be from `65536` (64 KiB, our floor) to `104857600` (DuckDB's ceiling), so a value meant in megabytes fails at boot. DuckDB 2.0 reads each page with a buffer per thread: at 32 threads, a long JSON column that needed 12 GB in 100 MB pages read in 256 MB in 1 MiB pages, a realistic log table in 512 MB instead of 3 GB, and reads ran 15 to 25% faster. Realistic logs came out 1% smaller; synthetic JSON that compresses about 200x came out 13% larger. It is off by default because of the write. A seal or compaction needs about 10% more memory, at any page size from 1 to 32 MiB. And in DuckDB 2.0.0 a `COPY` that runs out of memory can hang instead of failing (T-765), which small pages make likelier: at 2 threads, 4 of 60 such writes hung with DuckDB's pages, 33 of 60 with 1 MiB pages. Set it only on a node whose seals and compactions both have memory to spare. A hung `COPY` times out after `SMOLQUERY_MERGE_COPY_TIMEOUT_MS` but never finishes, and its engine connection runs statements one at a time, so every later seal or compaction on it waits until the node restarts. Seals are the likelier victim: a seal has no OOM adaptation and retries the same write. Applies to newly written segments only |
| `SMOLQUERY_MERGE_INPUTS_PER_CALL` | The cap on `read_parquet` inputs in any one engine call of the merge (`12`, T-246/T-247). Per-input cost over `httpfs` is what outruns the engine's 30 s call timeout. The merge reads a larger input list in capped chunks into a temp table. A seal claim of any size therefore merges. The docs of `Smolquery.StorageService.Runtime` derive the default |
| `SMOLQUERY_MERGE_COPY_TIMEOUT_MS` | The call budget for the merge's final `COPY` (`300000`, T-261). The `COPY` writes the sealed segment. Its duration scales with the claim's bytes, not with per-input `httpfs` latency, so the engine's 30 s default would decide how large a backlog may seal. A merge of packed columns has no `COPY`, and there this is the budget for the whole merge, seal or compaction, with the copies of its inputs from the store. The largest group that a compaction takes, 8 GiB of estimated rows, merged in 11 to 20 s on a laptop; to copy 1 GiB takes 11 s at 100 MB/s. So the default leaves room for a store of about 4 MB/s |
| `SMOLQUERY_MERGE_STAGING_TIMEOUT_MS` | The call budget for one staging chunk of the merge (`120000`). `SMOLQUERY_MERGE_INPUTS_PER_CALL` bounds a chunk's inputs, not its bytes. Twelve compaction inputs near `compact_below_bytes` move hundreds of megabytes on a slow link |
| `SMOLQUERY_MERGE_DESCRIBE_TIMEOUT_MS` | The call budget for the schema `DESCRIBE` before a projection (`120000`, T-288). The call's own work is small. Its budget is spent on a serialized connection, where every other merge's staging call is this call's queue time |
| `SMOLQUERY_MAX_CONCURRENT_SEALS` | The seals in flight on one storage node (`2`). Each slot gets its own connection on the merge engine, so this value also sets the merge calls that can run at once. Signalling is level-triggered. A signal shed at the bound costs a `SMOLQUERY_SEAL_RETRY_MS` delay, never a lost seal. More, smaller claims in parallel is the shape that drains a wide backlog; raise this together with a lower `SMOLQUERY_CLAIM_VALVE_FACTOR`, and watch the engine's memory limit, which the slots share. Read the resolved value off the `storage shape:` line at boot |
| `SMOLQUERY_SEAL_BACKOFF_BASE_MS` | The cooldown after a table's first failed seal (`30000`, T-299). After `n` consecutive failures the table's signals are shed for `min(base × 2^(n-1), max)`. A success clears the cooldown. The default equals `SMOLQUERY_SEAL_RETRY_MS`, so the first failure adds nothing. `0` turns the cooldown off |
| `SMOLQUERY_SEAL_BACKOFF_MAX_MS` | The ceiling on that cooldown (`600000`). A claim failing identically every re-signal burns an attempt slot and the merge engine's shared memory for the full failed attempt. That is the shape that stalled sealing cluster-wide. Unlike the base, this value must be positive. The cooldown is `min(base × 2^(n-1), max)`, so a `0` ceiling disables the cooldown whatever the base says. Turn the cooldown off through the base |
| `SMOLQUERY_STORAGE_MEMORY_LIMIT` | The DuckDB memory limit for the storage merge engine (T-250). Unset, the limit is half the container's cgroup memory limit. The merge thus scales with the pod. Only without a cgroup limit does the engine fall back to `SMOLQUERY_MEMORY_LIMIT`. That fallback is one size for every engine on every role. That one size is what left a 4 Gi pod merging inside 954 MiB. The boot log shows the resolved value and its source, and the `storage shape:` line repeats it |
| `SMOLQUERY_STORAGE_COMPACT_MEMORY_LIMIT` | The DuckDB memory limit for the compaction engine (T-259). Compaction runs on its own engine, so a timed-out merge cannot starve seals. The compactor recycles the engine after a call exit. Unset, the limit is a quarter of the container's cgroup memory limit. Only without a cgroup limit does the engine fall back to `SMOLQUERY_MEMORY_LIMIT`. The boot log shows the resolved value and its source, and beside a configured value it shows what the quarter would have been (T-458): the sandbox ran compaction at a configured 512 MiB in a 6 Gi container, every merge of one table OOMed, and five gigabytes sat idle. Prefer leaving it unset. A table of packed columns, such as `metrics.samples_points`, is merged without DuckDB and outside this limit, in little memory (see "Packed columns, without DuckDB" in [architecture](architecture.md)). The engine then only reads footers |
| `SMOLQUERY_STORAGE_COMPACT_MIB_PER_THREAD` | How many MiB of the compaction engine's memory limit each of its DuckDB threads gets (T-591). The engine takes one thread per this many MiB, at least one, and at most the engine thread count. DuckDB's sort needs a floor of memory on every thread before it can spill; below it a merge fails with "failed to pin block" instead. A week of metrics samples OOMed at 512 MB on 6 and 8 threads, and merged at 512 MB on 2 to 4 threads in about the same time (T-589). Raise it for very wide rows. A memory limit this cannot divide, such as `80%` or `none`, keeps DuckDB's default thread count and logs a warning. The boot log shows the resolved thread count. Defaults to `256` |
| `SMOLQUERY_COMPACT_BACKOFF_BASE_MS` | The cooldown after a table's first failed compaction (`600000`, T-458). After `n` consecutive failures the table is left out of the sweep until `min(base × 2^(n-1), max)` has passed. A success clears the cooldown. The default is two sweep intervals, so the first failure costs one skipped sweep. `0` turns the cooldown off. A merge OOM while the table's row cap is above its floor, and a corruption-shaped failure, do not back off: the row-cap calibration (T-262) and the quarantine (T-310) need the next sweep. The compactor used to re-run a merge that OOMed every time on every sweep, minutes of merge per attempt, and the seals queued behind its catalog transaction timed out |
| `SMOLQUERY_COMPACT_BACKOFF_MAX_MS` | The ceiling on that cooldown (`14400000`, four hours). Must be positive; turn the cooldown off through the base |
| `SMOLQUERY_COMPACT_MAX_ROWS` | The cap on a compaction group's summed rows (`4194304`, T-260). `compact_max_bytes` bounds compressed bytes only. On ~100x-compressible data, a 47 MiB group held ~25M rows. Merge cost scales with rows, so that group blew the merge's five-minute budget. It then re-planned identically every sweep. Sizing already reads each footer's `num_rows`, so the cap costs no new I/O (input/output). The compactor skips a head file when no neighbor fits beside it under the cap. A row-heavy file thus cannot wedge the table's backlog. The default is a start, not a prediction of the pin rate. The compactor adapts the cap per table. A merge OOM halves a table's cap, never below `65536` rows. Sustained evidence at the tightened cap earns it back (`Smolquery.StorageService.Scheduler.Caps.adjusted_row_caps/3`, T-262) |
| `SMOLQUERY_COMPACT_BUCKET_MS` | The time-bucket width that compaction ownership shards on (`3600000`, T-269). Ownership used to be per table. One node then compacted a hot table alone while its peers idled. The ring now owns `{table, bucket}`. A segment's bucket is its ULID (Universally Unique Lexicographically Sortable Identifier) timestamp over this value. **Set it identically on every storage node.** Disjointness requires every node to compute the same bucket ids. Divergent values during a rolling change make two nodes merge the same runs until the rollout completes. A merge group stays inside its bucket, with one exception. A bucket that cannot meet `compact_min_inputs` alone rolls its candidates into the node's next owned bucket. Quiet tables thus still compact. Smaller buckets spread a backlog across more nodes. They also widen those carries |
| `SMOLQUERY_COMPACT_TARGET_BYTES` | The size a table's files settle at (T-592). Files older than two buckets merge again at the span level, within one `SMOLQUERY_COMPACT_SPAN_MS`, until they are at least half this size; a merge never passes it. The default of `1073741824` makes files of 512 MiB to 1 GiB, each spanning at most a day, and reaches that size about two hours after the data arrives rather than once a day closes. The span level has no fixed row cap: the merge spills (T-591), and `SMOLQUERY_COMPACT_SPAN_DECODED_BYTES` caps its rows by decoded size (T-601). A merge that sorts its whole group spills about 30-40x its output (T-589), so keep `SMOLQUERY_MAX_TEMP_DIRECTORY_SIZE` above that for the target; a group larger than `SMOLQUERY_COMPACT_WINDOW_DECODED_BYTES` merges window by window instead and spills far less (T-607), and raise `SMOLQUERY_MERGE_COPY_TIMEOUT_MS` if a target-sized merge outruns it. `off` keeps every merge at the hour level, as before T-592 |
| `SMOLQUERY_COMPACT_SPAN_BUDGET_MS` | How long a sweep may spend starting span-level merges, after every table's hour level has run (T-603). Default `120000`. No span merge starts after it; the tables not reached wait for the next sweep, and a merge already running finishes. `0` runs no span merge. |
| `SMOLQUERY_COMPACT_SPAN_DECODED_BYTES` | The most a span-level group may decode to in a merge, estimated per plan from the text width of up to 1,024 rows of its first file (T-601). Default `8589934592` (8 GiB). Compressed bytes cannot bound this: a `MAP` or `VARIANT` row of about 4 bytes on disk decodes to about 3 KiB. |
| `SMOLQUERY_COMPACT_WINDOW_DECODED_BYTES` | How much of a span-level merge is sorted at once, in estimated decoded bytes (T-607). Default `268435456` (256 MiB). A span group of more rows than this holds at the group's estimated row width merges window by window: localized to runs, partitioned by the leading clustering column, each window sorted on its own, then concatenated in order. The merge then sorts in memory instead of spilling a sort of the whole group. Lower it for wide rows or a small compaction engine. |
| `SMOLQUERY_COMPACT_SPILL_FLOOR_BYTES` | A sweep runs the hour level only while the spill filesystem (`SMOLQUERY_SPILL_DIR`) has less free space than this (T-601). The same happens while a recycled compaction engine's abandoned merge still holds a spill directory. Default `2147483648` (2 GiB); `0` turns the free-space check off. A merge without DuckDB writes there too: its runs, and a copy of one input at a time when the sealed tier is an object store. |
| `SMOLQUERY_COMPACT_SPILL_SHARE` | Each compaction engine instance sets its `max_temp_directory_size` to 1/N of the spill filesystem's free space when it starts, at most `SMOLQUERY_MAX_TEMP_DIRECTORY_SIZE` (T-601). Default `4`. A rebuilt engine then takes a share of what an abandoned merge left, not another fixed cap. |
| `SMOLQUERY_COMPACT_SPAN_MS` | The widest time span one compacted file covers (`86400000`, a day, T-592). Retention drops a file only once all of it has aged out, so this is how far past its TTL a row can live. Span-level work is owned per table and span, like the hour level's buckets. Must be larger than `SMOLQUERY_COMPACT_BUCKET_MS` |
| `SMOLQUERY_COMPACT_FRESH_INTERVAL_MS` | How often the compactor runs the hour level again, between sweeps, for a quiet table (`60000`, T-627). A quiet table is one whose files in the current or previous hour include one under `SMOLQUERY_COMPACT_FRESH_BELOW_BYTES`: it seals on age, a file per seal, and without this a dozen tiny files pile up in the current hour between sweeps. Only those tables are listed and planned on the tick. `0` turns it off |
| `SMOLQUERY_COMPACT_FRESH_BELOW_BYTES` | The file size under which a recent file makes its table quiet for the fresh tick (`4194304`, 4 MiB) |
| `SMOLQUERY_S3_BUCKET` | Puts the sealed tier on an S3-compatible store. It points the `store:` of both the storage service and the query service at `Segments.Store.S3` |
| `SMOLQUERY_S3_ACCESS_KEY_ID` / `SMOLQUERY_S3_SECRET_ACCESS_KEY` | Static S3 credentials. Set both, or neither. With both unset, the store uses the AWS (Amazon Web Services) [credential chain](#s3-credentials) instead. Startup rejects one without the other |
| `SMOLQUERY_S3_ENDPOINT` | The S3-compatible endpoint. Unset targets AWS S3 |
| `SMOLQUERY_S3_REGION` | The S3 region (`us-east-1`) |
| `SMOLQUERY_S3_URL_STYLE` | `path` or `vhost` (`path` when an endpoint is set) |
| `SMOLQUERY_S3_STAGING_DIR` | The local scratch directory for segments before upload (`<data dir>/sealed-staging`) |
| `SMOLQUERY_FEDERATION_LOCAL_ROOTS` | The local directories a `kind: ducklake` connection's `data_path` may lie under, comma-separated (none, T-650). A smolquery deployment's lake stores its data path as `<data dir>/ducklake`, so a second deployment that attaches it sets this to that path (`/data/ducklake` in the image) and reads the lake's files from their absolute `s3://` locations through its own `SMOLQUERY_S3_*` secret. The connection's `s3_*` fields are scoped to the data path, so a local data path refuses them. `s3://` data paths need no root. Set the writer's path exactly: `/` is refused, since it would allow every path. The reader sees the writer's sealed files only, so it trails the writer by its seal interval |

### Engine and the write path

The build packages DuckDB 2.0.1 through ADBC (Arrow Database Connectivity)
0.12.1. Every database process uses that same driver version. The build target
selects the compile-time asset, one of DuckDB's `duckdb-shared-libs-*.tar.gz`
release archives. macOS uses the universal asset. Linux GNU uses the matching
`arm64` or `amd64` asset.

An unsupported target falls back to ADBC's own driver matrix, so Mix tasks
still run there. On such a target, the engine refuses to start until the pinned
version's driver exists.

| variable | effect (default) |
|---|---|
| `SMOLQUERY_MEMORY_LIMIT` | The per-engine DuckDB memory limit (`2GB`). The storage merge engine resolves its own limit instead — see `SMOLQUERY_STORAGE_MEMORY_LIMIT` |
| `SMOLQUERY_ENGINE_THREADS` | The DuckDB threads for one standalone engine (default: the deployment host's scheduler count). The write pool also divides this number |
| `SMOLQUERY_ALLOCATOR_BACKGROUND_THREADS` | Whether DuckDB's allocator runs jemalloc's background thread (`true`, T-452). Without it DuckDB keeps the pages an encode or a merge freed — a buffer node settled 1.1–1.5 GiB above its start after a burst of encodes that `duckdb_memory()` never saw — and the container's anon memory climbs until the kill. The flag is one per OS process, not per DuckDB instance, and libduckdb re-applies each instance's own value on open and forces it off on every instance close — so every instance opens with the node's value (`Smolquery.DuckDB`) and `Smolquery.Allocator` re-asserts it every second from an instance of its own. One background thread; `false` turns both off. A build without jemalloc (the macOS universal binary) ignores it |
| `SMOLQUERY_MAX_RESULT_ROWS` | The ceiling on rows that `Engine.query/3` converts to Elixir terms (`100000`, or `infinity`) |
| `SMOLQUERY_EXTENSION_DIRECTORY` | Where DuckDB finds and installs its extensions (PL-50). The image sets it to `/app/duckdb-extensions`, which ships `httpfs`, `json`, `ducklake`, `aws`, and `postgres` pre-installed. Unset, DuckDB uses `$HOME/.duckdb/extensions` — under `/data` in the image, an `emptyDir` that a pod roll wipes, so the first query after a roll used to download the `aws` extension (429 ms on prod) |
| `SMOLQUERY_EXTENSION_CHECK` | How often DuckDB checks the signature of an extension's file for a query's engine (T-775). `every_load`, the default, checks every file for every engine, about 1 s of CPU for the five extensions of a node with S3, an IAM role and Postgres metadata. `once` checks each file for the first engine after the node starts, and later engines load it again only while the file is unchanged. An engine has its check on before any SQL of a user or of the bootstrap runs, in both modes. `once` needs `SMOLQUERY_EXTENSION_DIRECTORY`, and the user the node runs as must neither own nor be able to write the files or any folder above them, as in the image; otherwise the node behaves as with `every_load`. `smolquery_engine_extension_loads_total{check}` says which it was: `full` or `once` |
| `SMOLQUERY_SPILL_DIR` | The root for per-instance DuckDB spill directories (`.tmp`, relative to the working directory). Use node-local storage. It is intentionally separate from `SMOLQUERY_DATA_DIR` |
| `SMOLQUERY_DUCKDB_LOG` | DuckDB's own log on storage engines from boot, drained into the application log every 5 s, at most 1,000 rows a drain (T-599). A comma-separated list of `role:Type`, role one of `catalog`, `merge` or `compact`, e.g. `catalog:QueryLog,compact:QueryLog`. Unset, nothing is logged. `HTTP` is logged only when named, and only its method, URL without query string, range, status and duration; a `CREATE SECRET` statement is logged as `CREATE SECRET <redacted>`. At runtime, from a remote console: `Smolquery.Engine.log(engine, ["QueryLog"], for: minutes)`. |
| `SMOLQUERY_MAX_TEMP_DIRECTORY_SIZE` | The per-instance spill limit, for example `10GiB`. DuckDB otherwise permits up to 90% of free space per instance. The limit multiplies: `N` concurrent instances may spill `N ×` this value. It is not a disk budget |
| `SMOLQUERY_GIT_SHA` | The git commit this build came from, shown beside the version on the cluster page (T-465). The image build sets it from the `GIT_SHA` build argument; unset, the page shows the version alone. |
| `SMOLQUERY_FLUSH_INTERVAL_MS` | The group-commit cadence (`1000`). It is thus the ack-latency bound. Packed columns, which are remote write with `SMOLQUERY_VICTORIAMETRICS_COLUMNAR=true`, are acked from the commit log and do not wait for it, on a node without replicas (`SMOLQUERY_BUFFER_REPLICATION`) and without a shared hot store. There it is how long rows stay in the log before they become a micro-segment |
| `SMOLQUERY_COMMIT_SIBLINGS` | The in-flight insert count at which the full interval applies (`5`, Postgres's `commit_siblings`). A window that opens below this count closes after `SMOLQUERY_FLUSH_IDLE_INTERVAL_MS` instead. The wait only buys batching when other writers are active. `0` turns the short window off |
| `SMOLQUERY_FLUSH_IDLE_INTERVAL_MS` | The group-commit window below `SMOLQUERY_COMMIT_SIBLINGS` (`5`). The value is a few ms rather than zero, so the simultaneous first inserts of a burst still share one commit. For packed columns, which are remote write with `SMOLQUERY_VICTORIAMETRICS_COLUMNAR=true`, it is how long a commit waits for the callers that the one before it answered |
| `SMOLQUERY_FLUSH_MAX_BYTES` | The other flush trigger (`2000000`): accumulated wire bytes that force a group commit before the interval elapses. Whichever trigger fires first ends the commit. A batch size and arrival rate that reach this cap sooner than `SMOLQUERY_FLUSH_INTERVAL_MS` make the interval decorative. Raise the cap to let the cadence govern, at the cost of resident bytes per table |
| `SMOLQUERY_MAX_BUFFERED_BYTES` | The admission ceiling on one table's accumulator (`64000000`). Past it, the buffer refuses a write with `buffer_full`. Keep the value above `SMOLQUERY_FLUSH_MAX_BYTES` with a clear margin; the accumulator overshoots the flush trigger by up to one batch. A pair that is not strictly greater logs a warning at the buffer boot. The row-side pair (`flush_max_rows`/`max_buffered_rows`) gets the same check. Set it alike on every node: with `SMOLQUERY_VICTORIAMETRICS_COLUMNAR=true` the VictoriaMetrics edge also reads it, to refuse for good a remote write block whose labels no buffer could take |
| `SMOLQUERY_BACKLOG_MAX_ENTRIES` | The unsealed micro-segments a buffer node holds before it refuses commits (T-457). The refusal is a 429 with `retry-after: 5` naming the table and the depth, before the batch reaches the buffer; sealing keeps draining, and replicated shipments are never refused. Unset, the ceiling is the container's cgroup memory limit over twice the boot cost of an entry (about 15 KB), floored at `4096`, so a node can always adopt what it holds after a restart. Without a cgroup limit it is `200000`. The boot log's `buffer shape:` line shows the resolved value, and `smolquery_buffer_unsealed_entries_limit` publishes it |
| `SMOLQUERY_BACKLOG_MAX_BYTES` | The same valve on the unsealed micro-segments' bytes (unset: not gated). Entries drive the boot peak, so entries are the ceiling that derives; bytes are for a node whose hot-tier disk is the tighter bound |
| `SMOLQUERY_BUFFER_FULLSWEEP_AFTER` | The `fullsweep_after` spawn option of every `TableBuffer` and its committer (`0`, T-330). Both processes take a whole payload onto their heap per group commit. The garbage lands on the old heap, and only a fullsweep collects an old heap, so OTP's default of 65,535 keeps every payload the process ever handled resident. A loaded buffer pod measured 1,892 MB of process heaps against a live set of 0.0 MB, and the tier was OOM-killed holding that garbage. `0` makes every collection a fullsweep. Its cost is proportional to the live set, which is what makes `0` affordable here. Raise it only to trade resident bytes for collection work; a value near OTP's default restores the leak |
| `SMOLQUERY_SEAL_MAX_BYTES` | The byte trigger that makes a table's unsealed tail sealable (`67108864`). It also sizes the claim's byte valve, through `SMOLQUERY_CLAIM_VALVE_FACTOR` |
| `SMOLQUERY_SEAL_MAX_FILES` | The micro-segment-count trigger (`64`). It likewise sizes the claim's count valve |
| `SMOLQUERY_SEAL_MAX_AGE_MS` | The age trigger (`60000`): a table seals its tail this long after the oldest unsealed micro-segment, however small the tail is. It is thus the sealing latency floor of a quiet table |
| `SMOLQUERY_SEAL_RETRY_MS` | How often the buffer repeats a seal signal until the claim retires (`30000`). Signalling is level-triggered, so this value is the recovery time of every shed or lost signal |
| `SMOLQUERY_BATCH_ID_KEEP_MS` | How long the buffer remembers the id of a request, so that a repeat is answered with the first ack and stored once. It counts from the commit of the micro-segment. Unset (the default), an id is remembered as long as its micro-segment stays in the hot tier: until the seal, at most `SMOLQUERY_SEAL_MAX_AGE_MS` on a table whose sealing keeps up, plus `retire_grace_ms` (`600000`). An id takes about 150 bytes, so 5,000 requests a second hold about 500 MB. A shorter time costs a guarantee: **a request that is repeated later than this is stored twice.** Set it above the longest time over which your clients repeat a request. An id is forgotten at the next maintenance pass, at most 5 s after the time is over |
| `SMOLQUERY_CLAIM_VALVE_FACTOR` | The multiplier from the two seal triggers to the two claim valves (`16`, T-335). One claim freezes at most `SMOLQUERY_SEAL_MAX_BYTES ×` this value in bytes, and `SMOLQUERY_SEAL_MAX_FILES ×` this value in micro-segments — `1 GiB` and `1024` on the defaults. The claim is what the storage tier must merge in one go. Every limit it has to fit inside is a separate setting: the merge engine's memory limit, its spill limit, and its three call budgets. Nothing checks the relationship. A 488-segment claim on a 63-column table exhausted all five in turn, and the partition wedged: a claim's inputs are frozen, so every retry merges the same set. Lower the factor to seal a wide table in smaller pieces. Seal cost measured as roughly `segments^1.21`, so a claim four times smaller costs more than four times less, and the ref's one live claim blocks it for a shorter window. Read the resolved valves off the `buffer shape:` line at boot |
| `SMOLQUERY_ENCODE_CONCURRENCY` | How many of a table's Parquet encodes run at once (default: the node's scheduler count). A container held to one core thus encodes serially; that is what one core means. The manifest append, the replication round, and the replies stay serialized in the Committer regardless. The scheduler count follows cpusets, not CFS (Completely Fair Scheduler) quotas. Where quotas are the fence, set this value and the pool size explicitly |
| `SMOLQUERY_MAX_LIVE_CLAIMS` | How many seal claims one table ref may hold open at once (`1`, T-339). At `1` a ref seals serially: the next claim forms only after the previous one retires, so one slow merge is the whole ref's seal throughput. Above `1`, the buffer keeps freezing valve-sized claims from the unclaimed tail while earlier claims merge. One ref's backlog can then occupy that many storage seal slots in parallel, and the unsealed tail drains toward zero instead of growing behind one merge. Sealed segments may land out of input order within the ref; every manifest consumer is per-entry, so nothing reads that order. Size it with `SMOLQUERY_MAX_CONCURRENT_SEALS` and the merge engine's memory limit, which concurrent merges share. Read the resolved value off the `buffer shape:` line at boot |
| `SMOLQUERY_WRITE_POOL_SIZE` | How many DuckDB instances the flush write pool runs (default: the node's scheduler count, capped at `32`). Valid values are `1..32`; the boot refuses anything else. The pool selects a member per segment, not per table. A table has one committer, so a hash on the table would send every flush to one connection. Each member gets the thread count of `Smolquery.Engine` divided by the pool size (floor one). Each member inherits the engine's memory limit whole. The two variables below size a member explicitly. With no explicit engine thread count, both the engine and the pool resolve `System.schedulers_online()` at boot on the deployment host, not on the release builder. The host-derived count means the *declared* DuckDB write memory scales with it — see `SMOLQUERY_WRITE_ENGINE_MEMORY_LIMIT`. Read the resolved numbers off the `buffer shape:` line at boot |
| `SMOLQUERY_WRITE_ENGINE_THREADS` | The DuckDB threads for one write-pool member. It replaces the division. The division describes a budget only while the pool is smaller than the thread count. Past that point, the result sits at its floor of one. An operator who wants a different shape states the number |
| `SMOLQUERY_WRITE_ENGINE_MEMORY_LIMIT` | The DuckDB memory limit for one write-pool member, for example `512MB`. Unset, every member inherits `SMOLQUERY_MEMORY_LIMIT` whole. The node's declared DuckDB write budget is then `write_pool_size ×` that value. A size string has its own grammar; nothing divides it for you |
| `SMOLQUERY_READ_ENGINE_THREADS` | The DuckDB threads for the private engine of one query job (T-279). It is the read-side counterpart of `SMOLQUERY_WRITE_ENGINE_THREADS`. Unset, each job engine takes DuckDB's own core detection; a cgroup-limited container can misreport that. A sealed-tier scan overlaps its `httpfs` range requests per thread. This value is thus also the request-concurrency ceiling of the scan. Jobs in flight multiply it, up to `max_concurrent_jobs`. With `SMOLQUERY_QUERY_FILE_CACHE_DIR` set, a cold read also splits into up to 8 block requests, so the ceiling is this value times 8 |
| `SMOLQUERY_JOB_MEMORY_LIMIT` | The DuckDB memory limit for the private engine of one query job (`1GB`, T-631), for example `4GB`. It bounds the scan only; the result frame lives outside it, bounded by `result_max_rows`. Jobs in flight multiply it, up to `max_concurrent_jobs`. A scatter worker engine takes it whole unless `SMOLQUERY_DISTRIBUTED_WORKER_MEMORY_LIMIT` is set. The boot refuses a value that is not a number and an optional unit, such as an empty one. DuckDB checks the unit itself: a unit it refuses fails every job engine as it starts, so every query fails |
| `SMOLQUERY_WARM_ENGINES` | How many job engines the query service keeps bootstrapped ahead of demand (`2`, PL-50). A job engine's bootstrap — three extension loads and the catalog `ATTACH` — measured ~650 ms per query on prod; a warm engine takes it off the request path. `0` starts every engine cold. Each warm engine holds one catalog connection and DuckDB's baseline memory while it waits; it is recycled after 5 minutes and probed by the pool when built and on every 30 s tick, so a stale connection is replaced off the request path (T-548). Read `smolquery_query_engines_total{source}` to see the warm/cold split, and `smolquery_query_engine_microseconds_total{source}` over it for the mean acquire per source; that series had no label before T-548, so a dashboard on the bare name must add one |
| `SMOLQUERY_DIRTY_IO_SCHEDULERS` | How many dirty I/O schedulers the node's BEAM starts (T-723), a whole number from 1 to 1024; `32` by default, where the BEAM's own default is 10. Every DuckDB call waits on one: a query reading its result, a compaction describing its files on several connections at once (a fifth of these, at least 4 and at most 8). A shard describes on its own connection (T-759). An idle one is a sleeping thread. Set only for the running node; `rpc` and `remote` keep the default |
| `SMOLQUERY_QUERY_FILE_CACHE_DIR` | A local directory where every job and shard engine on the node caches the byte ranges it reads from the sealed tier (T-626). Unset (the default), there is no cache. Set, each engine loads the `cache_httpfs` extension, so a query reading files the previous query read finds them on local disk instead of in S3. The hot tier is never cached. Put it on a volume of its own, sized above `SMOLQUERY_QUERY_FILE_CACHE_MAX_BYTES` |
| `SMOLQUERY_QUERY_FILE_CACHE_MAX_BYTES` | The cap on that directory (`2147483648`, 2 GiB). Every 30 s the node deletes the oldest cached blocks until the directory is under 90% of the cap. `smolquery_query_file_cache_bytes` reports its size |
| `SMOLQUERY_QUERY_FILE_CACHE_BYPASS_BYTES` | A job whose live sealed files the cache has never read add up to more than this many bytes skips the cache and reads the object store directly (`536870912`, 512 MiB, T-629). Filling the cache makes a cold scan wait on writing every block to local disk; on the sandbox that made a 1.26 GB scan 41 s instead of 15.5 s. A scattered query applies it per shard, to the files each shard reads, against its own node's cache (T-630). A job's `fileCache` option overrides it |
| `SMOLQUERY_WARM_PROBE` | The statement the pool vouches for a warm engine with, when its build finishes and on every 30 s tick (T-548). A warm engine that fails it is stopped and replaced; the checkout itself does no I/O. Unset, it is `SELECT id FROM ducklake_current_snapshot(...)` — the same read the planner opens every job with, one row — when the catalog configuration names a lake, and `SELECT 1` otherwise. A deployment sets it to compare a cheap probe against the lake read without a release: `smolquery_query_engine_probe_microseconds_total{outcome}` divided by `smolquery_query_engine_probes_total{outcome}` is the mean probe, and `smolquery_query_engine_microseconds_total{source}` over `smolquery_query_engines_total{source}` the mean acquire the job still pays |
| `SMOLQUERY_HOT_PIN_MAX_AGE_MS` | How long a pinned read may live (`300000`, PL-58 layer 8). A Postgres wire `REPEATABLE READ` block pins its hot tier; a micro-segment it pinned is reaped `retire_grace_ms` after its seal, and a read past that point could come back short. A block older than this answers `72000` on its next statement. The value must sit below the buffer's `retire_grace_ms` (`600000`) by more than the cluster's clock skew |
| `SMOLQUERY_TOP_N_PROBE_ROWS` | The hot-row budget of the Top-N bound's second probe round (`1000000`, T-400). An `ORDER BY col LIMIT n` query over one table probes the newest micro-segments for the n-th value of `col` and reads only the entries that can reach it. Round 1 probes the newest entries whose rows cover `n`; round 2, when round 1 found fewer than `n` matching rows, probes the newest entries whose rows cover this many. `0` turns the bound off: every unclaimed micro-segment is read, as before |
| `SMOLQUERY_QUERY_READ_BYTES` | Whether every query measures what it fetched over HTTP (`true`) (T-706). Each shard's engine, and the job engine on the single-engine path, turns DuckDB's `HTTP` request log on in memory for the scan and sums the responses after it; the sum is the shard span's `read_bytes`, the job's `scatter.readBytes` and `statistics.bytesRead`, beside the plan-derived `bytesScanned`. Measured at no visible cost: a scan with the log on ran at the speed of one without, and reading the log back took 2 ms for two hundred requests where a shard makes tens. `false` leaves `bytesRead` null |
| `SMOLQUERY_QUERY_BYTES_ACCOUNTING` | Which number a query is accounted for by, `statistics.bytesAccounted` and the query page's headline (`plan`) (T-706). `plan` is the catalog's answer, the referenced columns of the files the planner keeps: deterministic, the same whatever the cache held, what BigQuery bills. `measured` is what the engine fetched over HTTP, which sees row groups skipped inside a file and footers read, but not a file-cache hit. Both are always reported; a job that measured nothing is accounted by plan |
| `SMOLQUERY_DISTRIBUTED_QUERY` | Whether a decomposable aggregate query scatters its file list across several DuckDB instances (`true`, PL-49). Set `false` as the kill switch. A job's own `"distributed"` option overrides it per query, and the web editor's Distribute toggle sends that option. A query that does not decompose, or any distributed failure, runs the normal single-engine path. The workers are the query service's group members. One query node with no burst runners never scatters, whatever a job asks, and the editor hides the toggle there. Runners from the `local` backend share the node's machine, so they do not count (T-769) |
| `SMOLQUERY_DISTRIBUTED_MIN_FILES` | The smallest shardable file count a query scatters over (`8`). Under it, the fixed costs — one engine start per worker, one partial transfer per shard — outweigh the scan (PL-48). File count is not the only gate: a bare `SELECT count(*) FROM t` never scatters at any size, since the footers answer it without a scan (T-448) |
| `SMOLQUERY_DISTRIBUTED_VALUE_LIST_MAX_ROWS` | The most rows a plan may read and still scatter an aggregate that ships values, not numbers (`50000000`, PL-68): `uniq`, `uniqExact`, `count(DISTINCT x)`, `argMax`, `argMin`, `groupArray`, `groupUniqArray`, `quantile`. Such a split is exact, and its partials are as large as the data is distinct, so the plan's row count is the bound known before it runs. Over it, or when the plan has no sizes, the query runs on one engine |
| `SMOLQUERY_DISTRIBUTED_ROW_PARTIAL_MAX_ROWS` | The largest `LIMIT n` a sampled subquery may have and still scatter (`10000000`, T-540): `SELECT agg FROM (SELECT cols FROM t WHERE ... LIMIT n)`, as a CTE or in FROM, which is how HyperDX fills its filters sidebar. Each shard answers its own `LIMIT n` and ships those rows, so `n` times the worker count is the most the coordinator reads. Over it, the statement runs on one engine |
| `SMOLQUERY_DISTRIBUTED_WORKER_MEMORY_LIMIT` | The DuckDB memory limit for one worker engine (default: `SMOLQUERY_JOB_MEMORY_LIMIT`, whole). A scattered query's declared budget is the worker count `×` this, on top of the job engine's own limit. A size string has its own grammar; nothing divides it for you. A burst runner does not take it: it sizes its own, see `SMOLQUERY_BURST_RUNNER_MEMORY_LIMIT` |
| `SMOLQUERY_DISTRIBUTED_WORKER_THREADS` | The DuckDB threads for one worker engine (default: `SMOLQUERY_READ_ENGINE_THREADS`). A burst runner does not take it, see `SMOLQUERY_BURST_RUNNER_THREADS` |
| `SMOLQUERY_WRITE_PARTITIONS` | How many buffer identities the writes of one table spread over (`1`). It thus sets how many nodes ingest and seal the table. This is the deployment-wide *default*. A table's own count in catalog metadata can raise it online, per table, via `PATCH {"partitions": N}` (T-304). The effective count is the maximum of the two. Reader and writer defaults must match; set the value identically on ingest and query roles. **Lower it only with the fleet at rest.** A table without its own catalog count has no floor but this default. A decrease under load strands that table's hot rows in partitions that readers no longer expand |
| `SMOLQUERY_HOT_SERVER_PORT` | The port `HotServer` binds to serve micro-segments over `httpfs` (`4001`), on every node. Peers derive each other's hot-tier URLs from the node name plus this port |
| `SMOLQUERY_HOT_SERVER_IP` | The `HotServer` bind address (`127.0.0.1` single-node, `0.0.0.0` once clustered) |
| `SMOLQUERY_BUFFER_BASE_URL` | Where the sealer and the query planner reach the hot tier on a single node (`http://127.0.0.1:4001`) |

### Clustering

| variable | effect (default) |
|---|---|
| `CATALOG_DATABASE_URL` | The Postgres URL, for example `postgres://user:pass@host/db`. This is what makes a cluster. It tiers the DuckLake catalog onto Postgres; DuckDB loads the `postgres` extension alongside `ducklake`. It also enables node discovery through that same database (`Smolquery.Cluster`, over `libcluster_postgres`). One node is not a cluster, so a single-node deployment leaves it unset. `SMOLQUERY_CATALOG` overrides just the catalog side, for example to point it at a different database than discovery uses |
| `SMOLQUERY_BUFFER_NODES` | The buffer fleet that this deployment expects: at most 256 comma-separated `name@host` node names. The names stay bounded strings during release configuration. They become node atoms only when the expected-nodes keeper consumes the fleet. Unrelated roles thus do not create atoms from this setting. An empty value seeds nothing; the keeper keeps polling, the same as unset. A reader fails a query when one of these nodes cannot answer. It does not count that node's unsealed rows as zero. `:pg` membership drops a crashed node exactly the way it drops a drained one. Only the expected set can tell them apart. To scale down: drain, stop, *then* remove the node from the expected set. Unset (single-node, dev), the live ring is the whole set; nothing changes. With replication on, up to `replication_factor - 1` of these nodes may be absent while reads still answer completely (T-97). Under clustering (`CATALOG_DATABASE_URL`), this list only *seeds* a Postgres-backed row on the first boot (T-109). After that, the live set is the row. Every node reads a change within ~1 s. A CAS (compare-and-swap) write can change the row at runtime (`Smolquery.BufferService.ExpectedNodes.resize/3`) with no redeploy. A later edit of this variable has no effect on an already-seeded deployment |
| `SMOLQUERY_BUFFER_REPLICATION` | The replication factor for the hot tier's unsealed tail (T-96). Set `N >= 2` to enable `Replicator.SegmentShipping`; a value below `2` fails the boot. Every group commit is on `N` disks before its ack. A ring smaller than `N` refuses writes. Readers tolerate `N - 1` absent buffer nodes. Set it on every role: buffer nodes ship, query nodes size read tolerance from it. Unset means single-copy (`Replicator.None`). An increase on a fleet with data has a caveat. Read tolerance comes from this setting, not from actual copy counts. Nothing backfills segments committed before the change. Until that pre-existing unsealed tail seals, a rollout that takes a node down can silently drop it from reads. **Force-seal first** (drain each node, or wait out `seal_max_age_ms`) before rolling restarts under the new factor |
| `SMOLQUERY_BUFFER_REPLICAS` | On Kubernetes, the replica count of the buffer StatefulSet. `rel/env.sh.eex` expands it into `SMOLQUERY_BUFFER_NODES` with pod-DNS (Domain Name System) naming (`SMOLQUERY_BUFFER_STATEFULSET`, default `smolquery-buffer`). The expected fleet thus carries no hardcoded namespace; scaling is one number. The release ignores it if `SMOLQUERY_BUFFER_NODES` is set explicitly |
| `GEN_RPC_PORT` | The inter-node transport port (`5369`) |
| `GEN_RPC_BULK_CHANNELS` | How many `:bulk` gen_rpc connections a node opens to each peer (`4`). A table hashes to one connection, so its writes and replica shipments stay in order. More connections let more tables write to one node at once |
| `GEN_RPC_SCATTER_CHANNELS` | How many `{:scatter, _}` gen_rpc connections a node opens to each peer for distributed-query partials (`4`). A job hashes to one connection; concurrent jobs spread over the pool |
| `GEN_RPC_TLS` | `true` switches buffer/query inter-node traffic to mutual TLS (Transport Layer Security) (`false`). Verification is chain-only against the cluster CA (certificate authority); the emqx gen_rpc fork does no hostname or CN (common name) check. The CA is thus the trust boundary. Certificate files are per node (`GEN_RPC_TLS_DIR`, default `/etc/smolquery/gen-rpc-tls`; `POD_NAME` names the file). Any CA-signed certificate authenticates to any peer. A leaked node certificate thus means a rotation of the CA, not just of that node |
| `GEN_RPC_SSL_PORT` | The gen_rpc TLS port (`5870`) |
| `SMOLQUERY_PEER_TCP_USER_TIMEOUT_MS` | How long a socket to a peer node may go without an acknowledgement before the kernel closes it (`15000`): sent data in flight, or keepalive probes on an idle socket. Applies to `HotClient`'s manifest reads (T-614). Linux only |
| `SMOLQUERY_PEER_TCP_KEEPALIVE_IDLE_S` | How long a socket to a peer node may sit idle before the kernel starts keepalive probes (`5`, at most `32767`). Probes repeat every 5 s; `SMOLQUERY_PEER_TCP_USER_TIMEOUT_MS`, not a probe count, decides when an unanswered idle socket closes. Linux only for the timers; elsewhere keepalive uses the OS defaults |
| `DIST_TLS` | `true` runs Erlang distribution (cluster membership only) over TLS with the same certificates (`false`). Set it in `rel/env.sh.eex`, not `config/runtime.exs`. Distribution starts before the release's Elixir config does |
| `POD_NAME` / `POD_NAMESPACE` | When set (a Kubernetes Downward API convention), `rel/env.sh.eex` derives `RELEASE_NODE` from the pod's stable headless-service DNS name. That is the same name a peer needs to reach this node |
| `HEADLESS_SERVICE` | The headless-service name in that derived node name (`smolquery-headless`) |
| `RELEASE_NODE_HOST` | Overrides the derived host part of `RELEASE_NODE` outright (non-StatefulSet deployments) |

The checked-in Kind overlays set `GEN_RPC_TLS=false` and `DIST_TLS=false`. They
still mount per-node development certificates. Operators can thus opt into
mutual TLS: change both values to `true` before you apply the overlay.

### Burst

Burst (PL-77) lets a query fan its sealed scan out to ephemeral runners
leased through a FLAME pool (`Smolquery.Burst`). A runner is this same
release booted by a backend with `FLAME_PARENT` in its environment; it starts
no service, joins no cluster and holds no internal secret. A runner learns
almost everything from the backend's assignment; what it reads from its own
environment is `SMOLQUERY_BURST_MAX_LIFETIME_MS` (which the assignment
sets), `SMOLQUERY_BURST_RUNNER_MEMORY_LIMIT` and
`SMOLQUERY_BURST_RUNNER_THREADS` (which on Lambda the function's
environment sets). Every other row is read on the node that leases.

| variable | effect (default) |
|---|---|
| `SMOLQUERY_BURST_BACKEND` | Names the backend and switches the pool on (unset: this node leases no runners). `local` runs runners inside this VM (`FLAME.LocalBackend`), for development and tests, and does nothing on one query node: its runners share that machine, so a job never scatters there (T-769), and exercising it takes two clustered nodes; `lambda` leases one AWS Lambda invocation per runner (`Smolquery.Burst.LambdaBackend`), see docs/deployment.md |
| `SMOLQUERY_BURST_LAMBDA_FUNCTION` | With the `lambda` backend: the function's name. Required |
| `SMOLQUERY_BURST_LAMBDA_REGION` | With the `lambda` backend: the function's region. Required |
| `SMOLQUERY_BURST_MAX_LIFETIME_MS` | How long a runner lives before it stops itself (`840000`, 14 minutes; at most what a timer takes, 4294967295), under the host's own cap (15 minutes on Lambda), so a runner ends with an orderly shutdown instead of the host's mid-scan kill and timed-out invocation; a shard on it fails as unreachable, which the scatter retries on a peer. The parent passes it in the runner's assignment; on a runner it is read from the environment |
| `SMOLQUERY_BURST_RUNNER_MEMORY_LIMIT` | On a runner: its engine's DuckDB `memory_limit`, a size such as `7GB`, in place of the coordinator's worker limit (unset: three quarters of the host's memory, read from `AWS_LAMBDA_FUNCTION_MEMORY_SIZE` on Lambda, else the smaller of the cgroup limit and `MemTotal`; the coordinator's limit only when the host reports nothing). The rest is for the BEAM, DuckDB's untracked buffers and the partial. A runner's host is its own, so the coordinator's `SMOLQUERY_DISTRIBUTED_WORKER_MEMORY_LIMIT` says nothing about it (T-695). Set in the runner's environment: on Lambda, the function's environment variables |
| `SMOLQUERY_BURST_RUNNER_THREADS` | On a runner: its engine's DuckDB `threads` (unset: the runner VM's online schedulers), in place of the coordinator's `SMOLQUERY_DISTRIBUTED_WORKER_THREADS`. Set in the runner's environment, as above |
| `SMOLQUERY_DIST_PORT` | Pins the Erlang distribution listener to one port (unset: an ephemeral one, found through epmd), so a burst runner outside the pod network can be let in on it. `rel/env.sh.eex` applies it to `start` and `daemon` only; `bin/smolquery rpc` and `remote` in the same pod keep an ephemeral port |
| `SMOLQUERY_BURST_MAX` | The most runners this node holds at once (`64`). Per node, not per deployment |
| `SMOLQUERY_BURST_BOOT_TIMEOUT_MS` | How long a lease waits for a runner to boot and connect (`120000`) |
| `SMOLQUERY_BURST_IDLE_SHUTDOWN_MS` | How long an idle runner stays leased before it shuts down (`15000`). This is the cost lever: a runner's work is seconds per lease and the idle window is the rest of the bill |
| `SMOLQUERY_BURST_CALL_TIMEOUT_MS` | How long a call on a runner may run before it fails with a timeout the caller can catch (`600000`). Keep it below the runner's own lifetime cap (15 minutes on Lambda): when the host kills a runner first, the pool kills the caller outright instead |
| `SMOLQUERY_BURST_DEFAULT` | What a job that names no `burst` option asks for: `auto` (the default) bursts when the policy says so, `off` keeps every job on its peers unless it asks. A job's own `"burst"` overrides it either way |
| `SMOLQUERY_BURST_MIN_SCAN_BYTES` | The smallest sealed scan, in bytes, that `auto` bursts (`8589934592`, 8 GiB). Under it a query stays on its peers and the job says `burstRefused: under_threshold`. Until T-628 lands this is the table's whole sealed size, not the pruned scan |
| `SMOLQUERY_BURST_TARGET_BYTES` | How many sealed bytes one runner takes under `auto` (`268435456`, 256 MiB): the scan divided by this, rounded up, is the runner count before the caps. A runner reads S3 at about a quarter of a pod's rate; on a 92 GB table 10 runners lost to the peers on every shape and 25 won on every scan shape (T-683), so a table at the threshold asks for 32. Files are dealt round-robin, so a table of few large files yields fewer runner shards than asked, each at least one file, until T-686 |
| `SMOLQUERY_BURST_MAX_PER_JOB` | The most runners one job gets (`64`), whatever it asked. The pool's `SMOLQUERY_BURST_MAX` caps it again per node, and the provider (reserved concurrency on Lambda) is the ceiling outside this code. With the default target an `auto` job over 16 GiB asks for the whole default pool, so a node that runs such jobs concurrently raises `SMOLQUERY_BURST_MAX` or lowers this |
| `SMOLQUERY_BURST_WAIT_MS` | How long a shard waits for a runner to be checked out, booted if the pool has room (`10000`). Its own clock, not the job deadline: a shard that waited the whole deadline would have no budget left to run. A lease past it fails the shard, which is retried on a peer |
| `SMOLQUERY_BURST_RETRY_FLOOR_MS` | A runner shard that failed, at the lease or on the runner, is retried once on a peer when at least this much of the job's deadline remains (`5000`); under it the job falls back to one engine. A merge shard that failed, on a runner or on a peer, is retried on a peer under the same floor (T-703); under it the level keeps the shards that answered and the coordinator takes the failed shard's inputs |
| `SMOLQUERY_BURST_MAX_INFLIGHT` | The most runner shards one job has in flight at once (`64`). Every runner reply is held in the coordinator until it is written, so this bounds that memory; runner shards past it start as earlier ones answer |
| `SMOLQUERY_BURST_MERGE_FAN_IN` | The most spilled runner partials one merge shard on a runner takes (`16`), and the unit `SMOLQUERY_BURST_MERGE_PEER_WEIGHT` counts in; `1` disables the tree (T-685). Spilled partials merge on runners in levels before the coordinator's final, each merge shard answering one partial of the same shape, and the coordinator merges what is left. On the 92 GB bench the coordinator's merge over 100 runners' group tables was the whole job on high-cardinality shapes |
| `SMOLQUERY_BURST_MERGE_TARGET_BYTES` | The most bytes of spilled partials one merge shard takes (`134217728`, 128 MiB) (T-700). A merge shard on a 10 GB Lambda re-aggregates at about 65 MB/s, a fifth of the coordinator's rate, so this is about 2 s of merge; the 0.25.4 fan-in of 16 handed a shard 0.9 to 1.3 GB at 25 runners and lost 11 to 18 s per job. A partial that fits a shard with no other stays with the coordinator, and a level runs only when at least two shards form |
| `SMOLQUERY_BURST_MERGE_PEER_WEIGHT` | How many merge groups (of `SMOLQUERY_BURST_MERGE_TARGET_BYTES` each) one query pod takes as a single merge shard before the groups left over go to runners (`4`) (T-701). A pod merges at 200 to 400 MB/s against a 10 GB Lambda's 65, with no lease and no bill, so the peers take the first share of every level, rotated by job across the pods; a peer's merged partial spills through its own node's store above `SMOLQUERY_BURST_SPILL_INLINE_MAX_BYTES` like a runner's. A pod's share stops short where `SMOLQUERY_BURST_MERGE_MAX_FILES` would be crossed (T-702). `0` keeps every merge shard on runners |
| `SMOLQUERY_BURST_MERGE_PARTITIONS` | How many buckets a runner splits a spilled partial into by the hash of its group keys (`16`); `1` keeps every spill whole (T-701). When the buckets exist, a tree level is dealt by bucket: a merge shard takes whole buckets across every runner's partial, so every group it answers is complete, that one level is the merge, and the coordinator's final reads only the shrunk outputs. Buckets pack into shards, largest first, up to `SMOLQUERY_BURST_MERGE_TARGET_BYTES` and `SMOLQUERY_BURST_MERGE_MAX_FILES`; `SMOLQUERY_BURST_MERGE_FAN_IN` does not bound a bucket shard, though `1` still turns every merge level off. A runner splits a small partial into fewer buckets, each at least a quarter of `SMOLQUERY_BURST_SPILL_INLINE_MAX_BYTES`, so a 5 MB partial does not become sixteen objects. Queries without group keys spill whole |
| `SMOLQUERY_BURST_MERGE_MAX_FILES` | The most input files one merge shard takes (`256`) (T-702). A bucket merge shard reads one file per runner per bucket, and a query pod opens a file in about 8 ms however small: on the 0.26.0 bench at 250 runners three pod shards took every bucket, the slowest read 800 files for 152 MB in 7.6 s, and the level took 9 to 11 s where the scan took 3. Buckets pack into a shard under this as under `SMOLQUERY_BURST_MERGE_TARGET_BYTES`, one over it alone, and a pod taking its `SMOLQUERY_BURST_MERGE_PEER_WEIGHT` share passes over a group that would take its shard past it, which the next pod may take and which otherwise goes to a runner; so at 250 runners every bucket is its own shard and the level runs as wide as the buckets. A whole spilled partial counts as one file, so a by-count shard meets this only when `SMOLQUERY_BURST_MERGE_FAN_IN` times the peer weight is over it, which the defaults are not |
| `SMOLQUERY_BURST_MERGE_MIN_BYTES` | The fewest bytes of spilled partials the tree merge runs over (`536870912`, 512 MiB); under it the coordinator merges them itself, faster than a lease (T-700). A second level runs only when the first at least halved the spilled bytes; set this high to keep every merge on the coordinator while keeping `SMOLQUERY_BURST_MERGE_FAN_IN` |
| `SMOLQUERY_BURST_SPILL_INLINE_MAX_BYTES` | The largest runner partial that travels back as bytes over the runner's distribution connection (`4194304`, 4 MiB). A larger one is written by the runner to the sealed store under the spill prefix and returned as a location the merge reads directly, so a thousand wide partials never sit in the coordinator at once. `0` spills every runner partial |
| `SMOLQUERY_BURST_SPILL_PREFIX` | The key prefix in the sealed bucket where runner partials spill (`burst-partials`), as `<prefix>/<job id>/<shard>.parquet`. Slashes around it are trimmed; an empty prefix or a dot segment is refused at boot. The runner's role needs `PutObject` under it and the node's `DeleteObject`; the coordinator deletes a job's partials after the merge, and a one-day lifecycle rule on the prefix is the backstop for a job that died between the two |

### Diagnostics

| variable | effect (default) |
|---|---|
| `OTEL_EXPORTER_OTLP_ENDPOINT` / `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | Where traces go, over OTLP (unset: no traces are made). Naming either, with `OTEL_TRACES_EXPORTER` not `none`, switches `Smolquery.Tracing` on: one span per request on the API, the ClickHouse edge and the VictoriaMetrics edge, and one per query job with its phases as children, parented to the request that submitted it. The OpenTelemetry SDK reads the endpoint itself and appends `/v1/traces` to the first form, as it reads the rest of its `OTEL_*` family: `OTEL_EXPORTER_OTLP_PROTOCOL` (`http/protobuf`; `grpc` works too), `OTEL_EXPORTER_OTLP_HEADERS`, `OTEL_TRACES_SAMPLER` and `OTEL_TRACES_SAMPLER_ARG` (`parentbased_always_on`), `OTEL_BSP_*` for the batch processor. An incoming W3C `traceparent` header continues the caller's trace |
| `OTEL_SERVICE_NAME` | The `service.name` on every span (`smolquery`). The resource also carries `smolquery.roles`. Set `OTEL_RESOURCE_ATTRIBUTES` for more |
Memory needs no variable: `Smolquery.MemoryMetrics` runs on every node and publishes the cgroup's charge and its anon/file/slab split, the 60-second peak of that charge, the cgroup limit, the kernel's cumulative `max` and `oom_kill` counters, the resident set and the BEAM's split as `smolquery_memory_*` series on `GET /metrics` (T-451) — see [architecture.md](architecture.md). Sampling is every 250 ms (`config :smolquery, Smolquery.MemoryMetrics, interval_ms: 250`; `enabled: false` turns it off). Scrape it; the peak series is what catches a spike shorter than the scrape interval.

Releases, artifacts, and upgrade procedures live in
[deployment.md](deployment.md).

## Application config

The defaults, as a Mix project sees them:

```elixir
config :smolquery, Smolquery.Engine,
  memory_limit: "2GB",
  extensions: [:httpfs, :json],
  allocator_background_threads: true

config :smolquery, Smolquery.Allocator,
  interval_ms: 1_000

config :smolquery, :data_dir, "priv/data"

config :smolquery, Smolquery.Catalog.DuckLake,
  metadata: "sqlite:priv/data/catalog.sqlite",
  data_path: "priv/data/ducklake"

config :smolquery, Smolquery.BufferService,
  dir: "priv/data/buffer",
  flush_interval_ms: 1_000,
  flush_idle_interval_ms: 5,
  commit_siblings: 5,
  flush_max_rows: 100_000,
  flush_max_bytes: 2_000_000,
  max_buffered_rows: 500_000,
  max_buffered_bytes: 64_000_000,
  write_timeout_ms: 15_000,
  seal_max_bytes: 67_108_864,
  seal_max_files: 64,
  seal_max_age_ms: 60_000,
  seal_retry_ms: 30_000,
  claim_valve_factor: 16,
  retire_grace_ms: 600_000,
  maintenance_interval_ms: 5_000,
  manifest_compact_min_bytes: 1_048_576,
  manifest_compact_ratio: 4,
  backlog_max_entries: nil,
  backlog_max_bytes: nil,
  seal_consumer: {Smolquery.StorageService.Client, []},
  hot_server_ip: {127, 0, 0, 1},
  hot_server_port: 4001,
  epoch_lease_ms: 10_000,
  epoch_refresh_ms: 1_000

config :smolquery, Smolquery.StorageService,
  dir: "priv/data/sealed",
  buffer_base_url: "http://127.0.0.1:4001",
  buffer_timeout_ms: 30_000,
  engine_extensions: [:httpfs],
  compression: :zstd,
  target_segment_bytes: 268_435_456,
  max_concurrent_seals: 2,
  seal_backoff_base_ms: 30_000,
  seal_backoff_max_ms: 600_000,
  gc_interval_ms: 300_000,
  gc_grace_ms: 3_600_000,
  compact_interval_ms: 300_000,
  compact_below_bytes: 33_554_432,
  compact_min_inputs: 2,
  compact_max_bytes: 134_217_728,
  compact_backoff_base_ms: 600_000,
  compact_backoff_max_ms: 14_400_000,
  merge_inputs_per_call: 12,
  merge_copy_timeout_ms: 300_000,
  merge_staging_timeout_ms: 120_000,
  merge_describe_timeout_ms: 120_000,
  retention_interval_ms: 3_600_000,
  snapshot_keep_ms: 86_400_000,
  handoff: {Smolquery.StorageService.Handoff.Seal, []}

config :smolquery, Smolquery.QueryService,
  buffer_base_url: "http://127.0.0.1:4001",
  buffer_timeout_ms: 30_000,
  engine_extensions: [:httpfs],
  max_concurrent_jobs: 8,
  default_timeout_ms: 60_000,
  job_memory_limit: "1GB",
  read_engine_threads: nil,
  result_ttl_ms: 300_000,
  result_max_rows: 10_000
```

You can also pass engine options per instance to
`Smolquery.Engine.start_link/1`. That overrides the application config.
`:threads` is intentionally absent from the defaults above. Unless you
configure it explicitly, each engine resolves it from
`System.schedulers_online()` when the engine starts on the deployment host, not
when the release is built. In a release, `SMOLQUERY_ENGINE_THREADS` sets it
explicitly. That is the control for a container whose CPU quota the scheduler
count does not see.

### The buffer service

`:catalog` is where the buffer confirms a batch's column ids before writing
them (T-439): a `Smolquery.Catalog` handle, DuckLake options, or nothing —
then `SMOLQUERY_CATALOG` / `CATALOG_DATABASE_URL` resolve it as they do for
every other role, and the buffer starts a catalog engine of its own. `:none`
runs the buffer without one, trusting the ids a writer sends; a configuration
that names no metadata database at all runs the same way. Application config
only: `config :smolquery, Smolquery.BufferService, catalog: :none`.

`:catalog_connections` (`4`) is how many connections that catalog engine
carries. Every table's flush confirms its column ids through it and each
connection serialises its callers, so one connection would queue every
table on the node behind every other's check; a table takes the slot its
ref hashes to. The connections share one DuckDB instance and one attached
lake, so the cost is a connection, not an engine. Application config only.

`:dir` is the buffer's root. Micro-segments go to a `Store.Local` beneath
`segments/`. Manifest logs go to `manifests/`. They are separate because they
answer to different rules: segments can move to another store, while the log
stays on the node that gave the ack. Point the segments elsewhere with
`store: {Smolquery.Segments.Store.Local, dir: "/mnt/fast/buffer"}`.

`flush_interval_ms` is the ack-latency dial. A batch waits out the remainder of
the current group commit. A lower value thus trades throughput for latency.

That trade only exists when there is something to group. `commit_siblings` and
`flush_idle_interval_ms` make the wait adaptive. A window that opens with fewer
than `commit_siblings` inserts in flight closes after `flush_idle_interval_ms`
instead. A lone writer acks at commit speed rather than at the interval. Real
concurrency keeps the configured cadence.

The interval is only half the trigger. Under load, it is usually not the half
that fires. `flush_max_rows` and `flush_max_bytes` end a commit as soon as the
accumulator reaches either cap.

Consider a deployment whose arrival rate reaches `flush_max_bytes` in less than
`flush_interval_ms`. It runs a cadence it never configured: the interval
becomes decorative, and the byte cap pins the commit size instead. Four
500 kB batches against the 2 MB default is a four-batch commit however long
the interval says to wait.

When you tune the cadence, check which trigger ends the commit:

1. Divide `flush_max_bytes` by the offered bytes per second.
2. Compare the result against `flush_interval_ms`.

How many hot files a table holds, and what that costs a query, is in
[deployment.md](deployment.md#tuning-the-hot-tier).

`ring:` is the static fallback only. With `CATALOG_DATABASE_URL` set, ownership
instead tracks the nodes that are alive and host this instance, via `:pg`
(`Smolquery.Cluster.PgGroup`). The config value only matters again if
clustering is off.

### The storage service

The storage service's own `ring:` is the static fallback for a *second*,
independent ring. This ring decides which storage node seals a table's work,
not which buffer node accumulates it. With clustering on, it likewise tracks
live `:pg` membership. `Smolquery.StorageService.Routing.own?/2` is the gate
that the sealer, the compactor, retention, and GC (garbage collection) check
before they act.

The gate is advisory, not mutual exclusion. During a ring change, two nodes can
transiently both pass it. The catalog re-derives its registration diff inside
every commit retry; that is what keeps a segment from a double registration.
See `Smolquery.StorageService.Routing` for the residual window.

`:dir` is where sealed segments land. `:store` overrides it the same way,
including onto an object store:

```elixir
store: {Smolquery.Segments.Store.S3,
        bucket: "smolquery-sealed",
        access_key_id: "...",
        secret_access_key: "...",
        endpoint: "http://rustfs:9000",
        staging_dir: "/mnt/scratch/sealed-staging"}
```

In a release, configure that through the `SMOLQUERY_S3_*` environment variables
rather than a config snippet. Elixir evaluates `config/config.exs` at *build*
time, so `System.get_env/1` there bakes the builder's credentials (or `nil`)
into the artifact. The env wiring configures the query service's `store:` with
the same values. Every job engine needs those values to read the sealed tier
back.

#### S3 credentials

Leave `:access_key_id` and `:secret_access_key` out to authenticate the sealed
tier through the AWS default **credential chain**: environment, profile, ECS,
EKS Pod Identity, web identity, then EC2 instance metadata. This is how a
deployment runs with no static S3 secrets at all. Some AWS organizations
require that. No IAM (Identity and Access Management) policy can override an
SCP (service control policy) that denies `s3:*` to IAM users. Static keys can
only ever be an IAM user.

Set both keys or neither. One alone is a half-written configuration, not a
chain. `Store.S3.new/1` rejects it at startup.

Both halves of the sealed tier follow the same rule. Elixir signs its own
uploads and listings through `Smolquery.AwsCredentials`. That module resolves
fresh credentials per request, so rotation needs no restart.

DuckDB engines get a `CREATE SECRET ... PROVIDER credential_chain, REFRESH
auto` instead of static keys. They load the `aws` extension that this provider
comes from. `REFRESH auto` keeps the long-lived storage-service engine working
past the expiry of the temporary credentials it started with.

RustFS, MinIO, and other non-AWS stores keep static keys. They have no credential chain
to consult.

`buffer_base_url` is where the sealer reaches `HotServer` to pull manifests and
segment bytes. That is honest for a single node. Clustered, each seal signal
carries the node it came from. The sealer derives that node's URL from the node
name (`buffer_hot_port`). The claimed bytes physically live at the signal's
origin — not at the static config, and not even at the ring's current owner.

`engine_extensions` loads `httpfs` into the sealer's own engine. The merge
cannot work without it. The same engine also authenticates to the sealed tier's
`Store.S3` credentials, when configured, via `CREATE SECRET`
(`Smolquery.EngineSecrets`). A compaction that re-merges existing sealed
segments can thus read them back over `s3://`.

### The query service

The query service runs each query as a job with a private DuckDB engine
(`Smolquery.QueryService.Client.query/3` sync, `submit/3` + `fetch/2` async).
Given `catalog:` options, it starts its own DuckLake engine to plan through.
Given a `%Smolquery.Catalog{}`, it starts none. In that case, `job_bootstrap:`
must carry the `ATTACH` that job engines need, since they attach the lake
themselves.

`buffer_base_url` is where the planner reaches `HotServer` for hot manifests on
a single node. Clustered, the planner ignores it. It fans each table's manifest
fetch out across the fleet instead — see
[fan-out](architecture.md#clustered-fan-out).

`store` takes the same `Store.S3` config as the storage service's when the
sealed tier lives there. Every job's engine needs the matching `CREATE SECRET`
to read it. The query path itself never writes through the store.

The remaining settings:

- `max_concurrent_jobs` refuses rather than queues.
- `default_timeout_ms` bounds every job's runtime.
- `job_memory_limit` is each job engine's DuckDB `memory_limit`
  (`SMOLQUERY_JOB_MEMORY_LIMIT`, T-631).
- `read_engine_threads` is each job engine's DuckDB `threads` (T-279). Unset,
  DuckDB detects cores itself. The count doubles as the scan's `httpfs`
  request-concurrency ceiling.
- `result_ttl_ms` is how long a finished job holds its result frame for an
  async caller.

`result_max_rows` bounds a job's materialized result (T-274). The default is
10,000. That matches the API's `maxResults` ceiling, so every result the
budget admits is pageable in one page.

`job_memory_limit` binds only DuckDB's scan; the result frame lives in Polars
memory outside it. This bound is thus what turns a `SELECT *` over a large
table into a `RESULT_TOO_LARGE` error instead of an OOM. The engine enforces it
as a `LIMIT`, so an over-budget query stops producing rows at the bound.
`:infinity` disables it.
