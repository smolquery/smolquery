import Config

if roles = System.get_env("SMOLQUERY_ROLES") do
  config :smolquery, roles: Smolquery.Roles.parse!(roles)
end

if api_key = System.get_env("SMOLQUERY_API_KEY") do
  config :smolquery, SmolqueryApi, api_key: api_key
end

# T-245: the 429 must fire while the request is still a header. Unset, the
# in-flight limit derives as a quarter of the cgroup memory limit.
if bytes = System.get_env("SMOLQUERY_INSERT_MAX_IN_FLIGHT_BYTES") do
  config :smolquery, SmolqueryApi,
    insert_max_in_flight_bytes:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_INSERT_MAX_IN_FLIGHT_BYTES", bytes)
end

if bytes = System.get_env("SMOLQUERY_INSERT_MAX_NDJSON_BYTES") do
  config :smolquery, SmolqueryApi,
    max_ndjson_bytes:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_INSERT_MAX_NDJSON_BYTES", bytes)
end

if internal_secret = System.get_env("SMOLQUERY_INTERNAL_SECRET") do
  config :smolquery, :internal_secret, internal_secret
end

if credential_key = System.get_env("SMOLQUERY_CREDENTIAL_KEY") do
  config :smolquery, :credential_key, credential_key
end

if api_port = System.get_env("SMOLQUERY_API_PORT") do
  config :smolquery, SmolqueryApi.Endpoint,
    http: [port: Smolquery.RuntimeConfig.port!("SMOLQUERY_API_PORT", api_port)]
end

if api_ip = System.get_env("SMOLQUERY_API_IP") do
  ip = Smolquery.RuntimeConfig.ip!("SMOLQUERY_API_IP", api_ip)

  config :smolquery, SmolqueryApi.Endpoint, http: [ip: ip]
end

if web_port = System.get_env("SMOLQUERY_WEB_PORT") do
  config :smolquery, SmolqueryWeb.Endpoint,
    http: [port: Smolquery.RuntimeConfig.port!("SMOLQUERY_WEB_PORT", web_port)]
end

if web_ip = System.get_env("SMOLQUERY_WEB_IP") do
  ip = Smolquery.RuntimeConfig.ip!("SMOLQUERY_WEB_IP", web_ip)

  config :smolquery, SmolqueryWeb.Endpoint, http: [ip: ip]
end

if pg_password = System.get_env("SMOLQUERY_PG_PASSWORD") do
  config :smolquery, SmolqueryPg, password: pg_password
end

if pg_port = System.get_env("SMOLQUERY_PG_PORT") do
  config :smolquery, SmolqueryPg,
    port: Smolquery.RuntimeConfig.port!("SMOLQUERY_PG_PORT", pg_port)
end

if pg_ip = System.get_env("SMOLQUERY_PG_IP") do
  config :smolquery, SmolqueryPg, ip: Smolquery.RuntimeConfig.ip!("SMOLQUERY_PG_IP", pg_ip)
end

if pg_tls_cert = System.get_env("SMOLQUERY_PG_TLS_CERT") do
  config :smolquery, SmolqueryPg, tls_cert: pg_tls_cert
end

if pg_tls_key = System.get_env("SMOLQUERY_PG_TLS_KEY") do
  config :smolquery, SmolqueryPg, tls_key: pg_tls_key
end

if pg_idle_txn = System.get_env("SMOLQUERY_PG_IDLE_TXN_TIMEOUT_MS") do
  config :smolquery, SmolqueryPg,
    idle_in_transaction_timeout_ms:
      Smolquery.RuntimeConfig.non_negative_integer!(
        "SMOLQUERY_PG_IDLE_TXN_TIMEOUT_MS",
        pg_idle_txn
      )
end

if pg_auth = System.get_env("SMOLQUERY_PG_AUTH") do
  config :smolquery, SmolqueryPg,
    auth:
      Smolquery.RuntimeConfig.enum!("SMOLQUERY_PG_AUTH", pg_auth, [
        {"scram-sha-256", :scram_sha_256},
        {"cleartext", :cleartext}
      ])
end

if clickhouse_password = System.get_env("SMOLQUERY_CLICKHOUSE_PASSWORD") do
  config :smolquery, SmolqueryClickHouse, password: clickhouse_password
end

if clickhouse_port = System.get_env("SMOLQUERY_CLICKHOUSE_PORT") do
  config :smolquery, SmolqueryClickHouse,
    port: Smolquery.RuntimeConfig.port!("SMOLQUERY_CLICKHOUSE_PORT", clickhouse_port)
end

if clickhouse_total_rows_max_tables = System.get_env("SMOLQUERY_CLICKHOUSE_TOTAL_ROWS_MAX_TABLES") do
  config :smolquery, SmolqueryClickHouse,
    total_rows_max_tables:
      Smolquery.RuntimeConfig.positive_integer!(
        "SMOLQUERY_CLICKHOUSE_TOTAL_ROWS_MAX_TABLES",
        clickhouse_total_rows_max_tables
      )
end

if clickhouse_catalog_check_ms = System.get_env("SMOLQUERY_CLICKHOUSE_CATALOG_CHECK_MS") do
  config :smolquery, SmolqueryClickHouse,
    catalog_check_ms:
      Smolquery.RuntimeConfig.non_negative_integer!(
        "SMOLQUERY_CLICKHOUSE_CATALOG_CHECK_MS",
        clickhouse_catalog_check_ms
      )
end

if clickhouse_catalog_rebuild_ms = System.get_env("SMOLQUERY_CLICKHOUSE_CATALOG_REBUILD_MS") do
  config :smolquery, SmolqueryClickHouse,
    catalog_rebuild_ms:
      Smolquery.RuntimeConfig.non_negative_integer!(
        "SMOLQUERY_CLICKHOUSE_CATALOG_REBUILD_MS",
        clickhouse_catalog_rebuild_ms
      )
end

if clickhouse_unanswered_log = System.get_env("SMOLQUERY_CLICKHOUSE_UNANSWERED_LOG") do
  config :smolquery, SmolqueryClickHouse,
    unanswered_log:
      Smolquery.RuntimeConfig.enum!(
        "SMOLQUERY_CLICKHOUSE_UNANSWERED_LOG",
        clickhouse_unanswered_log,
        [{"redacted", :redacted}, {"verbatim", :verbatim}, {"off", :off}]
      )
end

if clickhouse_ip = System.get_env("SMOLQUERY_CLICKHOUSE_IP") do
  config :smolquery, SmolqueryClickHouse,
    ip: Smolquery.RuntimeConfig.ip!("SMOLQUERY_CLICKHOUSE_IP", clickhouse_ip)
end

if victoriametrics_password = System.get_env("SMOLQUERY_VICTORIAMETRICS_PASSWORD") do
  config :smolquery, SmolqueryVictoriaMetrics, password: victoriametrics_password
end

if victoriametrics_port = System.get_env("SMOLQUERY_VICTORIAMETRICS_PORT") do
  config :smolquery, SmolqueryVictoriaMetrics,
    port: Smolquery.RuntimeConfig.port!("SMOLQUERY_VICTORIAMETRICS_PORT", victoriametrics_port)
end

if victoriametrics_ip = System.get_env("SMOLQUERY_VICTORIAMETRICS_IP") do
  config :smolquery, SmolqueryVictoriaMetrics,
    ip: Smolquery.RuntimeConfig.ip!("SMOLQUERY_VICTORIAMETRICS_IP", victoriametrics_ip)
end

if victoriametrics_table = System.get_env("SMOLQUERY_VICTORIAMETRICS_TABLE") do
  config :smolquery, SmolqueryVictoriaMetrics, table: victoriametrics_table
end

if victoriametrics_lookback_ms = System.get_env("SMOLQUERY_VICTORIAMETRICS_LOOKBACK_MS") do
  config :smolquery, SmolqueryVictoriaMetrics,
    lookback_ms:
      Smolquery.RuntimeConfig.positive_integer!(
        "SMOLQUERY_VICTORIAMETRICS_LOOKBACK_MS",
        victoriametrics_lookback_ms
      )
end

if victoriametrics_max_series = System.get_env("SMOLQUERY_VICTORIAMETRICS_MAX_SERIES") do
  config :smolquery, SmolqueryVictoriaMetrics,
    max_series:
      Smolquery.RuntimeConfig.positive_integer!(
        "SMOLQUERY_VICTORIAMETRICS_MAX_SERIES",
        victoriametrics_max_series
      )
end

if victoriametrics_max_samples = System.get_env("SMOLQUERY_VICTORIAMETRICS_MAX_SAMPLES") do
  config :smolquery, SmolqueryVictoriaMetrics,
    max_samples:
      Smolquery.RuntimeConfig.positive_integer!(
        "SMOLQUERY_VICTORIAMETRICS_MAX_SAMPLES",
        victoriametrics_max_samples
      )
end

if victoriametrics_max_per_query =
     System.get_env("SMOLQUERY_VICTORIAMETRICS_MAX_SAMPLES_PER_QUERY") do
  config :smolquery, SmolqueryVictoriaMetrics,
    max_samples_per_query:
      Smolquery.RuntimeConfig.positive_integer!(
        "SMOLQUERY_VICTORIAMETRICS_MAX_SAMPLES_PER_QUERY",
        victoriametrics_max_per_query
      )
end

if victoriametrics_max_duration =
     System.get_env("SMOLQUERY_VICTORIAMETRICS_MAX_QUERY_DURATION_MS") do
  config :smolquery, SmolqueryVictoriaMetrics,
    max_query_duration_ms:
      Smolquery.RuntimeConfig.positive_integer!(
        "SMOLQUERY_VICTORIAMETRICS_MAX_QUERY_DURATION_MS",
        victoriametrics_max_duration
      )
end

if victoriametrics_max_fetches =
     System.get_env("SMOLQUERY_VICTORIAMETRICS_MAX_CONCURRENT_FETCHES") do
  config :smolquery, SmolqueryVictoriaMetrics,
    max_concurrent_fetches:
      Smolquery.RuntimeConfig.positive_integer!(
        "SMOLQUERY_VICTORIAMETRICS_MAX_CONCURRENT_FETCHES",
        victoriametrics_max_fetches
      )
end

if victoriametrics_max_points =
     System.get_env("SMOLQUERY_VICTORIAMETRICS_MAX_POINTS_PER_SERIES") do
  config :smolquery, SmolqueryVictoriaMetrics,
    max_points_per_series:
      Smolquery.RuntimeConfig.positive_integer!(
        "SMOLQUERY_VICTORIAMETRICS_MAX_POINTS_PER_SERIES",
        victoriametrics_max_points
      )
end

if victoriametrics_max_query = System.get_env("SMOLQUERY_VICTORIAMETRICS_MAX_QUERY_BYTES") do
  config :smolquery, SmolqueryVictoriaMetrics,
    max_query_bytes:
      Smolquery.RuntimeConfig.positive_integer!(
        "SMOLQUERY_VICTORIAMETRICS_MAX_QUERY_BYTES",
        victoriametrics_max_query
      )
end

if victoriametrics_max_decoded =
     System.get_env("SMOLQUERY_VICTORIAMETRICS_MAX_DECODED_BYTES") do
  config :smolquery, SmolqueryVictoriaMetrics,
    max_decoded_bytes:
      Smolquery.RuntimeConfig.positive_integer!(
        "SMOLQUERY_VICTORIAMETRICS_MAX_DECODED_BYTES",
        victoriametrics_max_decoded
      )
end

if victoriametrics_columnar = System.get_env("SMOLQUERY_VICTORIAMETRICS_COLUMNAR") do
  config :smolquery, SmolqueryVictoriaMetrics,
    columnar:
      Smolquery.RuntimeConfig.boolean!(
        "SMOLQUERY_VICTORIAMETRICS_COLUMNAR",
        victoriametrics_columnar
      )
end

if series_cache_bytes = System.get_env("SMOLQUERY_VICTORIAMETRICS_SERIES_CACHE_BYTES") do
  config :smolquery, SmolqueryVictoriaMetrics,
    series_cache_bytes:
      Smolquery.RuntimeConfig.positive_integer!(
        "SMOLQUERY_VICTORIAMETRICS_SERIES_CACHE_BYTES",
        series_cache_bytes
      )
end

if described_series_entries =
     System.get_env("SMOLQUERY_VICTORIAMETRICS_DESCRIBED_SERIES_ENTRIES") do
  config :smolquery, SmolqueryVictoriaMetrics,
    described_series_entries:
      Smolquery.RuntimeConfig.positive_integer!(
        "SMOLQUERY_VICTORIAMETRICS_DESCRIBED_SERIES_ENTRIES",
        described_series_entries
      )
end

if label_check_interval =
     System.get_env("SMOLQUERY_VICTORIAMETRICS_LABEL_CHECK_INTERVAL_MS") do
  config :smolquery, SmolqueryVictoriaMetrics,
    label_check_interval_ms:
      Smolquery.RuntimeConfig.positive_integer!(
        "SMOLQUERY_VICTORIAMETRICS_LABEL_CHECK_INTERVAL_MS",
        label_check_interval
      )
end

if metrics_port = System.get_env("SMOLQUERY_METRICS_PORT") do
  config :smolquery, Smolquery.MetricsServer,
    port: Smolquery.RuntimeConfig.port!("SMOLQUERY_METRICS_PORT", metrics_port)
end

if metrics_ip = System.get_env("SMOLQUERY_METRICS_IP") do
  config :smolquery, Smolquery.MetricsServer,
    ip: Smolquery.RuntimeConfig.ip!("SMOLQUERY_METRICS_IP", metrics_ip)
end

if username = System.get_env("SMOLQUERY_WEB_USERNAME") do
  config :smolquery, SmolqueryWeb, username: username
end

if password = System.get_env("SMOLQUERY_WEB_PASSWORD") do
  config :smolquery, SmolqueryWeb, password: password
end

if web_host = System.get_env("SMOLQUERY_WEB_HOST") do
  config :smolquery, SmolqueryWeb.Endpoint, url: [host: web_host]
end

if check_origin = System.get_env("SMOLQUERY_WEB_CHECK_ORIGIN") do
  config :smolquery, SmolqueryWeb.Endpoint,
    check_origin: SmolqueryWeb.CheckOrigin.parse!(check_origin)
end

if secret_key_base = System.get_env("SMOLQUERY_SECRET_KEY_BASE") do
  config :smolquery, SmolqueryWeb.Endpoint, secret_key_base: secret_key_base
end

if limit = System.get_env("SMOLQUERY_MEMORY_LIMIT") do
  config :smolquery, Smolquery.Engine, memory_limit: limit
end

# DuckDB's allocator returns the pages an encode or a merge freed only when
# jemalloc's background thread runs (T-452): without it a buffer node kept
# 1.1–1.5 GiB after a burst of encodes that duckdb_memory() never saw. On by
# default; this is the way off.
if background = System.get_env("SMOLQUERY_ALLOCATOR_BACKGROUND_THREADS") do
  config :smolquery, Smolquery.Engine,
    allocator_background_threads:
      Smolquery.RuntimeConfig.boolean!("SMOLQUERY_ALLOCATOR_BACKGROUND_THREADS", background)
end

# The storage merge engine's own limit (T-250). Unset, it derives from the
# container's cgroup memory limit, and only without one of those does it
# inherit SMOLQUERY_MEMORY_LIMIT — one size for every engine on every role,
# which is what left a 4 Gi storage pod merging inside 954 MiB.
if limit = System.get_env("SMOLQUERY_STORAGE_MEMORY_LIMIT") do
  config :smolquery, Smolquery.StorageService, engine_memory_limit: limit
end

if threads = System.get_env("SMOLQUERY_ENGINE_THREADS") do
  config :smolquery, Smolquery.Engine, threads: String.to_integer(threads)
end

# T-599: DuckDB's own log on storage engines from boot, drained into the app's
# log, e.g. "catalog:QueryLog,compact:QueryLog". HTTP only when named.
if spec = System.get_env("SMOLQUERY_DUCKDB_LOG") do
  config :smolquery, Smolquery.Engine.Log, boot: spec
end

# Keep spills off `SMOLQUERY_DATA_DIR`, which may hold acknowledged buffer data.
# Unset preserves DuckDB's `.tmp` filesystem.
if dir = System.get_env("SMOLQUERY_SPILL_DIR") do
  config :smolquery, :spill_dir, dir
end

if size = System.get_env("SMOLQUERY_MAX_TEMP_DIRECTORY_SIZE") do
  config :smolquery, :max_temp_directory_size, size
end

case System.get_env("SMOLQUERY_GIT_SHA") do
  sha when sha not in [nil, ""] -> config :smolquery, :git_sha, sha
  _unset_or_empty -> :ok
end

if max_rows = System.get_env("SMOLQUERY_MAX_RESULT_ROWS") do
  ceiling =
    Smolquery.RuntimeConfig.positive_integer_or_infinity!("SMOLQUERY_MAX_RESULT_ROWS", max_rows)

  config :smolquery, Smolquery.Engine, max_result_rows: ceiling
end

if data_dir = System.get_env("SMOLQUERY_DATA_DIR") do
  config :smolquery, :data_dir, data_dir

  config :smolquery, Smolquery.Catalog.DuckLake,
    metadata: "sqlite:#{Path.join(data_dir, "catalog.sqlite")}",
    data_path: Path.join(data_dir, "ducklake")

  config :smolquery, Smolquery.BufferService, dir: Path.join(data_dir, "buffer")

  config :smolquery, Smolquery.StorageService, dir: Path.join(data_dir, "sealed")
end

# T-650: a second deployment attaching this one's lake as a `kind: ducklake`
# connection must register the data path the lake stores, `<data dir>/ducklake`,
# which is local even when its files live on S3.
if roots = System.get_env("SMOLQUERY_FEDERATION_LOCAL_ROOTS") do
  config :smolquery, Smolquery.Federation,
    local_roots:
      Smolquery.RuntimeConfig.directory_roots!("SMOLQUERY_FEDERATION_LOCAL_ROOTS", roots)
end

if buffer_dir = System.get_env("SMOLQUERY_BUFFER_DIR") do
  config :smolquery, Smolquery.BufferService, dir: buffer_dir
end

if sealed_dir = System.get_env("SMOLQUERY_SEALED_DIR") do
  config :smolquery, Smolquery.StorageService, dir: sealed_dir
end

if base_url = System.get_env("SMOLQUERY_BUFFER_BASE_URL") do
  config :smolquery, Smolquery.StorageService, buffer_base_url: base_url
  config :smolquery, Smolquery.QueryService, buffer_base_url: base_url
end

if buffer_nodes = System.get_env("SMOLQUERY_BUFFER_NODES") do
  config :smolquery, Smolquery.BufferService,
    expected_node_names:
      Smolquery.RuntimeConfig.node_names!("SMOLQUERY_BUFFER_NODES", buffer_nodes)
end

if replication = System.get_env("SMOLQUERY_BUFFER_REPLICATION") do
  config :smolquery, Smolquery.BufferService,
    replicator:
      {Smolquery.BufferService.Replicator.SegmentShipping,
       replication_factor:
         Smolquery.RuntimeConfig.integer_at_least!(
           "SMOLQUERY_BUFFER_REPLICATION",
           replication,
           2
         )}
end

if interval = System.get_env("SMOLQUERY_FLUSH_INTERVAL_MS") do
  config :smolquery, Smolquery.BufferService,
    flush_interval_ms:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_FLUSH_INTERVAL_MS", interval)
end

if interval = System.get_env("SMOLQUERY_FLUSH_IDLE_INTERVAL_MS") do
  config :smolquery, Smolquery.BufferService,
    flush_idle_interval_ms:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_FLUSH_IDLE_INTERVAL_MS", interval)
end

if siblings = System.get_env("SMOLQUERY_COMMIT_SIBLINGS") do
  config :smolquery, Smolquery.BufferService,
    commit_siblings:
      Smolquery.RuntimeConfig.non_negative_integer!("SMOLQUERY_COMMIT_SIBLINGS", siblings)
end

if concurrency = System.get_env("SMOLQUERY_ENCODE_CONCURRENCY") do
  config :smolquery, Smolquery.BufferService,
    encode_concurrency:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_ENCODE_CONCURRENCY", concurrency)
end

if after_gcs = System.get_env("SMOLQUERY_BUFFER_FULLSWEEP_AFTER") do
  config :smolquery, Smolquery.BufferService,
    fullsweep_after:
      Smolquery.RuntimeConfig.non_negative_integer!("SMOLQUERY_BUFFER_FULLSWEEP_AFTER", after_gcs)
end

if bytes = System.get_env("SMOLQUERY_FLUSH_MAX_BYTES") do
  config :smolquery, Smolquery.BufferService,
    flush_max_bytes: Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_FLUSH_MAX_BYTES", bytes)
end

# T-335: claim sizing was the one seal input fixed in code while every limit it
# has to fit inside — engine memory, spill, and the merge's call budgets — is
# set per deployment. A 488-segment claim exhausted all three in turn and no
# variable could shrink it. The four below are the seal triggers; the valve
# factor multiplies the byte and file triggers into what one claim may freeze.
if bytes = System.get_env("SMOLQUERY_SEAL_MAX_BYTES") do
  config :smolquery, Smolquery.BufferService,
    seal_max_bytes: Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_SEAL_MAX_BYTES", bytes)
end

if files = System.get_env("SMOLQUERY_SEAL_MAX_FILES") do
  config :smolquery, Smolquery.BufferService,
    seal_max_files: Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_SEAL_MAX_FILES", files)
end

if ms = System.get_env("SMOLQUERY_SEAL_MAX_AGE_MS") do
  config :smolquery, Smolquery.BufferService,
    seal_max_age_ms: Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_SEAL_MAX_AGE_MS", ms)
end

if ms = System.get_env("SMOLQUERY_SEAL_RETRY_MS") do
  config :smolquery, Smolquery.BufferService,
    seal_retry_ms: Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_SEAL_RETRY_MS", ms)
end

if ms = System.get_env("SMOLQUERY_BATCH_ID_KEEP_MS") do
  config :smolquery, Smolquery.BufferService,
    batch_id_keep_ms: Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_BATCH_ID_KEEP_MS", ms)
end

if factor = System.get_env("SMOLQUERY_CLAIM_VALVE_FACTOR") do
  config :smolquery, Smolquery.BufferService,
    claim_valve_factor:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_CLAIM_VALVE_FACTOR", factor)
end

# T-339: how many claims one table ref may hold open at once. Above 1, the
# buffer keeps freezing valve-sized claims while earlier ones merge, so one
# ref's backlog can occupy several storage seal slots concurrently.
if claims = System.get_env("SMOLQUERY_MAX_LIVE_CLAIMS") do
  config :smolquery, Smolquery.BufferService,
    max_live_claims:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_MAX_LIVE_CLAIMS", claims)
end

if seals = System.get_env("SMOLQUERY_MAX_CONCURRENT_SEALS") do
  config :smolquery, Smolquery.StorageService,
    max_concurrent_seals:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_MAX_CONCURRENT_SEALS", seals)
end

# T-299: the base takes `0`, the documented switch that disables the per-table
# cooldown. The ceiling does not. `backoff_ms/2` is
# `min(base * 2^n, max)`, so a `0` ceiling returns `0` at every failure count
# and disables the cooldown whatever the base says — a typo in the ceiling
# would silently drop the protection instead of failing the boot.
if ms = System.get_env("SMOLQUERY_SEAL_BACKOFF_BASE_MS") do
  config :smolquery, Smolquery.StorageService,
    seal_backoff_base_ms:
      Smolquery.RuntimeConfig.non_negative_integer!("SMOLQUERY_SEAL_BACKOFF_BASE_MS", ms)
end

if ms = System.get_env("SMOLQUERY_SEAL_BACKOFF_MAX_MS") do
  config :smolquery, Smolquery.StorageService,
    seal_backoff_max_ms:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_SEAL_BACKOFF_MAX_MS", ms)
end

# The merge's three call budgets (T-261, T-288). A timed-out merge re-stages
# its whole claim, so a budget the claim cannot fit inside never completes.
if ms = System.get_env("SMOLQUERY_MERGE_COPY_TIMEOUT_MS") do
  config :smolquery, Smolquery.StorageService,
    merge_copy_timeout_ms:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_MERGE_COPY_TIMEOUT_MS", ms)
end

if ms = System.get_env("SMOLQUERY_MERGE_STAGING_TIMEOUT_MS") do
  config :smolquery, Smolquery.StorageService,
    merge_staging_timeout_ms:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_MERGE_STAGING_TIMEOUT_MS", ms)
end

if ms = System.get_env("SMOLQUERY_MERGE_DESCRIBE_TIMEOUT_MS") do
  config :smolquery, Smolquery.StorageService,
    merge_describe_timeout_ms:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_MERGE_DESCRIBE_TIMEOUT_MS", ms)
end

# T-246/T-247/T-248: `merge_inputs_per_call` bounds every `read_parquet` list
# one engine call carries — per-input cost over httpfs is what outruns the
# call timeout — so a seal claim or a compaction group of any size merges in
# bounded chunks. The two variables it replaced never shipped in a release,
# but a deployment that set one from main should hear that it went silent.
for removed <- ["SMOLQUERY_SEAL_BATCH_MAX_FILES", "SMOLQUERY_COMPACT_MAX_INPUTS"] do
  if System.get_env(removed) do
    IO.warn(
      "#{removed} is removed and ignored: the merge bounds its own engine calls — " <>
        "set SMOLQUERY_MERGE_INPUTS_PER_CALL instead"
    )
  end
end

if inputs = System.get_env("SMOLQUERY_MERGE_INPUTS_PER_CALL") do
  config :smolquery, Smolquery.StorageService,
    merge_inputs_per_call:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_MERGE_INPUTS_PER_CALL", inputs)
end

# T-280: the `ROW_GROUP_SIZE` on every sealed Parquet `COPY`. A sealed-tier
# scan over httpfs pays roughly one range request per row group, so this
# value sets a query's request count per segment.
if size = System.get_env("SMOLQUERY_SEAL_ROW_GROUP_SIZE") do
  config :smolquery, Smolquery.StorageService,
    seal_row_group_size:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_SEAL_ROW_GROUP_SIZE", size)
end

# T-727: an optional `ROW_GROUP_SIZE_BYTES` beside it. DuckDB 2.0 reads a
# long, compressible text column's huge PLAIN pages with a buffer per thread,
# so capping the group's bytes caps the page and the read's memory.
if bytes = System.get_env("SMOLQUERY_SEAL_ROW_GROUP_BYTES") do
  config :smolquery, Smolquery.StorageService,
    seal_row_group_bytes:
      Smolquery.RuntimeConfig.integer_at_least!(
        "SMOLQUERY_SEAL_ROW_GROUP_BYTES",
        bytes,
        1_048_576
      )
end

# T-757: an optional `DATA_PAGE_SIZE_LIMIT` on the same `COPY`s. Small pages
# bound what DuckDB 2.0 holds per thread to read a long text column, and keep
# the row groups large. Off by default while small pages make an
# out-of-memory `COPY` likelier to hang (T-765).
if bytes = System.get_env("SMOLQUERY_SEAL_DATA_PAGE_BYTES") do
  config :smolquery, Smolquery.StorageService,
    seal_data_page_bytes:
      Smolquery.RuntimeConfig.integer_in_range!(
        "SMOLQUERY_SEAL_DATA_PAGE_BYTES",
        bytes,
        65_536,
        104_857_600
      )
end

# T-260: bytes alone do not bound a compaction group's merge cost — on
# highly compressible data the decompressed row count diverges from the
# compressed bytes by ~100x, and merge cost scales with rows.
if rows = System.get_env("SMOLQUERY_COMPACT_MAX_ROWS") do
  config :smolquery, Smolquery.StorageService,
    compact_max_rows:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_COMPACT_MAX_ROWS", rows)
end

# T-269: compaction ownership is per {table, time bucket}, so a hot table's
# backlog spreads across the storage fleet instead of one node compacting
# (and OOMing) alone. The bucket is a segment ULID's timestamp over this.
if ms = System.get_env("SMOLQUERY_COMPACT_BUCKET_MS") do
  config :smolquery, Smolquery.StorageService,
    compact_bucket_ms:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_COMPACT_BUCKET_MS", ms)
end

# T-592: files settle between half this and this many bytes, each spanning at
# most SMOLQUERY_COMPACT_SPAN_MS. `off` keeps every merge at the hour level.
case System.get_env("SMOLQUERY_COMPACT_TARGET_BYTES") do
  nil ->
    :ok

  "off" ->
    config :smolquery, Smolquery.StorageService, compact_target_bytes: nil

  bytes ->
    config :smolquery, Smolquery.StorageService,
      compact_target_bytes:
        Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_COMPACT_TARGET_BYTES", bytes)
end

# T-601: what keeps a spilling compaction merge off a full disk. See
# Smolquery.StorageService.Runtime for the three.
if bytes = System.get_env("SMOLQUERY_COMPACT_SPAN_DECODED_BYTES") do
  config :smolquery, Smolquery.StorageService,
    compact_span_decoded_bytes:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_COMPACT_SPAN_DECODED_BYTES", bytes)
end

if bytes = System.get_env("SMOLQUERY_COMPACT_WINDOW_DECODED_BYTES") do
  config :smolquery, Smolquery.StorageService,
    compact_window_decoded_bytes:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_COMPACT_WINDOW_DECODED_BYTES", bytes)
end

if share = System.get_env("SMOLQUERY_COMPACT_SPILL_SHARE") do
  config :smolquery, Smolquery.StorageService,
    compact_spill_share:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_COMPACT_SPILL_SHARE", share)
end

if bytes = System.get_env("SMOLQUERY_COMPACT_SPILL_FLOOR_BYTES") do
  config :smolquery, Smolquery.StorageService,
    compact_spill_floor_bytes:
      Smolquery.RuntimeConfig.non_negative_integer!("SMOLQUERY_COMPACT_SPILL_FLOOR_BYTES", bytes)
end

# T-603: how long a sweep may spend starting span-level merges, after every
# table's hour level has run.
if ms = System.get_env("SMOLQUERY_COMPACT_SPAN_BUDGET_MS") do
  config :smolquery, Smolquery.StorageService,
    compact_span_budget_ms:
      Smolquery.RuntimeConfig.non_negative_integer!("SMOLQUERY_COMPACT_SPAN_BUDGET_MS", ms)
end

# T-627: how often the hour level runs again for a quiet table between
# sweeps; 0 turns it off.
if ms = System.get_env("SMOLQUERY_COMPACT_FRESH_INTERVAL_MS") do
  config :smolquery, Smolquery.StorageService,
    compact_fresh_interval_ms:
      Smolquery.RuntimeConfig.non_negative_integer!("SMOLQUERY_COMPACT_FRESH_INTERVAL_MS", ms)
end

if bytes = System.get_env("SMOLQUERY_COMPACT_FRESH_BELOW_BYTES") do
  config :smolquery, Smolquery.StorageService,
    compact_fresh_below_bytes:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_COMPACT_FRESH_BELOW_BYTES", bytes)
end

if ms = System.get_env("SMOLQUERY_COMPACT_SPAN_MS") do
  config :smolquery, Smolquery.StorageService,
    compact_span_ms: Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_COMPACT_SPAN_MS", ms)
end

# T-259: compaction runs on its own engine so a timed-out merge cannot starve
# seals. Unset, the limit derives as a quarter of the cgroup memory limit.
if limit = System.get_env("SMOLQUERY_STORAGE_COMPACT_MEMORY_LIMIT") do
  config :smolquery, Smolquery.StorageService, compact_engine_memory_limit: limit
end

# T-591: the compaction engine takes one thread per this many MiB of its
# memory limit, so its sort spills instead of failing to pin a block.
if mib = System.get_env("SMOLQUERY_STORAGE_COMPACT_MIB_PER_THREAD") do
  config :smolquery, Smolquery.StorageService,
    compact_engine_mib_per_thread:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_STORAGE_COMPACT_MIB_PER_THREAD", mib)
end

# T-458: a table whose compaction keeps failing is left out of the sweep for
# `min(base * 2^(n-1), max)` after n consecutive failures, so a merge that
# OOMs every time does not re-run every interval. The base may be 0 (no
# cooldown); the ceiling must be positive, as with the seal backoff.
if ms = System.get_env("SMOLQUERY_COMPACT_BACKOFF_BASE_MS") do
  config :smolquery, Smolquery.StorageService,
    compact_backoff_base_ms:
      Smolquery.RuntimeConfig.non_negative_integer!("SMOLQUERY_COMPACT_BACKOFF_BASE_MS", ms)
end

if ms = System.get_env("SMOLQUERY_COMPACT_BACKOFF_MAX_MS") do
  config :smolquery, Smolquery.StorageService,
    compact_backoff_max_ms:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_COMPACT_BACKOFF_MAX_MS", ms)
end

# T-457: the ingest valve. A buffer node refuses commits once its unsealed
# manifest entries, or their bytes, reach a ceiling, before the batch reaches
# the buffer. Entries unset derive from the cgroup memory limit so a node can
# always adopt what it holds after a restart; bytes unset are not gated.
if entries = System.get_env("SMOLQUERY_BACKLOG_MAX_ENTRIES") do
  config :smolquery, Smolquery.BufferService,
    backlog_max_entries:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_BACKLOG_MAX_ENTRIES", entries)
end

if bytes = System.get_env("SMOLQUERY_BACKLOG_MAX_BYTES") do
  config :smolquery, Smolquery.BufferService,
    backlog_max_bytes:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_BACKLOG_MAX_BYTES", bytes)
end

if bytes = System.get_env("SMOLQUERY_MAX_BUFFERED_BYTES") do
  config :smolquery, Smolquery.BufferService,
    max_buffered_bytes:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_MAX_BUFFERED_BYTES", bytes)
end

case System.get_env("SMOLQUERY_FLUSH_WRITER") do
  nil ->
    :ok

  "duckdb" ->
    IO.warn(
      "SMOLQUERY_FLUSH_WRITER is removed and ignored: DuckDB writes every flush (PL-57). " <>
        "Unset the variable."
    )

  other ->
    raise ArgumentError,
          "SMOLQUERY_FLUSH_WRITER=#{other} names a flush writer that no longer exists: " <>
            "the Polars writer was removed (PL-57) and DuckDB writes every flush. Unset the variable."
end

if size = System.get_env("SMOLQUERY_WRITE_POOL_SIZE") do
  config :smolquery, Smolquery.BufferService,
    write_pool_size:
      Smolquery.RuntimeConfig.integer_in_range!("SMOLQUERY_WRITE_POOL_SIZE", size, 1, 32)
end

# The two knobs that size one member of the `:duckdb` write pool. Both are
# optional: without them the pool divides `Smolquery.Engine`'s thread count by
# its own size and leaves the memory limit to the application config.
#
# `SMOLQUERY_WRITE_ENGINE_THREADS` replaces the division with a number the
# operator chooses. The division is a sensible default only while the pool is
# smaller than the thread count; above that it reaches its floor of one and
# stops describing a budget, and an operator who wants a different shape needs
# to say so rather than read the arithmetic.
if threads = System.get_env("SMOLQUERY_WRITE_ENGINE_THREADS") do
  config :smolquery, Smolquery.BufferService,
    write_engine_threads:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_WRITE_ENGINE_THREADS", threads)
end

# `SMOLQUERY_READ_ENGINE_THREADS` is the read-side counterpart: each query
# job's private engine takes it as DuckDB `threads`. Left unset, the job
# engine takes DuckDB's own core detection, which a cgroup-limited container
# can misreport. A sealed-tier scan overlaps its httpfs range requests per
# thread, so this value is also the scan's request concurrency ceiling.
if threads = System.get_env("SMOLQUERY_READ_ENGINE_THREADS") do
  config :smolquery, Smolquery.QueryService,
    read_engine_threads:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_READ_ENGINE_THREADS", threads)
end

# `SMOLQUERY_JOB_MEMORY_LIMIT` (T-631) is each query job engine's DuckDB
# `memory_limit` (`1GB` unset). Jobs in flight multiply it, up to
# `max_concurrent_jobs`, and a scatter worker inherits it whole unless
# `SMOLQUERY_DISTRIBUTED_WORKER_MEMORY_LIMIT` says otherwise. The boot
# refuses a value that is not a number and a unit; DuckDB checks the unit.
if limit = System.get_env("SMOLQUERY_JOB_MEMORY_LIMIT") do
  config :smolquery, Smolquery.QueryService,
    job_memory_limit: Smolquery.RuntimeConfig.size!("SMOLQUERY_JOB_MEMORY_LIMIT", limit)
end

# `SMOLQUERY_EXTENSION_DIRECTORY` (PL-50) is where DuckDB finds and installs
# its extensions. The image sets it to a directory it ships pre-installed —
# off `/data`, which is an emptyDir that a pod roll wipes, so a fresh pod
# never downloads an extension on its first query.
if directory = System.get_env("SMOLQUERY_EXTENSION_DIRECTORY") do
  config :smolquery, :extension_directory, directory
end

# `SMOLQUERY_EXTENSION_CHECK` (T-775) is how often DuckDB checks the signature
# of an extension's file for a job engine: on `every_load`, the default, or
# `once` per start of the node. `once` takes effect only for files the node's
# user cannot change (`Smolquery.Engine.ExtensionLoader`).
if check = System.get_env("SMOLQUERY_EXTENSION_CHECK") do
  config :smolquery,
         :extension_check,
         Smolquery.RuntimeConfig.enum!("SMOLQUERY_EXTENSION_CHECK", check, [
           {"every_load", :every_load},
           {"once", :once}
         ])
end

# T-706: how a query's bytes are accounted. `SMOLQUERY_QUERY_READ_BYTES` is
# whether every shard engine and the job engine measure what they fetched
# over HTTP; `SMOLQUERY_QUERY_BYTES_ACCOUNTING` is which number a query is
# accounted for by, the plan's or the measured one.
if read_bytes = System.get_env("SMOLQUERY_QUERY_READ_BYTES") do
  config :smolquery, Smolquery.QueryService,
    accounting: [
      measure: Smolquery.RuntimeConfig.boolean!("SMOLQUERY_QUERY_READ_BYTES", read_bytes)
    ]
end

if accounting = System.get_env("SMOLQUERY_QUERY_BYTES_ACCOUNTING") do
  config :smolquery, Smolquery.QueryService,
    accounting: [
      by:
        Smolquery.RuntimeConfig.enum!("SMOLQUERY_QUERY_BYTES_ACCOUNTING", accounting, [
          {"plan", :plan},
          {"measured", :measured}
        ])
    ]
end

# T-626: a node-local on-disk cache of sealed-tier reads, shared by every job
# engine. Off unless a directory is set.
if directory = System.get_env("SMOLQUERY_QUERY_FILE_CACHE_DIR") do
  config :smolquery, Smolquery.QueryService, file_cache: [directory: directory]
end

if bytes = System.get_env("SMOLQUERY_QUERY_FILE_CACHE_BYPASS_BYTES") do
  config :smolquery, Smolquery.QueryService,
    file_cache: [
      bypass_bytes:
        Smolquery.RuntimeConfig.non_negative_integer!(
          "SMOLQUERY_QUERY_FILE_CACHE_BYPASS_BYTES",
          bytes
        )
    ]
end

if bytes = System.get_env("SMOLQUERY_QUERY_FILE_CACHE_MAX_BYTES") do
  config :smolquery, Smolquery.QueryService,
    file_cache: [
      max_bytes:
        Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_QUERY_FILE_CACHE_MAX_BYTES", bytes)
    ]
end

# `SMOLQUERY_WARM_ENGINES` (PL-50) is how many job engines the query service
# keeps bootstrapped ahead of demand; `0` starts every engine cold.
if count = System.get_env("SMOLQUERY_WARM_ENGINES") do
  config :smolquery, Smolquery.QueryService,
    warm_engines: Smolquery.RuntimeConfig.non_negative_integer!("SMOLQUERY_WARM_ENGINES", count)
end

# `SMOLQUERY_WARM_PROBE` (T-548) is the statement that vouches for a warm
# engine; unset, it is the lake's current snapshot when the catalog names a
# lake and `SELECT 1` otherwise.
if probe = System.get_env("SMOLQUERY_WARM_PROBE") do
  config :smolquery, Smolquery.QueryService, warm_probe: probe
end

# `SMOLQUERY_TOP_N_PROBE_ROWS` (T-400) is the hot-row budget of the Top-N
# bound's second probe round; `0` turns the bound off.
if rows = System.get_env("SMOLQUERY_TOP_N_PROBE_ROWS") do
  config :smolquery, Smolquery.QueryService,
    top_n_probe_rows:
      Smolquery.RuntimeConfig.non_negative_integer!("SMOLQUERY_TOP_N_PROBE_ROWS", rows)
end

# `SMOLQUERY_HOT_PIN_MAX_AGE_MS` (PL-58 layer 8) is how long a pinned read —
# a Postgres wire REPEATABLE READ block — may live before the query service
# refuses it as too old; it must sit below the buffer's retire_grace_ms.
if age = System.get_env("SMOLQUERY_HOT_PIN_MAX_AGE_MS") do
  config :smolquery, Smolquery.QueryService,
    hot_pin_max_age_ms:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_HOT_PIN_MAX_AGE_MS", age)
end

# `SMOLQUERY_HOT_MANIFEST_PAGE` (T-449) caps how many entries one newest-first
# page of a table's hot manifest asks a buffer node for; the preview's
# unordered LIMIT reads pages until its rows are covered.
if entries = System.get_env("SMOLQUERY_HOT_MANIFEST_PAGE") do
  config :smolquery, Smolquery.QueryService,
    hot_manifest_page:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_HOT_MANIFEST_PAGE", entries)
end

# Distributed queries (PL-49) are on by default: a decomposable aggregate
# query scatters its file list across several DuckDB instances — the query
# service's group members, or leased burst runners. One query node with no
# runners, or whose runners are the `local` backend's, never scatters,
# whatever a job asks: one machine has no spare CPU for a second engine to
# use (T-769).
# `SMOLQUERY_DISTRIBUTED_QUERY=false` is the kill switch; a job's own
# `distributed` option overrides it either way, short of that one-node rule.
# A query under `SMOLQUERY_DISTRIBUTED_MIN_FILES` shardable files, or one that
# does not decompose, runs the normal single-engine path; so does any distributed
# failure. Each worker engine takes `SMOLQUERY_DISTRIBUTED_WORKER_MEMORY_LIMIT`
# (default: `SMOLQUERY_JOB_MEMORY_LIMIT`, whole) and
# `SMOLQUERY_DISTRIBUTED_WORKER_THREADS` (default: the read engine threads) —
# a node's declared scatter budget is workers x that limit on top of the job
# engine's own, and nothing divides a size string for you.
distributed_query =
  Enum.flat_map(
    [
      {"SMOLQUERY_DISTRIBUTED_QUERY", :enabled, :boolean},
      {"SMOLQUERY_DISTRIBUTED_MIN_FILES", :min_files, :positive_integer},
      {"SMOLQUERY_DISTRIBUTED_VALUE_LIST_MAX_ROWS", :value_list_max_rows, :positive_integer},
      {"SMOLQUERY_DISTRIBUTED_ROW_PARTIAL_MAX_ROWS", :row_partial_max_rows, :positive_integer},
      {"SMOLQUERY_DISTRIBUTED_WORKER_MEMORY_LIMIT", :worker_memory_limit, :string},
      {"SMOLQUERY_DISTRIBUTED_WORKER_THREADS", :worker_threads, :positive_integer}
    ],
    fn {variable, key, kind} ->
      case {kind, System.get_env(variable)} do
        {_kind, nil} ->
          []

        {:boolean, value} ->
          [{key, Smolquery.RuntimeConfig.boolean!(variable, value)}]

        {:positive_integer, value} ->
          [{key, Smolquery.RuntimeConfig.positive_integer!(variable, value)}]

        {:string, value} ->
          [{key, value}]
      end
    end
  )

if distributed_query != [] do
  config :smolquery, Smolquery.QueryService, distributed: distributed_query
end

# `SMOLQUERY_WRITE_ENGINE_MEMORY_LIMIT` is the one that cannot be derived: a
# DuckDB memory limit is a size string with its own grammar, so the pool cannot
# divide it the way it divides threads. Left unset, every member inherits
# `Smolquery.Engine`'s limit whole and a node declares `write_pool_size ×` it.
if limit = System.get_env("SMOLQUERY_WRITE_ENGINE_MEMORY_LIMIT") do
  config :smolquery, Smolquery.BufferService, write_engine_memory_limit: limit
end

if partitions = System.get_env("SMOLQUERY_WRITE_PARTITIONS") do
  count = Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_WRITE_PARTITIONS", partitions)

  config :smolquery, Smolquery.IngestService, write_partitions: count
  config :smolquery, Smolquery.QueryService, write_partitions: count
end

if hot_server_port = System.get_env("SMOLQUERY_HOT_SERVER_PORT") do
  port = Smolquery.RuntimeConfig.port!("SMOLQUERY_HOT_SERVER_PORT", hot_server_port)

  config :smolquery, Smolquery.BufferService, hot_server_port: port
  config :smolquery, Smolquery.QueryService, buffer_hot_port: port
  config :smolquery, Smolquery.StorageService, buffer_hot_port: port
end

if gen_rpc_port = System.get_env("GEN_RPC_PORT") do
  port = Smolquery.RuntimeConfig.port!("GEN_RPC_PORT", gen_rpc_port)

  config :gen_rpc, tcp_server_port: port, tcp_client_port: port
end

if channels = System.get_env("GEN_RPC_BULK_CHANNELS") do
  config :smolquery, Smolquery.BufferService.Transport.GenRpc,
    bulk_channels: Smolquery.RuntimeConfig.positive_integer!("GEN_RPC_BULK_CHANNELS", channels)
end

if channels = System.get_env("GEN_RPC_SCATTER_CHANNELS") do
  config :smolquery, Smolquery.QueryService.WorkerTransport,
    channels: Smolquery.RuntimeConfig.positive_integer!("GEN_RPC_SCATTER_CHANNELS", channels)
end

# T-614: how long a socket to a peer node may outlive the peer.
if ms = System.get_env("SMOLQUERY_PEER_TCP_USER_TIMEOUT_MS") do
  config :smolquery, Smolquery.PeerSocket,
    user_timeout_ms:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_PEER_TCP_USER_TIMEOUT_MS", ms)
end

if seconds = System.get_env("SMOLQUERY_PEER_TCP_KEEPALIVE_IDLE_S") do
  config :smolquery, Smolquery.PeerSocket,
    keepalive_idle_s:
      Smolquery.RuntimeConfig.integer_in_range!(
        "SMOLQUERY_PEER_TCP_KEEPALIVE_IDLE_S",
        seconds,
        1,
        32_767
      )
end

if catalog_database_url = System.get_env("CATALOG_DATABASE_URL") do
  db = Smolquery.DatabaseUrl.parse!(catalog_database_url)

  config :smolquery, Smolquery.Cluster,
    enabled: true,
    postgres: [
      hostname: db.hostname,
      port: db.port,
      username: db.username,
      password: db.password,
      database: db.database
    ]

  config :smolquery, Smolquery.Catalog.DuckLake,
    metadata: Smolquery.DatabaseUrl.libpq_metadata(db)

  config :smolquery, Smolquery.BufferService, hot_server_ip: {0, 0, 0, 0}, epoch_fencing: true
end

if hot_server_ip = System.get_env("SMOLQUERY_HOT_SERVER_IP") do
  ip = Smolquery.RuntimeConfig.ip!("SMOLQUERY_HOT_SERVER_IP", hot_server_ip)

  config :smolquery, Smolquery.BufferService, hot_server_ip: ip
end

if s3_bucket = System.get_env("SMOLQUERY_S3_BUCKET") do
  s3_options =
    [
      bucket: s3_bucket,
      access_key_id: System.get_env("SMOLQUERY_S3_ACCESS_KEY_ID"),
      secret_access_key: System.get_env("SMOLQUERY_S3_SECRET_ACCESS_KEY"),
      staging_dir:
        System.get_env("SMOLQUERY_S3_STAGING_DIR") ||
          Path.join(System.get_env("SMOLQUERY_DATA_DIR", "priv/data"), "sealed-staging"),
      endpoint: System.get_env("SMOLQUERY_S3_ENDPOINT"),
      region: System.get_env("SMOLQUERY_S3_REGION"),
      url_style: System.get_env("SMOLQUERY_S3_URL_STYLE")
    ]
    |> Enum.reject(fn {_option, value} -> is_nil(value) end)

  config :smolquery, Smolquery.StorageService, store: {Smolquery.Segments.Store.S3, s3_options}
  config :smolquery, Smolquery.QueryService, store: {Smolquery.Segments.Store.S3, s3_options}
end

if tls = System.get_env("GEN_RPC_TLS") do
  if Smolquery.RuntimeConfig.boolean!("GEN_RPC_TLS", tls) do
    tls_dir = System.get_env("GEN_RPC_TLS_DIR") || "/etc/smolquery/gen-rpc-tls"

    pod_name =
      System.get_env("POD_NAME") || System.get_env("HOSTNAME") ||
        raise "GEN_RPC_TLS requires POD_NAME"

    ssl_options = [
      certfile: Path.join(tls_dir, pod_name <> ".pem"),
      keyfile: Path.join(tls_dir, pod_name <> ".key"),
      cacertfile: Path.join(tls_dir, "ca.pem")
    ]

    ssl_port =
      Smolquery.RuntimeConfig.port!(
        "GEN_RPC_SSL_PORT",
        System.get_env("GEN_RPC_SSL_PORT") || "5870"
      )

    config :gen_rpc,
      default_client_driver: :ssl,
      tcp_server_port: false,
      ssl_server_port: ssl_port,
      ssl_client_port: ssl_port,
      ssl_client_options: ssl_options,
      ssl_server_options: ssl_options
  end
end

if metadata = System.get_env("SMOLQUERY_CATALOG") do
  config :smolquery, Smolquery.Catalog.DuckLake, metadata: metadata
end

# T-608: a Postgres-backed lake answers its metadata reads over Postgrex.
# See Smolquery.Catalog.DuckLake.Reader.
if reader = System.get_env("SMOLQUERY_CATALOG_READER") do
  config :smolquery, Smolquery.Catalog.DuckLake.Reader,
    enabled: Smolquery.RuntimeConfig.boolean!("SMOLQUERY_CATALOG_READER", reader)
end

if size = System.get_env("SMOLQUERY_CATALOG_READER_POOL_SIZE") do
  config :smolquery, Smolquery.Catalog.DuckLake.Reader,
    pool_size:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_CATALOG_READER_POOL_SIZE", size)
end

if migrate = System.get_env("SMOLQUERY_CATALOG_AUTOMATIC_MIGRATION") do
  config :smolquery, Smolquery.Catalog.Migrator,
    automatic_migration:
      Smolquery.RuntimeConfig.boolean!("SMOLQUERY_CATALOG_AUTOMATIC_MIGRATION", migrate)
end

if keep = System.get_env("SMOLQUERY_SNAPSHOT_KEEP_MS") do
  config :smolquery, Smolquery.StorageService,
    snapshot_keep_ms:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_SNAPSHOT_KEEP_MS", keep)
end

# Traces leave the node only when an OTLP endpoint is named. The SDK reads
# every other OTEL_* variable itself: sampler, headers, protocol, timeouts.
otlp_endpoint =
  System.get_env("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") ||
    System.get_env("OTEL_EXPORTER_OTLP_ENDPOINT")

if otlp_endpoint && System.get_env("OTEL_TRACES_EXPORTER", "otlp") != "none" do
  config :opentelemetry, traces_exporter: :otlp
  config :smolquery, Smolquery.Tracing, enabled: true

  config :opentelemetry,
    resource: %{
      "service.name" => System.get_env("OTEL_SERVICE_NAME", "smolquery"),
      "smolquery.roles" => System.get_env("SMOLQUERY_ROLES", "all")
    }
end

# Burst (PL-77): the pool of ephemeral runners a query can fan out to. Set
# the backend to lease runners from this node. A runner reads only the
# runner-side keys below (lifetime, its own engine limits) from its
# environment; everything else reaches it in its assignment.
if burst_backend = System.get_env("SMOLQUERY_BURST_BACKEND") do
  backend =
    Smolquery.RuntimeConfig.enum!("SMOLQUERY_BURST_BACKEND", burst_backend, [
      {"local", :local},
      {"lambda", Smolquery.Burst.LambdaBackend}
    ])

  config :smolquery, Smolquery.Burst, enabled: true, backend: backend

  if backend == Smolquery.Burst.LambdaBackend do
    config :smolquery, Smolquery.Burst.LambdaBackend,
      function: System.fetch_env!("SMOLQUERY_BURST_LAMBDA_FUNCTION"),
      region: System.fetch_env!("SMOLQUERY_BURST_LAMBDA_REGION"),
      max_lifetime_ms:
        Smolquery.RuntimeConfig.integer_in_range!(
          "SMOLQUERY_BURST_MAX_LIFETIME_MS",
          System.get_env("SMOLQUERY_BURST_MAX_LIFETIME_MS", "840000"),
          1,
          4_294_967_295
        )
  end
end

# A runner reads its lifetime from its assignment and stops itself before
# the host's cap (Smolquery.Burst.Lifetime).
if max_lifetime = System.get_env("SMOLQUERY_BURST_MAX_LIFETIME_MS") do
  config :smolquery, Smolquery.Burst,
    max_lifetime_ms:
      Smolquery.RuntimeConfig.integer_in_range!(
        "SMOLQUERY_BURST_MAX_LIFETIME_MS",
        max_lifetime,
        1,
        4_294_967_295
      )
end

# A runner sizes its engine from its own host, not from the coordinator's
# worker limits (T-695): these two override what it would read from the
# host (`AWS_LAMBDA_FUNCTION_MEMORY_SIZE`, the VM's schedulers).
if limit = System.get_env("SMOLQUERY_BURST_RUNNER_MEMORY_LIMIT") do
  config :smolquery, Smolquery.Burst,
    runner_memory_limit:
      Smolquery.RuntimeConfig.size!("SMOLQUERY_BURST_RUNNER_MEMORY_LIMIT", limit)
end

if threads = System.get_env("SMOLQUERY_BURST_RUNNER_THREADS") do
  config :smolquery, Smolquery.Burst,
    runner_threads:
      Smolquery.RuntimeConfig.positive_integer!("SMOLQUERY_BURST_RUNNER_THREADS", threads)
end

for {variable, key} <- [
      {"SMOLQUERY_BURST_MAX", :max},
      {"SMOLQUERY_BURST_BOOT_TIMEOUT_MS", :boot_timeout_ms},
      {"SMOLQUERY_BURST_IDLE_SHUTDOWN_MS", :idle_shutdown_after_ms},
      {"SMOLQUERY_BURST_CALL_TIMEOUT_MS", :call_timeout_ms},
      {"SMOLQUERY_BURST_MAX_PER_JOB", :max_per_job},
      {"SMOLQUERY_BURST_TARGET_BYTES", :target_bytes},
      {"SMOLQUERY_BURST_WAIT_MS", :wait_ms},
      {"SMOLQUERY_BURST_MAX_INFLIGHT", :max_inflight},
      {"SMOLQUERY_BURST_MERGE_FAN_IN", :merge_fan_in},
      {"SMOLQUERY_BURST_MERGE_TARGET_BYTES", :merge_target_bytes},
      {"SMOLQUERY_BURST_MERGE_PARTITIONS", :merge_partitions},
      {"SMOLQUERY_BURST_MERGE_MAX_FILES", :merge_max_files}
    ],
    value = System.get_env(variable) do
  config :smolquery, Smolquery.Burst, [
    {key, Smolquery.RuntimeConfig.positive_integer!(variable, value)}
  ]
end

for {variable, key} <- [
      {"SMOLQUERY_BURST_MIN_SCAN_BYTES", :min_scan_bytes},
      {"SMOLQUERY_BURST_RETRY_FLOOR_MS", :retry_floor_ms},
      {"SMOLQUERY_BURST_SPILL_INLINE_MAX_BYTES", :spill_inline_max_bytes},
      {"SMOLQUERY_BURST_MERGE_MIN_BYTES", :merge_min_bytes},
      {"SMOLQUERY_BURST_MERGE_PEER_WEIGHT", :merge_peer_weight}
    ],
    value = System.get_env(variable) do
  config :smolquery, Smolquery.Burst, [
    {key, Smolquery.RuntimeConfig.non_negative_integer!(variable, value)}
  ]
end

if spill_prefix = System.get_env("SMOLQUERY_BURST_SPILL_PREFIX") do
  config :smolquery, Smolquery.Burst,
    spill_prefix:
      Smolquery.RuntimeConfig.key_prefix!("SMOLQUERY_BURST_SPILL_PREFIX", spill_prefix)
end

if burst_default = System.get_env("SMOLQUERY_BURST_DEFAULT") do
  config :smolquery, Smolquery.Burst,
    default:
      Smolquery.RuntimeConfig.enum!("SMOLQUERY_BURST_DEFAULT", burst_default, [
        {"auto", :auto},
        {"off", false}
      ])
end
