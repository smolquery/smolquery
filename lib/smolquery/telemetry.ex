defmodule Smolquery.Telemetry do
  @moduledoc """
  The node's metrics: `:telemetry` events in, Prometheus text out (PL-10 D8).

  Every service emits plain `:telemetry` events at its seams and knows nothing
  about metrics — `span/3` below is the one shared clock for the common
  "time a call, emit an event" shape; this module attaches to those events, keeps counters in a
  public ETS table, and renders them for `GET /metrics`. Events are the seam
  on purpose — a StatsD or OpenTelemetry exporter can attach to the same
  events later without touching a call site.

  Counters, with one deliberate exception: `put_info/2` records a service's
  resolved shape as an `_info` gauge pinned at 1, because "which path did this
  node come up on" is the question a throughput regression usually turns out to
  be, and no counter answers it. See `Smolquery.DeployedShape`.

  Counters otherwise, deliberately. A counter answers rates and ratios under
  `rate()` in whatever scrapes this, and paired totals answer averages
  (`_microseconds_total / _total` is a mean duration) — the shapes operators
  actually alert on — without this module growing histogram buckets to keep
  honest. `smolquery_buffer_commit_rows_bucket` bends that rule as far as it
  goes: it borrows the `le` convention for cumulative buckets, but every series
  is still a plain counter, with no `_sum`/`_count` pair and no
  `# TYPE histogram`. A mean commit size cannot distinguish a steady 5,292 rows
  from half at 800 and half at 10,000, and the seal path's cost is not linear
  in segment size, so the distribution is the measurement (T-333). A mean
  request time to the object store hides its tail the same way (T-379), and
  so does a mean request time on either HTTP edge, where every buffer
  tunable trades ack latency for batching and an ingest drain fails on the
  tail (T-546). Labels are closed sets (a result atom, a status class), never a
  table or job id, so cardinality is bounded by this file rather than by
  traffic.

  Handlers run in the emitting process, so they are a handful of ETS
  `update_counter`s at most and can never crash the caller: `:telemetry`
  detaches a handler that raises, which would silently stop counting — the
  one failure mode a metrics pipe must not have. Unknown shapes are counted
  as nothing rather than guessed at.

  ## The event catalog

      [:smolquery, :api, :stop]           Plug.Telemetry — measurements.duration, conn status,
                                          and the controller the router matched
      [:smolquery, :clickhouse, :stop]    Plug.Telemetry — measurements.duration, conn status,
                                          conn.private.smolquery_clickhouse_kind
      [:smolquery, :clickhouse, :catalog_refresh] %{duration_us},
                                          meta %{result: :rebuilt | :unchanged | :error, name: edge}
      [:smolquery, :victoriametrics, :stop] Plug.Telemetry — measurements.duration, conn status,
                                          conn.private.smolquery_victoriametrics_kind
      [:smolquery, :victoriametrics, :samples] %{count}, meta %{result: "written" | "nan" |
                                          "histogram" | "exemplar" | "refused"}
      [:smolquery, :victoriametrics, :label_rows] %{count}
      [:smolquery, :victoriametrics, :query] %{series, samples, duration_us, fetch_us}
      [:smolquery, :ingest, :insert]      %{accepted, rejected, parse_us, write_us}
      [:smolquery, :buffer, :commit]      %{rows, bytes, duration_us, accumulate_us,
                                            queue_us, encode_us, manifest_us,
                                            replicate_us, scanned_columns},
                                          meta %{result: :ok | :error, table_ref: ref}
                                          — scanned_columns: columns the writer counted
                                          with a scan because its COPY gave no stats
      [:smolquery, :buffer, :log_commit]  %{rows, bytes, duration_us},
                                          meta %{result: :ok | :error}: a group commit
                                          of packed columns answered from the commit
                                          log; its rows reach a micro-segment, and
                                          `commit` above, later
      [:smolquery, :buffer, :flush_trigger] %{rows, bytes},
                                          meta %{reason: :rows | :bytes | :interval | :idle |
                                          :returned | :ready | :schema | :flush | :drain |
                                          :shutdown,
                                          table_ref: ref}
                                          — why a group-commit window closed; the one
                                          fact that says which knob is in control (T-333)
      [:smolquery, :buffer, :admission]   %{rows}, meta %{outcome: :refused | :backlog}
                                          — a batch refused before the buffer's mailbox:
                                          by Little's-law admission (PL-9), or because the
                                          node's unsealed backlog is at its ceiling (T-457)
      [:smolquery, :buffer, :dedup]       %{rows}
      [:smolquery, :seal, :attempt]       %{duration_us, segments},
                                          meta %{result: :ok | :error | :crashed, table_ref: ref}
      [:smolquery, :seal, :segment]       %{bytes, rows}, meta %{table_ref: ref}
                                          — one sealed segment as written, after the
                                          merge and before registration (T-333)
      [:smolquery, :seal, :stuck]         %{consecutive}, meta %{table_ref: ref}
                                          — a failed attempt at or past the sealer's
                                          stuck threshold; alert on rate > 0 (T-293)
      [:smolquery, :buffer, :release_failure] %{consecutive}, meta %{table_ref: ref}
                                          — an oversized-claim release that could not
                                          replicate (T-294, T-297)
      [:smolquery, :buffer, :claim_failure] %{consecutive}, meta %{table_ref: ref}
                                          — a claim the replicas refused, counted
                                          consecutively; backs off between attempts and
                                          alerts like a release at the stuck threshold (T-450)
      [:smolquery, :compact, :swap]       %{replaced, duration_us},
                                          meta %{result: :ok | :error, table_ref: ref,
                                          level: :hour | :span}
      [:smolquery, :compact, :quarantine] %{count}, meta %{table_ref: ref, paths: [String.t()]}
                                          — a compaction group that failed identically
                                          5 times (a Scheduler.Quarantine constant, not a
                                          runtime setting) and stopped being planned on
                                          this node; alert on rate > 0 (T-310)
      [:smolquery, :compact, :backoff]    %{consecutive, wait_ms}, meta %{table_ref: ref}
                                          — a table whose compaction failed and is left
                                          out of the sweep for wait_ms, doubling per
                                          consecutive failure (T-458)
      [:smolquery, :compact, :conflict]   %{conflicts, wait_ms}, meta %{table_ref: ref}
                                          — a table whose swap lost its catalog commit to a
                                          concurrent write, left out for one sweep interval;
                                          conflicts counts them in a row (T-595)
      [:smolquery, :compact, :lane]       %{duration_us}, meta %{lane: :hour | :span | :fresh}
                                          — one per lane per compaction sweep (T-603), and one
                                          per fresh tick (T-627)
      [:smolquery, :force, :flush]        %{duration_us}, meta %{scope: :table | :all,
                                          result: :ok | :timeout | :error} — one per
                                          forced flush the API asked for (PL-84 D1)
      [:smolquery, :force, :compact]      %{duration_us}, meta %{result: :ok | :busy |
                                          :timeout | :unavailable} — one per forced
                                          compaction pass the API asked for (PL-84 D2)
      [:smolquery, :compact, :span_paused] %{count}, meta %{reason: :abandoned_spill |
                                          :spill_floor}
                                          — a sweep that ran its hour level only, because
                                          spilling was unsafe (T-601)
      [:smolquery, :hot_manifest, :change] %{entries},
                                          meta %{change: :added | :retired | :reaped |
                                          :recovered}
                                          — entries entering or leaving a node's manifest
                                          index; `added + recovered - reaped` is what it
                                          holds (T-320). Distinct from the two counters
                                          named for entries *served*
                                          (`..._entries_total{route}`) and entries *read*
                                          (`..._read_entries_total{op}`)
      [:smolquery, :hot_manifest, :compaction] %{duration_us, bytes_before, bytes_after,
                                          records}, meta %{table_ref: ref}
                                          — one manifest log rewritten to hold only what
                                          it still describes; `bytes_before - bytes_after`
                                          is the dead history reclaimed (T-319)
      [:smolquery, :hot_manifest, :read]  %{duration_us, entries},
                                          meta %{op: :entries | :entries_at | :newest |
                                          :pending | :claimable | :live_claim |
                                          :retired_before, manifest: table}
                                          — one scanning read of a node's manifest index,
                                          whoever made it (T-318); `manifest` is the
                                          index table read, so a handler on a node with
                                          several manifests can tell them apart (T-462)
      [:smolquery, :hot_server, :request] %{duration_us, response_bytes, entries},
                                          meta %{route: :manifest | :manifest_scoped |
                                          :segment | :unknown, method: String.t(),
                                          status: integer, table_ref: ref | nil}
                                          — one hot-tier read served to a sealer or a
                                          query planner (T-315). The method is the raw
                                          request method; this module narrows it to a
                                          closed set, the way it narrows the status

      [:smolquery, :catalog, :schema_change] %{count},
                                          meta %{table_ref: ref, change: :add_column | :drop_column,
                                          column: name, result: :ok}
                                          — a column added or dropped (PL-61); not a metric
                                          here, carried for the lifecycle bridge
      [:smolquery, :lifecycle, :broadcast] %{count},
                                          meta %{kind: :commit | :seal | :compaction |
                                          :schema_change}

  The per-table events carry `table_ref` in metadata for
  `Smolquery.Lifecycle`'s PubSub bridge; it is never a label here, so
  metric cardinality stays bounded by this file. The bridge's own
  broadcasts are counted back here per node, by kind — a closed set.
      [:smolquery, :retention, :sweep]    %{dropped, expired_snapshots}
      [:smolquery, :gc, :sweep]           %{swept, staged}
      [:smolquery, :s3, :request]         %{duration_us, bytes},
                                          meta %{op: :put | :get | :head | :list | :delete,
                                          status: integer | nil, result: :ok | :error}
                                          — one HTTP request to the sealed object store
                                          (T-379). bytes is the object size on a PUT, the bytes
                                          copied to disk on a GET, zero
                                          otherwise, and only for one that got a response. Req
                                          retries a get, list or head on a transient failure
                                          inside one request; a put or delete is one attempt
      [:smolquery, :query, :job]          %{duration_ms}, meta %{state: :done | :failed | :cancelled}
      [:smolquery, :query, :engine]       %{duration_us}, meta %{source: :warm | :cold | :failed}
                                          — one per job or shard engine acquired (PL-50)
      [:smolquery, :engine, :extension_load] %{duration_us, extensions}, meta %{check: :full | :once,
                                          result: :ok | :error}
                                          — one per connection that loaded extensions, timed
                                          after the node's queue (T-775)
      [:smolquery, :query, :file_cache, :decision]  %{uncached_bytes}, meta
                                          %{decision: :used | :bypassed | :off} — one per job
                                          that ran, done or failed, on a node with a file
                                          cache (T-629); a scattered job reports its shards'
                                          combined decision, without the coordinator's
                                          uncached_bytes (T-630)
      [:smolquery, :query, :file_cache, :shard]  %{}, meta %{decision: :used | :bypassed |
                                          :off} — one per scatter shard that answered on a
                                          node with a file cache, decided against that
                                          node's index (T-630)
      [:smolquery, :query, :file_cache, :sweep]  %{evicted_bytes, evicted_files} — one per
                                          FileCache sweep of the shared read cache (T-626)
      [:smolquery, :catalog, :op]         %{duration_us}, meta %{op: closed set, result: :ok | :error}
                                          — one per Smolquery.Catalog call; op is the callback (T-549)
      [:smolquery, :catalog, :statement]  %{duration_us}, meta %{kind: :query | :transaction |
                                          :stage | :move | :commit | :postgrex, result}
                                          — one per statement the DuckLake catalog sent its engine;
                                          stage, move and commit are the timed parts of the
                                          compaction swap (T-573, T-600); postgrex is a read
                                          sent over the Postgrex reader instead (T-608)
      [:smolquery, :catalog, :commit_attempt] %{count}, meta %{attempt: 1..5,
                                          result: :ok | :conflict | :error}
                                          — one per attempt of a DuckLake commit, retries included
      [:smolquery, :config_store, :op]    %{duration_us}, meta %{op: :setup | :fetch | :ensure | :advance,
                                          result: :ok | :not_found | :conflict | :error}
                                          — one per ring configuration store call over Postgrex:
                                          the Elixir-side control for the catalog's cost (T-552).
                                          Postgrex emits nothing per query; this span is the
                                          statement's only clock
      [:db_connection, :connection_error] %{count}, meta %{error: %DBConnection.ConnectionError{}}
                                          — DBConnection's own event, one per failed pool
                                          checkout on this node, whichever Postgrex pool
      [:smolquery, :query, :scatter]      %{shards, partial_bytes, peers, burst, burst_wait_ms},
                                          meta %{workers: [node()], burst_refused, backend}
                                          — one per query the distributed path answered (PL-49);
                                          peers and burst say where its shards ran (PL-77)
      [:smolquery, :query, :burst_refused] %{count}, meta %{reason}
                                          — one per job a burst refusal left on one engine: it
                                          has no scatter event to carry the reason (T-769)
      [:smolquery, :burst, :boot]         %{duration_ms}, meta %{outcome: :ok | :error, backend, runners}
                                          — one per runner the burst pool booted (PL-77)
      [:smolquery, :query, :span]         %{start_us, duration_us}, meta %{phase: closed set}
                                          — one per query phase (Smolquery.QueryService.Trace);
                                          not aggregated here, collected per job when tracing.
                                          start_us is raw monotonic time (usually negative);
                                          only a collected trace rebases it to an offset
  """

  use GenServer

  @table __MODULE__
  @handler_id "smolquery-metrics"

  @doc """
  Runs `fun`, then emits `event` with how long it took (T-380).

  The shared clock for every emitter whose shape is "time one call, emit one
  event": `duration_us` and `start_us` (raw monotonic time, for a trace to
  order spans by) are measured here, and `describe.(result)` supplies
  the rest — `{measurements, meta}` to merge in, which is how a response
  status or a byte count reaches the event, or `nil` to emit nothing for
  this result. A map in place of `describe` is static meta.

  The event is emitted whatever `fun` did. A return value — `{:ok, _}` or
  `{:error, _}` alike — reaches `describe` as is. A raise, throw, or exit
  reaches it as `{:raised, kind, reason}`; the event is emitted, then the
  exception continues with its stacktrace. A timed call missing from its
  own counters is the one failure a metrics pipe must not have, and a
  seal that raises before its PUT is still a failed request to the store.
  `Smolquery.QueryService.Trace.span/3` is this clock under a phase label.
  """
  @spec span(
          [atom(), ...],
          map() | (result | {:raised, :error | :exit | :throw, term()} -> {map(), map()}),
          (-> result)
        ) :: result
        when result: var
  def span(event, meta, fun) when is_map(meta),
    do: span(event, fn _outcome -> {%{}, meta} end, fun)

  def span(event, describe, fun) when is_function(describe, 1) and is_function(fun, 0) do
    started = System.monotonic_time(:microsecond)

    try do
      fun.()
    catch
      kind, reason ->
        emit(event, started, describe.({:raised, kind, reason}))

        :erlang.raise(kind, reason, __STACKTRACE__)
    else
      result ->
        emit(event, started, describe.(result))

        result
    end
  end

  @doc """
  `:ok` for `:ok` or `{:ok, _}`, `:error` for anything else — a span's
  `{:raised, kind, reason}` included — the `result` a span's describe puts
  in its metadata.
  """
  @spec outcome(term()) :: :ok | :error
  def outcome(:ok), do: :ok
  def outcome({:ok, _value}), do: :ok
  def outcome(_error_or_raised), do: :error

  @doc """
  `fun`'s result with the microseconds it took, on the monotonic clock: the
  measurement a reply carries when the caller, not the callee, emits the
  span (a scatter shard's timings, T-691).
  """
  @spec timed((-> result)) :: {non_neg_integer(), result} when result: var
  def timed(fun) when is_function(fun, 0) do
    started = System.monotonic_time(:microsecond)
    result = fun.()

    {System.monotonic_time(:microsecond) - started, result}
  end

  defp emit(event, started, {measurements, meta}) when is_map(measurements) and is_map(meta) do
    duration_us = System.monotonic_time(:microsecond) - started
    clock = %{start_us: started, duration_us: duration_us}

    :telemetry.execute(event, Map.merge(measurements, clock), meta)
  end

  @events [
    [:smolquery, :burst, :boot],
    [:smolquery, :api, :stop],
    [:smolquery, :clickhouse, :stop],
    [:smolquery, :clickhouse, :unanswered],
    [:smolquery, :clickhouse, :catalog_refresh],
    [:smolquery, :victoriametrics, :stop],
    [:smolquery, :victoriametrics, :samples],
    [:smolquery, :victoriametrics, :label_rows],
    [:smolquery, :victoriametrics, :query],
    [:smolquery, :ingest, :insert],
    [:smolquery, :buffer, :commit],
    [:smolquery, :buffer, :log_commit],
    [:smolquery, :buffer, :flush_trigger],
    [:smolquery, :buffer, :admission],
    [:smolquery, :buffer, :dedup],
    [:smolquery, :seal, :attempt],
    [:smolquery, :seal, :segment],
    [:smolquery, :seal, :stuck],
    [:smolquery, :buffer, :release_failure],
    [:smolquery, :buffer, :claim_failure],
    [:smolquery, :compact, :swap],
    [:smolquery, :compact, :quarantine],
    [:smolquery, :compact, :backoff],
    [:smolquery, :compact, :conflict],
    [:smolquery, :compact, :span_paused],
    [:smolquery, :compact, :lane],
    [:smolquery, :force, :flush],
    [:smolquery, :force, :compact],
    [:smolquery, :hot_manifest, :change],
    [:smolquery, :hot_manifest, :compaction],
    [:smolquery, :hot_manifest, :read],
    [:smolquery, :hot_server, :request],
    [:smolquery, :retention, :sweep],
    [:smolquery, :gc, :sweep],
    [:smolquery, :s3, :request],
    [:smolquery, :query, :job],
    [:smolquery, :query, :scatter],
    [:smolquery, :query, :burst_refused],
    [:smolquery, :query, :engine],
    [:smolquery, :query, :file_cache, :sweep],
    [:smolquery, :query, :file_cache, :decision],
    [:smolquery, :query, :file_cache, :shard],
    [:smolquery, :query, :engine_probe],
    [:smolquery, :engine, :extension_load],
    [:smolquery, :catalog, :op],
    [:smolquery, :catalog, :statement],
    [:smolquery, :catalog, :commit_attempt],
    [:smolquery, :config_store, :op],
    [:db_connection, :connection_error],
    [:smolquery, :lifecycle, :broadcast]
  ]

  @help %{
    "smolquery_api_requests_total" => "HTTP requests answered, by status class.",
    "smolquery_api_request_microseconds_bucket" =>
      "HTTP requests by duration, by route, cumulative in le at 5 ms, 25 ms, 100 ms, 250 ms, " <>
        "500 ms, 1 s, 2.5 s and 10 s, and for route=query at 50 ms to 60 s (T-625); counters, " <>
        "not a histogram. le=\"+Inf\" is the route's request count, so _microseconds_total " <>
        "over it is the route's mean (T-546).",
    "smolquery_clickhouse_requests_total" =>
      "ClickHouse HTTP edge requests answered, by status class.",
    "smolquery_clickhouse_request_microseconds_total" =>
      "Time spent answering ClickHouse HTTP edge requests, by kind: insert, query, ping or " <>
        "other (T-546).",
    "smolquery_clickhouse_request_microseconds_bucket" =>
      "ClickHouse HTTP edge requests by duration, by kind, cumulative in le at the API's " <>
        "bounds, the query bounds for kind=query (T-625); counters, not a histogram. " <>
        "le=\"+Inf\" is the kind's request count (T-546).",
    "smolquery_clickhouse_unanswered_total" =>
      "Statements the ClickHouse HTTP edge could not answer for a reason that is the dialect's, by ClickHouse error code.",
    "smolquery_clickhouse_catalog_refreshes_total" =>
      "Times the ClickHouse edge checked its system tables against the catalog, by result: " <>
        "unchanged is one schema-version read, rebuilt reads every table's schema.",
    "smolquery_clickhouse_catalog_refresh_microseconds_total" =>
      "Time the ClickHouse edge spent checking and rebuilding its system tables, by result. " <>
        "Every catalog statement waits behind it, so a rising rebuilt mean is a rising " <>
        "floor under each of them.",
    "smolquery_victoriametrics_requests_total" =>
      "VictoriaMetrics edge requests answered, by status class.",
    "smolquery_victoriametrics_request_microseconds_total" =>
      "Time spent answering VictoriaMetrics edge requests, by kind: write, query, labels, health or other.",
    "smolquery_victoriametrics_request_microseconds_bucket" =>
      "VictoriaMetrics edge requests by duration, by kind, cumulative in le at the API's " <>
        "bounds, the query bounds for kind=query (T-625); counters, not a histogram. " <>
        "le=\"+Inf\" is the kind's request count.",
    "smolquery_victoriametrics_samples_total" =>
      "Remote-write samples by result: written, or dropped as nan, histogram or exemplar, " <>
        "or refused with the block that carried them (PL-70).",
    "smolquery_victoriametrics_label_rows_total" =>
      "Rows the VictoriaMetrics edge wrote to the label table: about one a day for each " <>
        "series, and more after a restart or a loss. A steady rate near the sample rate " <>
        "is a sender of old samples, or more series than the node can remember.",
    "smolquery_victoriametrics_query_series_total" =>
      "Series the VictoriaMetrics edge's queries matched and read into the node (PL-70); " <>
        "per query against SMOLQUERY_VICTORIAMETRICS_MAX_SERIES.",
    "smolquery_victoriametrics_query_samples_total" =>
      "Raw samples the VictoriaMetrics edge's queries read into the node to compute rollups " <>
        "(PL-70); per query against SMOLQUERY_VICTORIAMETRICS_MAX_SAMPLES_PER_QUERY.",
    "smolquery_victoriametrics_query_microseconds_total" =>
      "Time the VictoriaMetrics edge's answered queries spent, by phase: fetch, each " <>
        "selector's grouped query and copying its samples into the node, and evaluate, " <>
        "parsing, the rollup sweep and evaluation in the node; rendering the JSON answer " <>
        "is in neither (T-567).",
    "smolquery_ingest_rows_accepted_total" => "Rows the ingest edge accepted and forwarded.",
    "smolquery_ingest_rows_rejected_total" => "Rows the ingest edge rejected in validation.",
    "smolquery_buffer_commits_total" => "Group commits, by result.",
    "smolquery_buffer_rows_committed_total" => "Rows made durable by group commits.",
    "smolquery_buffer_commit_microseconds_total" =>
      "Time spent in group commits; divide by commits for the mean.",
    "smolquery_buffer_log_commits_total" =>
      "Group commits of packed columns answered from the commit log, by result.",
    "smolquery_buffer_log_commit_microseconds_total" =>
      "Time spent in commits to the commit log; divide by log commits for the mean.",
    "smolquery_buffer_commit_phase_microseconds_total" =>
      "Time spent in each term of a group commit; divide by commits for the mean.",
    "smolquery_ingest_phase_microseconds_total" =>
      "Time the ingest edge spent parsing bytes and awaiting the buffer; divide by inserts.",
    "smolquery_ingest_inserts_total" => "Insert calls the ingest edge answered.",
    "smolquery_api_request_microseconds_total" =>
      "Time spent answering HTTP requests, by route: insert, query, job, catalog, connection, " <>
        "ops or other. Sum it over route and divide by requests for the mean of all (T-546).",
    "smolquery_buffer_admission_refused_rows_total" =>
      "Rows refused by Little's-law admission (PL-9).",
    "smolquery_buffer_backlog_refused_rows_total" =>
      "Rows refused because the node's unsealed hot tier is at its ceiling; a sustained " <>
        "rate means sealing is not draining this node (T-457).",
    "smolquery_buffer_dedup_rows_total" =>
      "Rows answered from the batch-id dedup index instead of rewritten (T-41).",
    "smolquery_seal_attempts_total" => "Seal attempts, by result.",
    "smolquery_seal_microseconds_total" =>
      "Time seal attempts ran, by result; divide by attempts for the mean (T-244).",
    "smolquery_seal_segments_total" =>
      "Micro-segments in seal attempts, by result; divide by attempts for the mean batch size (T-244).",
    "smolquery_seal_stuck_attempts_total" =>
      "Seal attempts that failed at or past the stuck threshold; a nonzero rate means a claim may never seal (T-293).",
    "smolquery_seal_release_failures_total" =>
      "Oversized-claim releases that could not replicate; a nonzero rate means sealing on a table is stalled (T-297).",
    "smolquery_seal_claim_failures_total" =>
      "Claims the replicas refused; a nonzero rate means the owner is backing off and the table's hot tier is not sealing (T-450).",
    "smolquery_compactions_total" => "Compaction swaps, by result and level (hour or span).",
    "smolquery_compaction_microseconds_total" =>
      "Time compaction attempts ran, by result and level; divide by compactions for the " <>
        "mean (T-244). Rate over wall time by level is each lane's share of a node (T-603).",
    "smolquery_compaction_segments_replaced_total" =>
      "Sealed segments replaced by compaction merges.",
    "smolquery_compaction_quarantined_segments_total" =>
      "Sealed segments quarantined after repeated compaction failures; a nonzero rate " <>
        "means a table needs an operator to drop or replace a segment (T-310).",
    "smolquery_compaction_backoffs_total" =>
      "Compactions of a table deferred after a failed one; a sustained rate means a " <>
        "table's merge keeps failing and the sweep is waiting longer between attempts (T-458).",
    "smolquery_compaction_span_paused_total" =>
      "Sweeps that ran the hour level only because spilling was unsafe, by reason: " <>
        "abandoned_spill (a recycled engine's merge still spills) or spill_floor (the spill " <>
        "filesystem is below compact_spill_floor_bytes) (T-601).",
    "smolquery_force_flushes_total" =>
      "Forced flushes, by scope (one table or all) and result (ok, timeout, error) (PL-84 D1).",
    "smolquery_force_compactions_total" =>
      "Forced compaction passes, by result: ok, busy (a forced pass of the table already " <>
        "waited on a node), timeout, unavailable, error (a pass could not run) (PL-84 D2).",
    "smolquery_force_compaction_microseconds_total" =>
      "Time forced compaction passes took, all storage nodes at once (PL-84 D2).",
    "smolquery_force_flush_microseconds_total" =>
      "Time forced flushes waited for their seals, by scope (PL-84 D1).",
    "smolquery_compaction_lane_microseconds_total" =>
      "Time each compaction lane took, by lane (hour or span per sweep, fresh per fresh tick), listing, sizing " <>
        "and planning included; rate over wall time is each lane's share of a node (T-603).",
    "smolquery_compaction_conflicts_total" =>
      "Compactions of a table that lost the catalog commit to a concurrent write, after the " <>
        "catalog's own retries; each waits one sweep interval and none counts toward the " <>
        "backoff (T-595).",
    "smolquery_hot_manifest_index_entries_total" =>
      "Entries entering and leaving a node's manifest index, by change. " <>
        "`added + recovered - reaped` is the resident entry count — the index's real " <>
        "size, and nothing else reports it. `retired` below `added` means sealing is " <>
        "not keeping up, which is the one condition under which nothing is ever reaped " <>
        "(T-320).",
    "smolquery_hot_manifest_compactions_total" =>
      "Manifest logs rewritten to hold only what they still describe (T-319). Its rate " <>
        "is how often the trigger fires; a rate that tracks the commit rate means " <>
        "`manifest_compact_ratio` is too low to be damping anything.",
    "smolquery_hot_manifest_compaction_microseconds_total" =>
      "Time spent rewriting manifest logs; divide by compactions for the mean. The " <>
        "rewrite is proportional to the live set, not to the log, so a rising mean " <>
        "means backlogs are deepening rather than that logs are.",
    "smolquery_hot_manifest_compaction_bytes_reclaimed_total" =>
      "Dead log history reclaimed by compaction. This is the disk, and the boot-time " <>
        "replay, that would otherwise accumulate for the lifetime of the node — a flat " <>
        "series alongside a live commit rate means compaction has stopped running.",
    "smolquery_hot_manifest_reads_total" =>
      "Scanning reads of a node's manifest index, by op (T-318).",
    "smolquery_hot_manifest_read_microseconds_total" =>
      "Time spent in scanning manifest reads, by op; divide by reads for the mean. " <>
        "`live_claim` and `retired_before` run on every maintenance tick, so their rate " <>
        "is what the buffer's write path pays to consult its own index.",
    "smolquery_hot_manifest_read_entries_total" =>
      "Entries scanning manifest reads answered with, by op; divide by that op's reads " <>
        "for the mean. At op=\"entries\" that mean is the unsealed backlog depth; at " <>
        "op=\"live_claim\" it is the mean claim size. `live_claim` and `retired_before` " <>
        "are constant-time — a rising duration there means the index changed shape, not " <>
        "that it grew.",
    "smolquery_hot_server_requests_total" =>
      "Hot-tier reads served, by route, method and status class (T-315).",
    "smolquery_hot_server_microseconds_total" =>
      "Time spent serving hot-tier reads, by route and method; divide by requests for " <>
        "the mean. Its rate is also the mean concurrency, which is why there is no " <>
        "in-flight gauge.",
    "smolquery_hot_server_response_bytes_total" =>
      "Bytes hot-tier reads produced, by route and method; a HEAD counts none, though " <>
        "it still pays the duration. The series that prices a manifest read against a " <>
        "segment read (T-315).",
    "smolquery_hot_manifest_entries_total" =>
      "Micro-segment entries hot-tier manifest reads answered with, by route and " <>
        "method; divide by those requests for the mean. On the unscoped route that " <>
        "mean is the unsealed backlog depth (T-315).",
    "smolquery_hot_server_range_responses_total" =>
      "Hot-tier segment reads answered with a 206; one DuckDB input is several (T-315).",
    "smolquery_retention_segments_dropped_total" => "Sealed segments dropped past their TTL.",
    "smolquery_snapshots_expired_total" => "Catalog snapshots expired by retention sweeps.",
    "smolquery_gc_segments_swept_total" => "Uncommitted sealed segments GC deleted.",
    "smolquery_gc_staged_files_swept_total" => "Leaked staging files GC deleted.",
    "smolquery_s3_requests_total" =>
      "HTTP requests to the sealed object store, by op and status class; class " <>
        "\"error\" is a request that got no response (T-379).",
    "smolquery_s3_request_microseconds_total" =>
      "Time spent waiting on the sealed object store, by op; divide by requests for " <>
        "the mean. Req retries a get, list or head on a transient failure inside one " <>
        "request; a put or delete is one attempt (T-379).",
    "smolquery_s3_request_bytes_total" =>
      "Object bytes a put offered the sealed object store and got a response for, or a get " <>
        "copied to disk, by op; one with no response counts none (T-379).",
    "smolquery_s3_request_microseconds_bucket" =>
      "Object-store requests by duration, by op, cumulative in le at 10 ms, 50 ms, 250 ms, " <>
        "1 s, and 5 s; counters, not a histogram (T-379).",
    "smolquery_query_jobs_total" => "Query jobs reaching a terminal state, by state.",
    "smolquery_lifecycle_broadcasts_total" =>
      "Lifecycle events this node broadcast over PubSub, by kind (T-295).",
    "smolquery_query_job_milliseconds_total" =>
      "Time query jobs ran; divide by jobs for the mean.",
    "smolquery_query_file_cache_jobs_total" =>
      "Query jobs on a node with a file cache, by decision: used, bypassed (a cold scan over " <>
        "the bypass threshold) or off (the job asked) (T-629). A scattered job counts its " <>
        "shards' combined decision: used when any shard read through its cache (T-630).",
    "smolquery_query_file_cache_shards_total" =>
      "Scatter shards on a node with a file cache, by the decision the shard made against " <>
        "its own node's cache: used, bypassed or off (T-630).",
    "smolquery_query_file_cache_evicted_bytes_total" =>
      "Bytes the shared sealed-tier read cache deleted to stay under its cap (T-626).",
    "smolquery_query_file_cache_evicted_files_total" =>
      "Cache blocks the shared sealed-tier read cache deleted to stay under its cap (T-626).",
    "smolquery_query_engines_total" =>
      "Job engines acquired, by source: warm from the pool, started cold, or failed to start (PL-50).",
    "smolquery_query_engine_microseconds_total" =>
      "Time spent acquiring job engines, by source; divide by engines of the same source for " <>
        "the mean (T-548).",
    "smolquery_query_engine_probes_total" =>
      "Warm engines the pool probed, by outcome: ok, or stale and replaced (T-548).",
    "smolquery_query_engine_probe_microseconds_total" =>
      "Time the pool spent probing warm engines, by outcome; divide by probes for the mean.",
    "smolquery_engine_extension_loads_total" =>
      "Times a connection loaded its DuckDB extensions, by check (full: DuckDB checked the " <>
        "signature of every file; once: it had checked them before) and result (T-775).",
    "smolquery_engine_extension_load_microseconds_total" =>
      "Time spent loading DuckDB extensions, by check and result, without the wait for the " <>
        "node's queue; divide by loads for the mean (T-775).",
    "smolquery_catalog_ops_total" =>
      "Catalog operations asked of the lake, by op and result (T-549).",
    "smolquery_catalog_op_microseconds_total" =>
      "Time catalog operations took, by op and result; divide by ops for the mean (T-549).",
    "smolquery_catalog_op_microseconds_bucket" =>
      "Catalog operations by duration, by op and result, cumulative in le at 1 ms, 5 ms, " <>
        "25 ms, 100 ms, 250 ms, 1 s, 5 s, 30 s and 60 s; the last bound sits above the engine's " <>
        "30 s timeout so a statement that timed out lands in it; counters, not a histogram (T-549).",
    "smolquery_catalog_statements_total" =>
      "Statements the DuckLake catalog sent its engine, by kind (query or transaction) and " <>
        "result; over ops, what one op costs in statements (T-549). Kinds stage, move and " <>
        "commit are the parts of the compaction swap; move and commit are counted inside its " <>
        "transaction (T-573, T-600). Kind postgrex is a metadata read sent over Postgrex " <>
        "instead of the engine (T-608).",
    "smolquery_catalog_commit_attempts_total" =>
      "Attempts at a DuckLake commit, by attempt number and result: ok, conflict (retried " <>
        "until the fifth) or error. Conflicts over ok is the conflict rate (T-573).",
    "smolquery_catalog_statement_microseconds_total" =>
      "Time catalog statements took, by kind and result; divide by statements for the mean.",
    "smolquery_catalog_statement_microseconds_bucket" =>
      "Catalog statements by duration, by kind and result, cumulative in le at the op " <>
        "bucket's bounds; " <>
        "the closest in-app proxy for one DuckDB transaction against the metadata database.",
    "smolquery_config_store_ops_total" =>
      "Ring configuration store calls Elixir made to the catalog database over Postgrex, " <>
        "by op and result: ok, not_found, conflict or error (T-552).",
    "smolquery_config_store_op_microseconds_total" =>
      "Time those calls took, by op and result; divide by ops for the mean. The catalog " <>
        "statement mean over this one is what the same database costs through DuckDB (T-552).",
    "smolquery_config_store_op_microseconds_bucket" =>
      "Ring configuration store calls by duration, by op and result, cumulative in le at " <>
        "250 us, 500 us, 1 ms, 5 ms, 25 ms, 100 ms, 250 ms, 1 s and 30 s; the last bound sits " <>
        "above Postgrex's 15 s timeout so a call that timed out lands in it; counters, not a " <>
        "histogram (T-552).",
    "smolquery_catalog_database_checkout_errors_total" =>
      "Postgrex pool checkouts against the catalog database that failed, by reason: " <>
        "queue_timeout when every connection was busy, error when the pool was disconnected " <>
        "(T-552). Every Postgrex pool on the node counts here, the node-discovery one included.",
    "smolquery_query_scattered_total" =>
      "Queries answered by the distributed scatter/gather path (PL-49).",
    "smolquery_query_scatter_shards_total" =>
      "Shards executed by scattered queries; divide by scattered for the mean fan-out.",
    "smolquery_query_scatter_partial_bytes_total" =>
      "Partial-result bytes scattered queries merged; the network bill once workers are remote.",
    "smolquery_query_scatter_peers_total" =>
      "Shards of scattered queries that ran on the cluster's own nodes (PL-77).",
    "smolquery_query_scatter_burst_total" =>
      "Shards of scattered queries that ran on burst runners (PL-77); divide by scattered " <>
        "queries with burst for the mean fan-out.",
    "smolquery_query_burst_wait_ms_total" =>
      "Milliseconds scattered queries spent waiting for their slowest runner outside the " <>
        "worker: the lease, the boot when the pool grew, and the wire (PL-77).",
    "smolquery_query_burst_refused_total" =>
      "Queries that asked for burst and got no runner, by reason: under_threshold, no_pool, " <>
        "same_machine, too_few_files, or runners_unreachable (PL-77). A scattered query counts " <>
        "here. A query left on one engine counts when it asked for more than the node could " <>
        "give; auto under the threshold on one query node does not (T-769).",
    "smolquery_burst_boots_total" =>
      "Runners the burst pool booted, by outcome: ok when the runner connected, error when " <>
        "the boot failed or timed out (PL-77).",
    "smolquery_burst_boot_ms_total" =>
      "Milliseconds the burst pool spent booting runners; divide by boots for the mean cold start.",
    "smolquery_buffer_commit_bytes_total" =>
      "Wire bytes in committed group commits; what flush_max_bytes gates on (T-333).",
    "smolquery_buffer_commit_scanned_columns_total" =>
      "Columns a committed group commit's writer counted with a scan of the file it wrote, " <>
        "as the COPY's stats for them were missing or unreadable; MAP columns are expected " <>
        "here, others are not.",
    "smolquery_buffer_commit_rows_bucket" =>
      "Committed group commits by row count, cumulative in le; counters, not a histogram.",
    "smolquery_buffer_flush_trigger_total" =>
      "Group-commit windows closed, by which threshold or event closed them (T-333).",
    "smolquery_seal_segment_bytes_total" =>
      "Compressed Parquet bytes the seal merge wrote; divide by segments for the mean.",
    "smolquery_seal_segment_rows_total" => "Rows the seal merge wrote into sealed segments."
  }

  # Bounds for `smolquery_buffer_commit_rows_bucket`, ascending. A closed list
  # here is what bounds the family's cardinality, the same rule every label in
  # this module follows.
  @commit_row_buckets [1_000, 4_000, 16_000, 64_000]

  @s3_latency_buckets [10_000, 50_000, 250_000, 1_000_000, 5_000_000]

  @catalog_latency_buckets [
    1_000,
    5_000,
    25_000,
    100_000,
    250_000,
    1_000_000,
    5_000_000,
    30_000_000,
    60_000_000
  ]

  @catalog_ops Smolquery.Catalog.behaviour_info(:callbacks) |> Keyword.keys() |> Enum.uniq()

  @config_store_latency_buckets [
    250,
    500,
    1_000,
    5_000,
    25_000,
    100_000,
    250_000,
    1_000_000,
    30_000_000
  ]

  @config_store_ops Smolquery.Cluster.ConfigStore.behaviour_info(:callbacks)
                    |> Keyword.keys()
                    |> List.delete(:start_link)

  # Bounds for the HTTP edges' `_request_microseconds_bucket`, ascending.
  # Closest together where the buffer's commit windows put an insert's ack:
  # `flush_idle_interval_ms` and `flush_interval_ms` sit between 250 ms and 1 s.
  @http_latency_buckets [
    5_000,
    25_000,
    100_000,
    250_000,
    500_000,
    1_000_000,
    2_500_000,
    10_000_000
  ]

  # Bounds for the query series of the same families: the API's `query`
  # route and the ClickHouse and VictoriaMetrics edges' `query` kind (T-625).
  # With only 2.5 s and 10 s above 1 s, `histogram_quantile` read every query
  # tail past 2.5 s as about 9.7 s and none past 10 s at all. The top bounds
  # follow the caps: the VictoriaMetrics edge stops a query at
  # `max_query_duration_ms` (30 s), and an API query runs to its `timeoutMs`,
  # 60 s by default. A ClickHouse query past 60 s counts only in `+Inf`.
  @query_latency_buckets [
    50_000,
    100_000,
    250_000,
    500_000,
    750_000,
    1_000_000,
    1_500_000,
    2_000_000,
    3_000_000,
    5_000_000,
    7_500_000,
    10_000_000,
    15_000_000,
    20_000_000,
    30_000_000,
    60_000_000
  ]

  # The API's routes by the controller that serves them: a closed set, so a
  # path parameter can never become a label. A controller not listed is
  # `other`, and so is a request no route matched.
  @api_routes %{
    "InsertController" => :insert,
    "QueryController" => :query,
    "JobController" => :job,
    "DatasetController" => :catalog,
    "TableController" => :catalog,
    "ColumnController" => :catalog,
    "SegmentController" => :catalog,
    "FlushController" => :ops,
    "CompactController" => :ops,
    "BackgroundController" => :ops,
    "ConnectionController" => :connection,
    "HealthController" => :ops,
    "MetricsController" => :ops,
    "DocsController" => :ops
  }

  # The closed set of window-close reasons `TableBuffer` names. An unrecognised
  # one counts as `:unknown` rather than creating a series, so the label can
  # never be widened by anything but this list.
  @flush_reasons ~w(rows bytes interval idle returned ready schema flush drain shutdown)a

  @victoriametrics_sample_results ~w(written nan histogram exemplar refused)

  @info %{
    "smolquery_buffer_shape_info" =>
      "The buffer path this node resolved at boot; always 1, read the labels.",
    "smolquery_ingest_shape_info" =>
      "The ingest path this node resolved at boot; always 1, read the labels.",
    "smolquery_storage_shape_info" =>
      "The seal and merge budgets this node resolved at boot; always 1, read the labels."
  }

  # The second exception to counters-only: memory readings are levels, not
  # events, and a counter cannot say "1.3 GiB". Written by
  # `Smolquery.MemoryMetrics` on its sampling interval (T-451), and by
  # `Smolquery.BufferService.HotManifest` on every change to the node's
  # unsealed depth (T-457), with the ceiling that depth is refused at written
  # once by `Smolquery.DeployedShape`, and by
  # `SmolqueryVictoriaMetrics.DescribedSeries` every ten seconds. Cardinality is
  # the closed `kind` set below.
  # `smolquery_memory_cgroup_events_total` is the kernel's own cumulative
  # counter, set rather than incremented, and rendered as the counter it is.
  @gauges %{
    "smolquery_memory_cgroup_bytes" =>
      "What the cgroup charges this container, by kind (current, anon, file, slab).",
    "smolquery_memory_cgroup_peak_bytes" =>
      "The highest cgroup charge sampled in the last 60 s; what a scrape interval misses.",
    "smolquery_memory_cgroup_limit_bytes" => "The cgroup memory limit the container runs under.",
    "smolquery_memory_rss_bytes" => "This OS process's resident set.",
    "smolquery_memory_rss_peak_bytes" => "The highest resident set sampled in the last 60 s.",
    "smolquery_memory_beam_bytes" =>
      "The BEAM's own accounting, by kind (total, processes, binary, ets).",
    "smolquery_buffer_unsealed_entries" =>
      "Unsealed micro-segments this buffer node holds across every table; what a restart must adopt (T-457).",
    "smolquery_buffer_unsealed_bytes" =>
      "Bytes of unsealed micro-segments this buffer node holds across every table (T-457).",
    "smolquery_buffer_unsealed_entries_limit" =>
      "The unsealed entry count at which this buffer node refuses commits (T-457).",
    "smolquery_victoriametrics_described_series" =>
      "Series this node knows to have a durable label row.",
    "smolquery_victoriametrics_label_cache_runs" =>
      "Label sets whose series id this node remembers.",
    "smolquery_victoriametrics_label_cache_bytes" =>
      "Bytes of the label sets whose series id this node remembers, with their index.",
    "smolquery_victoriametrics_label_check_age_seconds" =>
      "Time since this node last compared its described series with the label table, or " <>
        "since it started. Grows while the node writes nothing, and when the check fails.",
    "smolquery_query_file_cache_bytes" =>
      "Bytes in the shared sealed-tier read cache after its last sweep (T-626).",
    "smolquery_compaction_listed_files" =>
      "Live files across the tables the compaction scheduler listed in its last sweep (T-603).",
    "smolquery_compaction_listed_files_max" =>
      "Live files of the largest table the compaction scheduler listed in its last sweep " <>
        "(T-603); a count that only grows is a table falling behind.",
    "smolquery_compaction_spill_free_bytes" =>
      "Free bytes on the spill filesystem, read at the start of each compaction sweep (T-603).",
    "smolquery_compaction_lane_tables" =>
      "Tables the last sweep's span lane left, by state: waiting (not reached within " <>
        "compact_span_budget_ms) or cooling (backing off span failures) (T-603)."
  }

  @kernel_counters %{
    "smolquery_memory_cgroup_events_total" =>
      "The cgroup's cumulative ceiling hits (max) and kernel OOM kills (oom_kill), as the kernel counts them."
  }

  @doc """
  Sets a memory series to `value` — a level, replacing the last reading.

  Like `put_info/2`, a metrics write must never take down its caller: a
  missing table is `:ok`.
  """
  @spec put_gauge(String.t(), keyword(), number()) :: :ok
  def put_gauge(name, labels, value) when is_binary(name) and is_list(labels) do
    :ets.insert(@table, {{name, labels}, value})

    :ok
  rescue
    ArgumentError -> :ok
  end

  @doc """
  Records a service's resolved configuration as an `_info` gauge.

  The one exception to counters-only, and it is the Prometheus convention for
  exactly this case: a series pinned at 1 whose *labels* are the payload. It
  answers "what shape did this node come up in", which no counter can, and
  which a throughput regression turns out to be most of the time.

  Cardinality stays bounded the same way the rest of this file bounds it —
  callers pass resolved configuration, a closed set per deployment, and
  re-registering the same name replaces rather than accumulates. Written by
  `Smolquery.DeployedShape` at boot; nothing else should call it.

  A metrics write must never take down its caller, so a missing table (no
  aggregator running, which is normal in unit tests) is `:ok`, not a raise.
  """
  @spec put_info(String.t(), keyword()) :: :ok
  def put_info(name, labels) when is_binary(name) and is_list(labels) do
    :ets.insert(@table, {{name, labels}, 1})

    :ok
  rescue
    ArgumentError -> :ok
  end

  @doc """
  Starts the aggregator: the counter table, and the handlers feeding it.
  """
  @spec start_link(term()) :: GenServer.on_start()
  def start_link(_opts) do
    GenServer.start_link(__MODULE__, nil, name: __MODULE__)
  end

  @impl GenServer
  def init(nil) do
    :ets.new(@table, [:ordered_set, :public, :named_table, write_concurrency: true])

    # Detach before attaching, so a restart works. `terminate/2` runs only on a
    # graceful stop — this process does not trap exits, so a supervisor
    # shutdown or a crash leaves the handler attached. `attach_many/4` then
    # answers `{:error, :already_exists}`, the `:ok =` raises, and the restart
    # fails identically forever: one crash here would end this node's metrics
    # for good, and take the application down with it once the supervisor ran
    # out of restart intensity. Detaching an absent handler is a no-op.
    :telemetry.detach(@handler_id)
    :ok = :telemetry.attach_many(@handler_id, @events, &__MODULE__.handle_event/4, nil)

    {:ok, nil}
  end

  @impl GenServer
  def terminate(_reason, _state), do: :telemetry.detach(@handler_id)

  @doc """
  The current counters as Prometheus text exposition.
  """
  @spec render() :: String.t()
  def render do
    series = :ets.tab2list(@table)

    grouped = Enum.group_by(series, fn {{name, _labels}, _value} -> name end)

    grouped
    |> Enum.sort()
    |> Enum.map_join(fn {name, rows} ->
      help =
        Map.get(@help, name) || Map.get(@info, name) || Map.get(@gauges, name) ||
          Map.get(@kernel_counters, name) || name

      type =
        if Map.has_key?(@info, name) or Map.has_key?(@gauges, name), do: "gauge", else: "counter"

      header = "# HELP #{name} #{help}\n# TYPE #{name} #{type}\n"

      lines =
        Enum.map_join(rows, fn {{_name, labels}, value} ->
          "#{name}#{format_labels(labels)} #{value}\n"
        end)

      header <> lines
    end)
  end

  @doc false
  def handle_event([:smolquery, :api, :stop], measurements, %{conn: conn}, nil) do
    bump({"smolquery_api_requests_total", [class: status_class(conn.status)]}, 1)

    route = api_route(conn)

    timed(
      "smolquery_api_request_microseconds",
      [route: route],
      measurements,
      latency_buckets(route)
    )
  end

  def handle_event([:smolquery, :clickhouse, :stop], measurements, %{conn: conn}, nil) do
    bump({"smolquery_clickhouse_requests_total", [class: status_class(conn.status)]}, 1)

    kind = clickhouse_kind(conn)

    timed(
      "smolquery_clickhouse_request_microseconds",
      [kind: kind],
      measurements,
      latency_buckets(kind)
    )
  end

  def handle_event([:smolquery, :clickhouse, :unanswered], _measurements, %{code: code}, nil) do
    bump({"smolquery_clickhouse_unanswered_total", [code: Integer.to_string(code)]}, 1)
  end

  def handle_event([:smolquery, :clickhouse, :catalog_refresh], measurements, meta, nil) do
    labels = [result: Map.get(meta, :result, :unknown)]

    bump({"smolquery_clickhouse_catalog_refreshes_total", labels}, 1)

    bump(
      {"smolquery_clickhouse_catalog_refresh_microseconds_total", labels},
      Map.get(measurements, :duration_us, 0)
    )
  end

  def handle_event([:smolquery, :victoriametrics, :stop], measurements, %{conn: conn}, nil) do
    bump({"smolquery_victoriametrics_requests_total", [class: status_class(conn.status)]}, 1)

    kind = victoriametrics_kind(conn)

    timed(
      "smolquery_victoriametrics_request_microseconds",
      [kind: kind],
      measurements,
      latency_buckets(kind)
    )
  end

  def handle_event(
        [:smolquery, :victoriametrics, :samples],
        %{count: count},
        %{result: result},
        nil
      )
      when result in @victoriametrics_sample_results and is_integer(count) do
    bump({"smolquery_victoriametrics_samples_total", [result: result]}, count)
  end

  def handle_event([:smolquery, :victoriametrics, :label_rows], %{count: count}, _meta, nil),
    do: bump({"smolquery_victoriametrics_label_rows_total", []}, count)

  def handle_event([:smolquery, :victoriametrics, :query], measurements, _meta, nil) do
    bump({"smolquery_victoriametrics_query_series_total", []}, Map.get(measurements, :series, 0))

    bump(
      {"smolquery_victoriametrics_query_samples_total", []},
      Map.get(measurements, :samples, 0)
    )

    fetch_us = Map.get(measurements, :fetch_us, 0)
    evaluate_us = max(Map.get(measurements, :duration_us, 0) - fetch_us, 0)
    bump({"smolquery_victoriametrics_query_microseconds_total", [phase: "fetch"]}, fetch_us)
    bump({"smolquery_victoriametrics_query_microseconds_total", [phase: "evaluate"]}, evaluate_us)
  end

  def handle_event([:smolquery, :ingest, :insert], measurements, _meta, nil) do
    bump({"smolquery_ingest_rows_accepted_total", []}, Map.get(measurements, :accepted, 0))
    bump({"smolquery_ingest_rows_rejected_total", []}, Map.get(measurements, :rejected, 0))
    bump({"smolquery_ingest_inserts_total", []}, 1)

    for phase <- ~w(parse write)a do
      bump(
        {"smolquery_ingest_phase_microseconds_total", [phase: phase]},
        Map.get(measurements, :"#{phase}_us", 0)
      )
    end
  end

  def handle_event([:smolquery, :buffer, :commit], measurements, meta, nil) do
    bump({"smolquery_buffer_commits_total", [result: result(meta)]}, 1)
    bump({"smolquery_buffer_rows_committed_total", []}, committed(measurements, :rows, meta))
    bump({"smolquery_buffer_commit_bytes_total", []}, committed(measurements, :bytes, meta))

    bump(
      {"smolquery_buffer_commit_scanned_columns_total", []},
      committed(measurements, :scanned_columns, meta)
    )

    bucket_commit_rows(measurements, meta)

    bump(
      {"smolquery_buffer_commit_microseconds_total", []},
      Map.get(measurements, :duration_us, 0)
    )

    for phase <- ~w(accumulate queue encode manifest replicate)a do
      bump(
        {"smolquery_buffer_commit_phase_microseconds_total", [phase: phase]},
        Map.get(measurements, :"#{phase}_us", 0)
      )
    end
  end

  def handle_event([:smolquery, :buffer, :log_commit], measurements, meta, nil) do
    bump({"smolquery_buffer_log_commits_total", [result: result(meta)]}, 1)

    bump(
      {"smolquery_buffer_log_commit_microseconds_total", []},
      Map.get(measurements, :duration_us, 0)
    )
  end

  def handle_event([:smolquery, :buffer, :flush_trigger], _measurements, meta, nil) do
    bump({"smolquery_buffer_flush_trigger_total", [reason: flush_reason(meta)]}, 1)
  end

  def handle_event([:smolquery, :buffer, :admission], measurements, %{outcome: :backlog}, nil) do
    bump({"smolquery_buffer_backlog_refused_rows_total", []}, Map.get(measurements, :rows, 0))
  end

  def handle_event([:smolquery, :buffer, :admission], measurements, _meta, nil) do
    bump({"smolquery_buffer_admission_refused_rows_total", []}, Map.get(measurements, :rows, 0))
  end

  def handle_event([:smolquery, :buffer, :dedup], measurements, _meta, nil) do
    bump({"smolquery_buffer_dedup_rows_total", []}, Map.get(measurements, :rows, 0))
  end

  def handle_event([:smolquery, :seal, :attempt], measurements, meta, nil) do
    bump({"smolquery_seal_attempts_total", [result: result(meta)]}, 1)

    bump(
      {"smolquery_seal_microseconds_total", [result: result(meta)]},
      Map.get(measurements, :duration_us, 0)
    )

    bump(
      {"smolquery_seal_segments_total", [result: result(meta)]},
      Map.get(measurements, :segments, 0)
    )
  end

  def handle_event([:smolquery, :seal, :segment], measurements, _meta, nil) do
    bump({"smolquery_seal_segment_bytes_total", []}, Map.get(measurements, :bytes, 0))
    bump({"smolquery_seal_segment_rows_total", []}, Map.get(measurements, :rows, 0))
  end

  def handle_event([:smolquery, :seal, :stuck], _measurements, _meta, nil) do
    bump({"smolquery_seal_stuck_attempts_total", []}, 1)
  end

  def handle_event([:smolquery, :buffer, :release_failure], _measurements, _meta, nil) do
    bump({"smolquery_seal_release_failures_total", []}, 1)
  end

  def handle_event([:smolquery, :buffer, :claim_failure], _measurements, _meta, nil) do
    bump({"smolquery_seal_claim_failures_total", []}, 1)
  end

  def handle_event([:smolquery, :compact, :swap], measurements, meta, nil) do
    labels = [result: result(meta), level: compact_level(meta)]
    bump({"smolquery_compactions_total", labels}, 1)

    bump(
      {"smolquery_compaction_microseconds_total", labels},
      Map.get(measurements, :duration_us, 0)
    )

    bump(
      {"smolquery_compaction_segments_replaced_total", []},
      Map.get(measurements, :replaced, 0)
    )
  end

  def handle_event([:smolquery, :compact, :quarantine], _measurements, meta, nil) do
    bump(
      {"smolquery_compaction_quarantined_segments_total", []},
      length(Map.get(meta, :paths, []))
    )
  end

  def handle_event([:smolquery, :compact, :backoff], _measurements, _meta, nil) do
    bump({"smolquery_compaction_backoffs_total", []}, 1)
  end

  def handle_event([:smolquery, :compact, :conflict], _measurements, _meta, nil) do
    bump({"smolquery_compaction_conflicts_total", []}, 1)
  end

  def handle_event([:smolquery, :compact, :lane], measurements, meta, nil) do
    bump(
      {"smolquery_compaction_lane_microseconds_total",
       [lane: compact_level(%{level: Map.get(meta, :lane)})]},
      Map.get(measurements, :duration_us, 0)
    )
  end

  def handle_event([:smolquery, :force, :flush], measurements, meta, nil) do
    scope = force_scope(meta)

    bump({"smolquery_force_flushes_total", [scope: scope, result: force_result(meta)]}, 1)

    bump(
      {"smolquery_force_flush_microseconds_total", [scope: scope]},
      Map.get(measurements, :duration_us, 0)
    )
  end

  def handle_event([:smolquery, :force, :compact], measurements, meta, nil) do
    bump({"smolquery_force_compactions_total", [result: compact_force_result(meta)]}, 1)

    bump(
      {"smolquery_force_compaction_microseconds_total", []},
      Map.get(measurements, :duration_us, 0)
    )
  end

  def handle_event([:smolquery, :compact, :span_paused], _measurements, meta, nil) do
    bump({"smolquery_compaction_span_paused_total", [reason: span_paused_reason(meta)]}, 1)
  end

  def handle_event([:smolquery, :hot_manifest, :change], measurements, meta, nil) do
    bump(
      {"smolquery_hot_manifest_index_entries_total", [change: Map.get(meta, :change, :unknown)]},
      Map.get(measurements, :entries, 0)
    )
  end

  def handle_event([:smolquery, :hot_manifest, :compaction], measurements, _meta, nil) do
    bump({"smolquery_hot_manifest_compactions_total", []}, 1)

    bump(
      {"smolquery_hot_manifest_compaction_microseconds_total", []},
      Map.get(measurements, :duration_us, 0)
    )

    bump(
      {"smolquery_hot_manifest_compaction_bytes_reclaimed_total", []},
      max(Map.get(measurements, :bytes_before, 0) - Map.get(measurements, :bytes_after, 0), 0)
    )
  end

  def handle_event([:smolquery, :hot_manifest, :read], measurements, meta, nil) do
    labels = [op: Map.get(meta, :op, :unknown)]

    bump({"smolquery_hot_manifest_reads_total", labels}, 1)

    bump(
      {"smolquery_hot_manifest_read_microseconds_total", labels},
      Map.get(measurements, :duration_us, 0)
    )

    bump(
      {"smolquery_hot_manifest_read_entries_total", labels},
      Map.get(measurements, :entries, 0)
    )
  end

  def handle_event([:smolquery, :hot_server, :request], measurements, meta, nil) do
    labels = [route: Map.get(meta, :route, :unknown), method: hot_method(meta)]

    bump(
      {"smolquery_hot_server_requests_total", labels ++ [class: hot_class(meta)]},
      1
    )

    bump(
      {"smolquery_hot_server_microseconds_total", labels},
      Map.get(measurements, :duration_us, 0)
    )

    bump(
      {"smolquery_hot_server_response_bytes_total", labels},
      Map.get(measurements, :response_bytes, 0)
    )

    bump(
      {"smolquery_hot_manifest_entries_total", labels},
      Map.get(measurements, :entries, 0)
    )

    bump({"smolquery_hot_server_range_responses_total", []}, ranged(meta))
  end

  def handle_event([:smolquery, :retention, :sweep], measurements, _meta, nil) do
    bump({"smolquery_retention_segments_dropped_total", []}, Map.get(measurements, :dropped, 0))
    bump({"smolquery_snapshots_expired_total", []}, Map.get(measurements, :expired_snapshots, 0))
  end

  def handle_event([:smolquery, :gc, :sweep], measurements, _meta, nil) do
    bump({"smolquery_gc_segments_swept_total", []}, Map.get(measurements, :swept, 0))
    bump({"smolquery_gc_staged_files_swept_total", []}, Map.get(measurements, :staged, 0))
  end

  def handle_event([:smolquery, :s3, :request], measurements, meta, nil) do
    op = s3_op(meta)
    duration_us = Map.get(measurements, :duration_us, 0)

    bump({"smolquery_s3_requests_total", [op: op, class: s3_class(meta)]}, 1)
    bump({"smolquery_s3_request_microseconds_total", [op: op]}, duration_us)
    bump({"smolquery_s3_request_bytes_total", [op: op]}, Map.get(measurements, :bytes, 0))
    bucket_s3_latency(op, duration_us)
  end

  def handle_event([:smolquery, :query, :job], measurements, meta, nil) do
    bump({"smolquery_query_jobs_total", [state: Map.get(meta, :state, :unknown)]}, 1)
    bump({"smolquery_query_job_milliseconds_total", []}, Map.get(measurements, :duration_ms, 0))
  end

  def handle_event([:smolquery, :query, :file_cache, :decision], _measurements, meta, nil) do
    bump({"smolquery_query_file_cache_jobs_total", [decision: cache_decision(meta)]}, 1)
  end

  def handle_event([:smolquery, :query, :file_cache, :shard], _measurements, meta, nil) do
    bump({"smolquery_query_file_cache_shards_total", [decision: cache_decision(meta)]}, 1)
  end

  def handle_event([:smolquery, :query, :file_cache, :sweep], measurements, _meta, nil) do
    bump(
      {"smolquery_query_file_cache_evicted_bytes_total", []},
      Map.get(measurements, :evicted_bytes, 0)
    )

    bump(
      {"smolquery_query_file_cache_evicted_files_total", []},
      Map.get(measurements, :evicted_files, 0)
    )
  end

  def handle_event([:smolquery, :query, :engine], measurements, meta, nil) do
    labels = [source: Map.get(meta, :source, :unknown)]

    bump({"smolquery_query_engines_total", labels}, 1)

    bump(
      {"smolquery_query_engine_microseconds_total", labels},
      Map.get(measurements, :duration_us, 0)
    )
  end

  def handle_event([:smolquery, :query, :engine_probe], measurements, meta, nil) do
    labels = [outcome: Map.get(meta, :outcome, :unknown)]

    bump({"smolquery_query_engine_probes_total", labels}, 1)

    bump(
      {"smolquery_query_engine_probe_microseconds_total", labels},
      Map.get(measurements, :duration_us, 0)
    )
  end

  def handle_event([:smolquery, :engine, :extension_load], measurements, meta, nil) do
    labels = [check: Map.get(meta, :check, :unknown), result: Map.get(meta, :result, :unknown)]

    bump({"smolquery_engine_extension_loads_total", labels}, 1)

    bump(
      {"smolquery_engine_extension_load_microseconds_total", labels},
      Map.get(measurements, :duration_us, 0)
    )
  end

  def handle_event([:smolquery, :catalog, :op], measurements, meta, nil) do
    op_timed(
      "smolquery_catalog_op",
      [op: catalog_op(meta)],
      @catalog_latency_buckets,
      measurements,
      meta
    )
  end

  def handle_event([:smolquery, :catalog, :statement], measurements, meta, nil) do
    op_timed(
      "smolquery_catalog_statement",
      [kind: catalog_kind(meta)],
      @catalog_latency_buckets,
      measurements,
      meta
    )
  end

  def handle_event([:smolquery, :catalog, :commit_attempt], _measurements, meta, nil) do
    bump(
      {"smolquery_catalog_commit_attempts_total",
       [attempt: commit_attempt(meta), result: commit_result(meta)]},
      1
    )
  end

  def handle_event([:smolquery, :config_store, :op], measurements, meta, nil) do
    op_timed(
      "smolquery_config_store_op",
      [op: config_store_op(meta)],
      @config_store_latency_buckets,
      measurements,
      meta
    )
  end

  def handle_event([:db_connection, :connection_error], _measurements, meta, nil) do
    bump({"smolquery_catalog_database_checkout_errors_total", [reason: checkout_reason(meta)]}, 1)
  end

  def handle_event([:smolquery, :query, :scatter], measurements, meta, nil) do
    bump({"smolquery_query_scattered_total", []}, 1)
    bump({"smolquery_query_scatter_shards_total", []}, Map.get(measurements, :shards, 0))

    bump(
      {"smolquery_query_scatter_partial_bytes_total", []},
      Map.get(measurements, :partial_bytes, 0)
    )

    bump({"smolquery_query_scatter_peers_total", []}, Map.get(measurements, :peers, 0))
    bump({"smolquery_query_scatter_burst_total", []}, Map.get(measurements, :burst, 0))
    bump({"smolquery_query_burst_wait_ms_total", []}, Map.get(measurements, :burst_wait_ms, 0))

    if reason = burst_refused_reason(Map.get(meta, :burst_refused)),
      do: bump({"smolquery_query_burst_refused_total", [reason: reason]}, 1)
  end

  def handle_event([:smolquery, :query, :burst_refused], _measurements, meta, nil) do
    if reason = burst_refused_reason(Map.get(meta, :reason)),
      do: bump({"smolquery_query_burst_refused_total", [reason: reason]}, 1)
  end

  def handle_event([:smolquery, :burst, :boot], measurements, meta, nil) do
    bump({"smolquery_burst_boots_total", [outcome: boot_outcome(Map.get(meta, :outcome))]}, 1)
    bump({"smolquery_burst_boot_ms_total", []}, Map.get(measurements, :duration_ms, 0))
  end

  def handle_event([:smolquery, :lifecycle, :broadcast], _measurements, meta, nil) do
    bump({"smolquery_lifecycle_broadcasts_total", [kind: Map.get(meta, :kind, :unknown)]}, 1)
  end

  def handle_event(_event, _measurements, _meta, nil), do: :ok

  defp burst_refused_reason(reason)
       when reason in [
              :under_threshold,
              :no_pool,
              :same_machine,
              :too_few_files,
              :runners_unreachable
            ],
       do: reason

  defp burst_refused_reason(_none_or_unknown), do: nil

  defp boot_outcome(:ok), do: :ok
  defp boot_outcome(_error_or_unknown), do: :error

  defp bump(_key, increment) when not is_integer(increment), do: :ok
  defp bump(_key, 0), do: :ok

  defp bump(key, increment) do
    :ets.update_counter(@table, key, increment, {key, 0})

    :ok
  end

  defp committed(measurements, key, %{result: :ok}), do: Map.get(measurements, key, 0)
  defp committed(_measurements, _key, _meta), do: 0

  # Cumulative buckets, the Prometheus `le` convention, but each series is a
  # plain counter rather than a histogram family: there is no `_sum`/`_count`
  # pair and no `# TYPE histogram`. That keeps the module's counters-only rule
  # while answering the one question a mean cannot — a mean of 5,292 rows is
  # equally consistent with every commit being 5,292 and with half being 800
  # and half 10,000, and the seal path's cost is not linear in segment size
  # (T-333).
  defp bucket_commit_rows(measurements, %{result: :ok} = meta) do
    bucket(
      "smolquery_buffer_commit_rows_bucket",
      [],
      @commit_row_buckets,
      committed(measurements, :rows, meta)
    )
  end

  defp bucket_commit_rows(_measurements, _meta), do: :ok

  # Plug.Telemetry measures in native units; the counters are microseconds so
  # they divide against the other spans without a unit lookup at read time.
  defp timed(family, labels, measurements, bounds) do
    duration_us =
      System.convert_time_unit(Map.get(measurements, :duration, 0), :native, :microsecond)

    bump({family <> "_total", labels}, duration_us)
    bucket(family <> "_bucket", labels, bounds, duration_us)
  end

  defp latency_buckets(:query), do: @query_latency_buckets
  defp latency_buckets(_route_or_kind), do: @http_latency_buckets

  defp api_route(%{private: %{phoenix_controller: controller}}) when is_atom(controller) do
    Map.get(@api_routes, controller |> Module.split() |> List.last(), :other)
  end

  defp api_route(_unrouted), do: :other

  defp clickhouse_kind(%{private: %{smolquery_clickhouse_kind: kind}})
       when kind in [:insert, :query, :ping],
       do: kind

  defp clickhouse_kind(_conn), do: :other

  defp victoriametrics_kind(%{private: %{smolquery_victoriametrics_kind: kind}})
       when kind in [:write, :query, :labels, :health],
       do: kind

  defp victoriametrics_kind(_conn), do: :other

  defp op_timed(stem, by, bounds, measurements, meta) do
    duration_us = Map.get(measurements, :duration_us, 0)
    labels = by ++ [result: result(meta)]

    bump({stem <> "s_total", labels}, 1)
    bump({stem <> "_microseconds_total", labels}, duration_us)
    bucket(stem <> "_microseconds_bucket", labels, bounds, duration_us)
  end

  defp bucket_s3_latency(op, duration_us) do
    bucket("smolquery_s3_request_microseconds_bucket", [op: op], @s3_latency_buckets, duration_us)
  end

  defp bucket(family, labels, bounds, value) when is_integer(value) do
    for bound <- bounds, value <= bound do
      bump({family, labels ++ [le: bound]}, 1)
    end

    bump({family, labels ++ [le: "+Inf"]}, 1)
  end

  defp bucket(_family, _labels, _bounds, _value), do: :ok

  defp compact_force_result(%{result: result})
       when result in [:ok, :busy, :timeout, :unavailable, :error],
       do: result

  defp compact_force_result(_meta), do: :unknown

  defp force_scope(%{scope: scope}) when scope in [:table, :all], do: scope
  defp force_scope(_meta), do: :unknown

  defp force_result(%{result: result}) when result in [:ok, :timeout, :error], do: result
  defp force_result(_meta), do: :unknown

  defp s3_op(%{op: op}) when op in [:put, :get, :head, :list, :delete], do: op
  defp s3_op(_meta), do: :unknown

  defp catalog_op(%{op: op}) when op in @catalog_ops, do: op
  defp catalog_op(_meta), do: :unknown

  defp catalog_kind(%{kind: kind})
       when kind in [:query, :transaction, :stage, :move, :commit, :postgrex],
       do: kind

  defp catalog_kind(_meta), do: :unknown

  defp compact_level(%{level: level}) when level in [:hour, :span, :fresh], do: level
  defp compact_level(_meta), do: :hour

  defp cache_decision(%{decision: decision}) when decision in [:used, :bypassed, :off],
    do: decision

  defp cache_decision(_meta), do: :unknown

  defp span_paused_reason(%{reason: reason}) when reason in [:abandoned_spill, :spill_floor],
    do: reason

  defp span_paused_reason(_meta), do: :unknown

  defp commit_attempt(%{attempt: attempt}) when attempt in 1..5, do: attempt
  defp commit_attempt(_meta), do: :unknown

  defp commit_result(%{result: result}) when result in [:ok, :conflict, :error], do: result
  defp commit_result(_meta), do: :unknown

  defp config_store_op(%{op: op}) when op in @config_store_ops, do: op
  defp config_store_op(_meta), do: :unknown

  defp checkout_reason(%{error: %{reason: reason}}) when reason in [:queue_timeout, :error],
    do: reason

  defp checkout_reason(_meta), do: :other

  defp s3_class(%{status: status}) when is_integer(status), do: status_class(status)
  defp s3_class(_meta), do: "error"

  defp flush_reason(%{reason: reason}) when reason in @flush_reasons, do: reason
  defp flush_reason(_meta), do: :unknown

  defp result(%{result: result}) when is_atom(result), do: result
  defp result(_meta), do: :unknown

  defp status_class(status) when is_integer(status), do: "#{div(status, 100)}xx"
  defp status_class(_status), do: "unknown"

  defp hot_class(%{status: status}), do: status_class(status)
  defp hot_class(_meta), do: status_class(nil)

  defp hot_method(%{method: "GET"}), do: :get
  defp hot_method(%{method: "HEAD"}), do: :head
  defp hot_method(%{method: "POST"}), do: :post
  defp hot_method(_meta), do: :other

  defp ranged(%{status: 206}), do: 1
  defp ranged(_meta), do: 0

  defp format_labels([]), do: ""

  defp format_labels(labels) do
    inner = Enum.map_join(labels, ",", fn {key, value} -> ~s(#{key}="#{value}") end)

    "{#{inner}}"
  end
end
