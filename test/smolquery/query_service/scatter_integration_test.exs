defmodule Smolquery.QueryService.ScatterIntegrationTest do
  @moduledoc """
  The distributed path through the public surface (PL-49): two query
  services over the same catalog and buffer, one with `distributed`
  enabled, and every answer compared between them. The scatter telemetry
  event is the proof the distributed instance actually scattered rather
  than silently falling back — a fallback would pass the equality
  assertions too, and prove nothing.

  Workers here are `local_workers` instances dispatched through
  `Smolquery.QueryService.WorkerTransport` to this node, which is a direct
  call; the gen_rpc path to a peer is `worker_transport_peer_test`.
  Genuine cross-host scatter is the kind cluster's to prove, like hot-tier
  fan-out before it (T-77).

  The table is seeded before either query service starts: each one warms an
  engine pool that attaches the same sqlite lake, and under CI load those
  attaches held the file lock long enough to exhaust the catalog's commit
  retries (`{:error, :commit_conflict}` out of `seed/3`).

  A test that changes the table's columns does it there too, as `@tag alter:`
  (T-517). Run from the test body, the `ALTER` raced the same warm-up and lost
  about one run in ten: sqlite answered `database is locked` to every one of
  the catalog's five attempts. What such a test proves is how files sealed
  before the change read after it, on every shard, and that does not depend on
  which side of the services' start the change was made.

  A test that gives the distributed instance a file cache does it as
  `@tag file_cache:` too (T-630): the janitor indexes the cache directory
  when it starts, so `warm: true` writes a block for every sealed file
  before then.
  """

  use ExUnit.Case, async: false

  alias Explorer.DataFrame
  alias Smolquery.BufferService
  alias Smolquery.BufferService.HotServer
  alias Smolquery.Catalog
  alias Smolquery.Catalog.DuckLake
  alias Smolquery.QueryService
  alias Smolquery.QueryService.Client
  alias Smolquery.QueryService.DescriptionCache
  alias Smolquery.QueryService.PartialWorker
  alias Smolquery.QueryService.Statistics
  alias Smolquery.Schema
  alias Smolquery.Schema.Field
  alias Smolquery.Segments.Store
  alias Smolquery.Segments.Store.Local
  alias Smolquery.Test.Eventually
  alias Smolquery.Test.FileCacheFixture
  alias Smolquery.Test.FlakyStore
  alias Smolquery.Test.SegmentFixture

  @moduletag :integration
  @moduletag :tmp_dir

  @lake __MODULE__.Lake
  @table {"analytics", "events"}

  setup context do
    metadata = "sqlite:#{Path.join(context.tmp_dir, "catalog.sqlite")}"
    data_path = Path.join(context.tmp_dir, "data")

    start_supervised!({DuckLake, name: @lake, metadata: metadata, data_path: data_path})

    catalog = DuckLake.new(engine: @lake)
    :ok = Catalog.create_dataset(catalog, "analytics")
    :ok = Catalog.create_table(catalog, @table, schema())

    buffer = :"scatter_buffer_#{:erlang.unique_integer([:positive])}"

    start_supervised!(
      {BufferService.Supervisor,
       name: buffer, dir: Path.join(context.tmp_dir, "buffer"), flush_interval_ms: 25},
      id: buffer
    )

    on_exit(fn -> BufferService.Runtime.delete(buffer) end)

    seed(catalog, buffer, context.tmp_dir)

    for change <- Map.get(context, :alter, []),
        do: :ok = Catalog.alter_table(catalog, @table, change)

    shared = [
      catalog: catalog,
      buffer_base_url: HotServer.base_url(buffer),
      engine_extensions: [:httpfs],
      allowed_directories: [context.tmp_dir],
      job_bootstrap: [
        DuckLake.attach_statement(DuckLake.default_catalog(), metadata, data_path)
      ]
    ]

    control = :"scatter_control_#{:erlang.unique_integer([:positive])}"

    start_supervised!(
      {QueryService.Supervisor,
       [name: control, distributed: [enabled: false, min_files: 4, local_workers: 3]] ++ shared},
      id: control
    )

    distributed = :"scatter_distributed_#{:erlang.unique_integer([:positive])}"

    start_supervised!(
      {QueryService.Supervisor,
       [
         name: distributed,
         distributed:
           Keyword.merge(
             [enabled: true, min_files: 4, local_workers: 3],
             Map.get(context, :distributed, [])
           )
       ] ++ burst(context) ++ file_cache(context, catalog) ++ shared},
      id: distributed
    )

    on_exit(fn ->
      QueryService.Runtime.delete(control)
      QueryService.Runtime.delete(distributed)
    end)

    attach_telemetry()

    %{control: control, distributed: distributed, catalog: catalog}
  end

  defp file_cache(%{file_cache: opts, tmp_dir: tmp_dir}, catalog) do
    directory = Path.join(tmp_dir, "cache")
    File.mkdir_p!(directory)

    if Keyword.get(opts, :warm, false) do
      {:ok, files} = Catalog.segment_files(catalog, @table, :current)

      for file <- files,
          do:
            File.write!(
              Path.join(directory, FileCacheFixture.block_name(Path.basename(file.path))),
              "x"
            )
    end

    [file_cache: [directory: directory, bypass_bytes: Keyword.fetch!(opts, :bypass_bytes)]]
  end

  defp file_cache(_context, _catalog), do: []

  defp burst(%{burst: max} = context) when is_integer(max),
    do: burst(%{context | burst: [max: max]})

  defp burst(%{burst: opts, tmp_dir: tmp_dir}) do
    pool = :"scatter_burst_pool_#{:erlang.unique_integer([:positive])}"
    {dead, opts} = Keyword.pop(opts, :dead, false)
    {spill, opts} = Keyword.pop(opts, :spill, false)
    {flaky, opts} = Keyword.pop(opts, :flaky, %{})
    max = Keyword.get(opts, :max, 2)

    unless dead do
      start_supervised!(
        {FLAME.Pool,
         name: pool, backend: FLAME.LocalBackend, min: 0, max: max, max_concurrency: 1}
      )
    end

    burst = [burst: Keyword.merge([enabled: true, pool: pool, max: max], opts)]

    if spill,
      do: [{:store, spill_store(tmp_dir, flaky)} | burst],
      else: burst
  end

  defp burst(_context), do: []

  defp seed_store(tmp_dir), do: Local.new(dir: Path.join(tmp_dir, "seg"))

  defp spill_store(tmp_dir, failures) when failures == %{}, do: seed_store(tmp_dir)
  defp spill_store(tmp_dir, failures), do: FlakyStore.new(seed_store(tmp_dir), failures)

  defp attach_shard_decisions do
    parent = self()
    handler = "scatter-shard-cache-#{System.unique_integer([:positive])}"

    :telemetry.attach(
      handler,
      [:smolquery, :query, :file_cache, :shard],
      fn _event, _measurements, meta, _config -> send(parent, {:shard_cache, meta.decision}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler) end)
  end

  defp shard_decisions(count),
    do: for(_shard <- 1..count, do: assert_receive({:shard_cache, decision}) && decision)

  defp schema do
    Schema.new!([{"id", :int64, nullable: false}, {"name", :string}])
  end

  defp seal_seventh(catalog, tmp_dir) do
    rows = for i <- 16..17, do: %{"id" => i, "name" => "g-#{rem(i, 3)}"}
    {:ok, segment} = SegmentFixture.write(rows, schema(), store: seed_store(tmp_dir))
    {:ok, _snapshot} = Catalog.register_segments(catalog, @table, [segment])
  end

  defp scan_peers(job) do
    for %{name: :shard, meta: %{kind: :peer, node: node} = meta} <- job.trace,
        not Map.has_key?(meta, :merge_level),
        uniq: true,
        do: node
  end

  defp seed(catalog, buffer, tmp_dir) do
    store = seed_store(tmp_dir)

    segments =
      for batch <- 0..5 do
        rows = for i <- 1..2, do: %{"id" => batch * 2 + i, "name" => "g-#{rem(batch, 3)}"}
        {:ok, segment} = SegmentFixture.write(rows, schema(), store: store)

        segment
      end

    {:ok, _snapshot} = Catalog.register_segments(catalog, @table, segments)

    hot = for i <- 13..15, do: %{"id" => i, "name" => "g-#{rem(i, 3)}"}
    {:ok, identified} = Catalog.table_schema(catalog, @table)

    {:ok, _ack} =
      BufferService.Client.write_batch(buffer, @table, %{schema: identified, rows: hot})
  end

  defp attach_telemetry do
    parent = self()
    handler = "scatter-test-#{System.unique_integer([:positive])}"

    :telemetry.attach(
      handler,
      [:smolquery, :query, :scatter],
      fn _event, measurements, meta, _config -> send(parent, {:scatter, measurements, meta}) end,
      nil
    )

    :telemetry.attach(
      handler <> "-refused",
      [:smolquery, :query, :burst_refused],
      fn _event, _measurements, meta, _config -> send(parent, {:burst_refused, meta.reason}) end,
      nil
    )

    on_exit(fn ->
      :telemetry.detach(handler)
      :telemetry.detach(handler <> "-refused")
    end)
  end

  defp both(control, distributed, sql, opts \\ []) do
    assert {:ok, %{state: :done}, control_frame} = Client.query(control, sql, opts)
    assert {:ok, %{state: :done}, distributed_frame} = Client.query(distributed, sql, opts)

    assert DataFrame.names(control_frame) == DataFrame.names(distributed_frame)

    assert_columns(
      DataFrame.to_columns(control_frame),
      DataFrame.to_columns(distributed_frame)
    )
  end

  defp assert_columns(control, distributed) do
    assert Map.keys(control) == Map.keys(distributed)

    Enum.each(control, fn {name, values} ->
      Enum.zip(values, distributed[name])
      |> Enum.each(fn
        {left, right} when is_float(left) and is_float(right) ->
          assert abs(left - right) <= 1.0e-9 * max(1.0, max(abs(left), abs(right)))

        {left, right} ->
          assert left == right
      end)
    end)
  end

  test "global aggregates scatter and answer exactly", %{
    control: control,
    distributed: distributed
  } do
    both(
      control,
      distributed,
      "SELECT count(*) AS n, sum(id) AS s, avg(id) AS a, min(id) AS lo, max(id) AS hi " <>
        "FROM analytics.events"
    )

    assert_received {:scatter, %{shards: shards, partial_bytes: bytes}, %{workers: _workers}}
    assert shards == 3
    assert bytes > 0
  end

  test "a distributed answer lands on the job as scatter", %{distributed: distributed} do
    assert {:ok, %{state: :done} = job, _frame} =
             Client.query(distributed, "SELECT count(*) AS n, sum(id) AS s FROM analytics.events")

    assert %{shards: 3, partial_bytes: bytes} = job.scatter
    assert bytes > 0
  end

  test "the per-job option turns scatter on against the deployment default", %{
    control: control
  } do
    assert {:ok, %{state: :done} = job, _frame} =
             Client.query(control, "SELECT count(*) AS n, sum(id) AS s FROM analytics.events",
               distributed: true
             )

    assert %{shards: 3} = job.scatter
    assert_received {:scatter, _measurements, _meta}
  end

  test "the per-job option turns scatter off against an enabled deployment", %{
    distributed: distributed
  } do
    assert {:ok, %{state: :done} = job, _frame} =
             Client.query(distributed, "SELECT count(*) AS n, sum(id) AS s FROM analytics.events",
               distributed: false
             )

    assert job.scatter == nil
    refute_received {:scatter, _measurements, _meta}
  end

  @tag distributed: [local_workers: 1]
  test "one query node never scatters, even when the job asks (T-769)", %{
    distributed: distributed
  } do
    assert {:ok, %{state: :done} = job, frame} =
             Client.query(distributed, "SELECT count(*) AS n, max(id) AS m FROM analytics.events",
               distributed: true
             )

    assert %{"n" => [15], "m" => [15]} = DataFrame.to_columns(frame)
    assert job.scatter == nil
    refute_received {:scatter, _measurements, _meta}
  end

  @tag distributed: [local_workers: 1]
  @tag burst: [max: 2, backend_name: "test"]
  test "auto under the threshold on one query node stays on one engine and counts nothing (T-769)",
       %{distributed: distributed} do
    assert {:ok, %{state: :done} = job, _frame} =
             Client.query(distributed, "SELECT count(*) AS n, max(id) AS m FROM analytics.events")

    assert job.scatter == nil
    refute_received {:scatter, _measurements, _meta}
    refute_received {:burst_refused, _reason}
  end

  @tag distributed: [local_workers: 1, min_files: 100]
  @tag burst: [max: 2, backend_name: "test"]
  test "a count over too few files stays on one engine and counts too_few_files (T-769)", %{
    distributed: distributed
  } do
    assert {:ok, %{state: :done} = job, _frame} =
             Client.query(distributed, "SELECT max(id) AS m FROM analytics.events", burst: 2)

    assert job.scatter == nil
    assert_received {:burst_refused, :too_few_files}
  end

  @tag distributed: [local_workers: 1]
  test "a count asked of one query node with no pool stays on one engine and counts no_pool (T-769)",
       %{distributed: distributed} do
    assert {:ok, %{state: :done} = job, _frame} =
             Client.query(distributed, "SELECT sum(id) AS s FROM analytics.events", burst: 2)

    assert job.scatter == nil
    assert_received {:burst_refused, :no_pool}
  end

  @tag distributed: [local_workers: 1]
  @tag burst: [max: 2, backend_name: "test"]
  test "one query node with runners still scatters: a runner is a second machine (T-769)", %{
    distributed: distributed
  } do
    assert {:ok, %{state: :done} = job, frame} =
             Client.query(distributed, "SELECT count(*) AS n, max(id) AS m FROM analytics.events",
               burst: 2
             )

    assert %{"n" => [15], "m" => [15]} = DataFrame.to_columns(frame)
    assert %{shards: 3, peers: 1, burst: 2, backend: "test"} = job.scatter
  end

  @tag distributed: [local_workers: 1]
  @tag burst: 2
  test "the local backend's runners are not a second machine, and a count says so (T-769)", %{
    distributed: distributed
  } do
    assert {:ok, %{state: :done} = job, frame} =
             Client.query(distributed, "SELECT count(*) AS n, max(id) AS m FROM analytics.events",
               burst: 2
             )

    assert %{"n" => [15], "m" => [15]} = DataFrame.to_columns(frame)
    assert job.scatter == nil
    assert_received {:burst_refused, :same_machine}
  end

  @tag distributed: [local_workers: 1]
  @tag burst: 2
  test "auto on the local backend on one query node counts nothing (T-769)", %{
    distributed: distributed
  } do
    assert {:ok, %{state: :done} = job, _frame} =
             Client.query(distributed, "SELECT max(id) AS m FROM analytics.events")

    assert job.scatter == nil
    refute_received {:burst_refused, _reason}
  end

  @tag distributed: [local_workers: 1, min_files: 1]
  @tag burst: [max: 2, backend_name: "test"]
  test "runners dealt no file leave one shard on one node, so the job stays on one engine (T-769)",
       %{distributed: distributed} do
    assert {:ok, %{state: :done} = job, frame} =
             Client.query(distributed, "SELECT max(id) AS m FROM analytics.events WHERE id >= 13",
               burst: 2
             )

    assert %{"m" => [15]} = DataFrame.to_columns(frame)
    assert job.scatter == nil
    assert_received {:burst_refused, :too_few_files}
  end

  @tag distributed: [local_workers: 1]
  @tag burst: [dead: true, max: 2, backend_name: "test"]
  @tag capture_log: true
  test "failed runners on one query node fall back at once, with no retry on the node (T-769)", %{
    distributed: distributed
  } do
    assert {:ok, %{state: :done} = job, frame} =
             Client.query(distributed, "SELECT count(*) AS n, max(id) AS m FROM analytics.events",
               burst: 2,
               trace: true
             )

    assert %{"n" => [15], "m" => [15]} = DataFrame.to_columns(frame)
    assert job.scatter == nil
    refute Enum.any?(job.trace, &(&1.name == :shard and Map.get(&1.meta, :retry, false)))
    assert_received {:burst_refused, :runners_unreachable}
  end

  @tag distributed: [local_workers: 1]
  @tag burst: [
         max: 4,
         backend_name: "test",
         spill: true,
         spill_inline_max_bytes: 0,
         merge_min_bytes: 0,
         merge_target_bytes: 1,
         merge_partitions: 2,
         merge_peer_weight: 0,
         flaky: %{"/5.parquet" => :infinity}
       ]
  test "a failed runner merge shard on one query node leaves its inputs, with no retry (T-769)",
       %{
         catalog: catalog,
         control: control,
         distributed: distributed,
         tmp_dir: tmp_dir
       } do
    seal_seventh(catalog, tmp_dir)
    sql = "SELECT id, count(*) AS c FROM analytics.events GROUP BY id ORDER BY id"

    assert {:ok, %{state: :done} = job, frame} =
             Client.query(distributed, sql, burst: 4, trace: true)

    assert {:ok, %{state: :done}, control_frame} = Client.query(control, sql)
    assert_columns(DataFrame.to_columns(control_frame), DataFrame.to_columns(frame))

    assert %{peers: 1, burst: 4} = job.scatter
    assert %{outcome: :partial, failed_shards: 1} = tree_merge(job).meta
    assert [] = merge_shards(job, &Map.get(&1.meta, :retry, false))
  end

  test "a bare count(*) never scatters: the footers answer it (T-448)", %{
    control: control,
    distributed: distributed
  } do
    both(control, distributed, "SELECT count(*) AS n FROM analytics.events")

    assert {:ok, %{state: :done} = job, frame} =
             Client.query(distributed, "SELECT count(*) AS n FROM analytics.events")

    assert DataFrame.to_columns(frame) == %{"n" => [15]}
    assert job.scatter == nil
    refute_received {:scatter, _measurements, _meta}
  end

  test "a grouped top-k scatters and answers exactly", %{
    control: control,
    distributed: distributed
  } do
    both(
      control,
      distributed,
      "SELECT name, count(*) AS n, sum(id) AS s FROM analytics.events " <>
        "GROUP BY name ORDER BY s DESC, name LIMIT 2"
    )

    assert_received {:scatter, _measurements, _meta}
  end

  test "aggregates that merge through a value scatter and answer exactly (T-539)", %{
    control: control,
    distributed: distributed
  } do
    both(
      control,
      distributed,
      "SELECT name, count(DISTINCT id % 3) AS kinds, arg_max(id, id) AS newest, " <>
        "arg_min(id, id) AS oldest FROM analytics.events GROUP BY name ORDER BY name"
    )

    assert_received {:scatter, _measurements, _meta}
  end

  @tag distributed: [value_list_max_rows: 1]
  test "an aggregate that ships values runs on one engine over a plan with more rows than value_list_max_rows",
       %{control: control, distributed: distributed} do
    both(control, distributed, "SELECT count(DISTINCT id % 3) AS kinds FROM analytics.events")

    refute_received {:scatter, _measurements, _meta}

    both(control, distributed, "SELECT count(id) AS n FROM analytics.events")

    assert_received {:scatter, _measurements, _meta}
  end

  test "a sample under a LIMIT scatters as rows, and the outer statement answers exactly (T-540)",
       %{control: control, distributed: distributed} do
    both(
      control,
      distributed,
      "WITH sampled AS (SELECT name AS param0 FROM analytics.events WHERE id >= 0 LIMIT 100000) " <>
        "SELECT count(*) AS n, count(DISTINCT param0) AS names, min(param0) AS first FROM sampled"
    )

    assert_received {:scatter, _measurements, _meta}

    both(
      control,
      distributed,
      "SELECT name, count(*) AS n FROM (SELECT name FROM analytics.events LIMIT 100000) e " <>
        "GROUP BY name ORDER BY name"
    )

    assert_received {:scatter, _measurements, _meta}
  end

  @tag distributed: [row_partial_max_rows: 10]
  test "a sample whose LIMIT is over row_partial_max_rows runs on one engine", %{
    control: control,
    distributed: distributed
  } do
    both(
      control,
      distributed,
      "SELECT count(*) AS n FROM (SELECT name FROM analytics.events LIMIT 100000)"
    )

    refute_received {:scatter, _measurements, _meta}
  end

  test "a filtered aggregate scatters and answers exactly", %{
    control: control,
    distributed: distributed
  } do
    both(
      control,
      distributed,
      "SELECT count(*) AS n FROM analytics.events WHERE id > 6"
    )

    assert_received {:scatter, _measurements, _meta}
  end

  test "a filtered aggregate binds its parameter on every partial (T-410)", %{
    control: control,
    distributed: distributed
  } do
    both(
      control,
      distributed,
      "SELECT count(*) AS n FROM analytics.events WHERE id > $1",
      params: [6]
    )

    assert_received {:scatter, _measurements, _meta}
  end

  test "the control service never scatters", %{control: control} do
    assert {:ok, %{state: :done}, _frame} =
             Client.query(control, "SELECT count(*) AS n FROM analytics.events")

    refute_received {:scatter, _measurements, _meta}
  end

  @tag alter: [{:drop_column, "name"}, {:add_column, Field.new!("name", :int64)}]
  test "a dropped name re-added as a new column reads NULL from sealed files on every shard (PL-62)",
       %{control: control, distributed: distributed} do
    both(control, distributed, "SELECT count(name) AS named, count(*) AS n FROM analytics.events")

    assert {:ok, %{state: :done} = job, frame} =
             Client.query(
               distributed,
               "SELECT count(name) AS named, sum(name) AS s FROM analytics.events"
             )

    assert %{shards: 3} = job.scatter
    assert DataFrame.to_columns(frame) == %{"named" => [0], "s" => [nil]}
  end

  @tag alter: [{:add_column, Field.new!("late", :string)}]
  test "a column added after the files sealed still scatters, and reads NULL from them (PL-61)",
       %{distributed: distributed} do
    assert {:ok, %{state: :done} = job, frame} =
             Client.query(
               distributed,
               "SELECT count(late) AS late, count(*) AS n FROM analytics.events"
             )

    assert %{shards: 3} = job.scatter
    assert DataFrame.to_columns(frame) == %{"late" => [0], "n" => [15]}
  end

  @tag file_cache: [bypass_bytes: 0]
  test "a cold cache is bypassed by every shard, and the job says so (T-630)", %{
    distributed: distributed
  } do
    attach_shard_decisions()

    assert {:ok, %{state: :done} = job, _frame} =
             Client.query(distributed, "SELECT sum(id) AS s FROM analytics.events")

    assert %{shards: 3} = job.scatter
    assert job.file_cache == :bypassed
    assert shard_decisions(3) == [:bypassed, :bypassed, :bypassed]
  end

  @tag file_cache: [bypass_bytes: 0, warm: true]
  test "each shard reads through a cache that holds its files (T-630)", %{
    distributed: distributed
  } do
    attach_shard_decisions()

    assert {:ok, %{state: :done} = job, _frame} =
             Client.query(distributed, "SELECT sum(id) AS s FROM analytics.events")

    assert %{shards: 3} = job.scatter
    assert job.file_cache == :used
    assert shard_decisions(3) == [:used, :used, :used]

    assert {:ok, %{state: :done} = off, _frame} =
             Client.query(distributed, "SELECT sum(id) AS s FROM analytics.events",
               file_cache: false
             )

    assert off.file_cache == :off
    assert shard_decisions(3) == [:off, :off, :off]
  end

  @tag file_cache: [bypass_bytes: 1_000_000_000]
  test "a cold cache under the threshold for the node's files is used by every shard (T-630)",
       %{distributed: distributed} do
    attach_shard_decisions()

    assert {:ok, %{state: :done} = job, _frame} =
             Client.query(distributed, "SELECT sum(id) AS s FROM analytics.events")

    assert %{shards: 3} = job.scatter
    assert job.file_cache == :used
    assert shard_decisions(3) == [:used, :used, :used]
  end

  @tag file_cache: [bypass_bytes: 0, warm: true]
  test "a shard decides against its own node's cache, not the coordinator's verdict (T-630)",
       %{distributed: distributed, catalog: catalog} do
    {:ok, files} = Catalog.segment_files(catalog, @table, :current)
    {:ok, schema} = Catalog.table_schema(catalog, @table)

    request = %{
      table_ref: @table,
      schema: schema,
      files:
        Enum.map(files, &%{"url" => &1.path, "snapshot" => &1.snapshot, "bytes" => &1.bytes}),
      node_files: Enum.map(files, &%{"url" => &1.path, "bytes" => &1.bytes}),
      partial_sql: "SELECT sum(id) AS s FROM analytics.events",
      allowed_paths: [],
      file_cache: :bypassed
    }

    assert {:ok, %{rows: 1, file_cache: :used}} =
             PartialWorker.run(distributed, Map.put(request, :file_cache_mode, :auto))

    assert {:ok, %{rows: 1, file_cache: :bypassed}} = PartialWorker.run(distributed, request)
  end

  test "a shard keeps what it described, so the next shard on the node reads no footer (T-723)",
       %{distributed: distributed, catalog: catalog} do
    {:ok, files} = Catalog.segment_files(catalog, @table, :current)
    {:ok, schema} = Catalog.table_schema(catalog, @table)
    urls = Enum.map(files, & &1.path)

    request = %{
      table_ref: @table,
      schema: schema,
      files:
        Enum.map(files, &%{"url" => &1.path, "snapshot" => &1.snapshot, "bytes" => &1.bytes}),
      partial_sql: "SELECT sum(id) AS s FROM analytics.events",
      allowed_paths: [],
      file_cache: :bypassed
    }

    cache = QueryService.Runtime.description_cache(distributed)
    assert {_held, ^urls} = DescriptionCache.fetch(cache, request.files)

    assert {:ok, %{rows: 1, parquet: first}} = PartialWorker.run(distributed, request)
    assert {held, []} = DescriptionCache.fetch(cache, request.files)
    assert map_size(held) == length(urls)

    assert {:ok, %{rows: 1, parquet: ^first}} = PartialWorker.run(distributed, request)
  end

  test "a scattered query traces gather, merge and one shard per worker (T-691)",
       %{distributed: distributed} do
    assert {:ok, %{state: :done} = job, _frame} =
             Client.query(distributed, "SELECT sum(id) AS s FROM analytics.events", trace: true)

    assert %{shards: shards} = job.scatter
    names = Enum.map(job.trace, & &1.name)

    assert :gather in names
    assert :merge in names
    assert Enum.count(names, &(&1 == :shard)) == shards

    gather = Enum.find(job.trace, &(&1.name == :gather))
    merge = Enum.find(job.trace, &(&1.name == :merge))
    assert gather.meta == %{shards: shards, outcome: :ok}
    assert merge.meta == %{outcome: :ok}
    assert merge.start_us >= gather.start_us + gather.duration_us

    for shard <- Enum.filter(job.trace, &(&1.name == :shard)) do
      assert shard.start_us >= gather.start_us
      assert shard.start_us + shard.duration_us <= gather.start_us + gather.duration_us

      assert %{kind: :peer, target: target, node: node, files: files, sealed_bytes: bytes} =
               shard.meta

      assert target == node()
      assert node == node()
      assert is_integer(files) and files > 0
      assert is_integer(bytes) and bytes > 0

      assert %{engine: source, engine_us: engine, describe_us: describe, scan_us: scan} =
               shard.meta

      assert %{rows: 1, worker_us: worker} = shard.meta
      assert source in [:warm, :cold]
      assert engine + describe + scan <= worker
      assert worker <= shard.duration_us
    end

    assert job.trace
           |> Enum.filter(&(&1.name == :shard))
           |> Enum.map(& &1.meta.shard)
           |> Enum.sort() ==
             Enum.to_list(0..(shards - 1))
  end

  @tag burst: 2
  test "a burst query answers exactly, hot rows included, from peers and runners (T-676)",
       %{control: control, distributed: distributed} do
    sql = "SELECT count(*) AS n, sum(id) AS s, max(id) AS m FROM analytics.events"
    both(control, distributed, sql, burst: 2)

    assert {:ok, %{state: :done} = job, frame} =
             Client.query(distributed, sql, burst: 2, trace: true)

    assert %{"n" => [15], "m" => [15]} = DataFrame.to_columns(frame)

    {:ok, runtime} = QueryService.Runtime.fetch(distributed)
    shards = Enum.filter(job.trace, &(&1.name == :shard))
    runners = Enum.filter(shards, &(&1.meta.kind == :runner))
    peers = Enum.filter(shards, &(&1.meta.kind == :peer))

    assert [_, _] = runners
    assert [_, _, _] = peers
    assert job.scatter.shards == 5

    for runner <- runners do
      assert runner.meta.hot_files == 0
      assert runner.meta.target == inspect(runtime.burst.pool)
      assert runner.meta.node == node()
      assert %{engine: :standalone, rows: 1, wait_us: wait} = runner.meta
      assert is_integer(wait) and wait >= 0
    end

    assert Enum.sum_by(peers, & &1.meta.hot_files) >= 1
    assert Enum.all?(peers, &(&1.meta.target == node()))

    assert job.scatter.backend == "local"

    assert_receive {:scatter, %{shards: 5, peers: 3, burst: 2},
                    %{workers: [worker], backend: "local", burst_refused: nil}}

    assert worker == node()
  end

  test "a count asked of a node that leases no runners scatters over its peers and says no_pool",
       %{distributed: distributed} do
    assert {:ok, %{state: :done} = job, _frame} =
             Client.query(distributed, "SELECT sum(id) AS s FROM analytics.events",
               burst: 2,
               trace: true
             )

    assert [_, _, _] = shards = Enum.filter(job.trace, &(&1.name == :shard))
    assert Enum.all?(shards, &(&1.meta.kind == :peer))

    assert %{shards: 3, peers: 3, burst: 0, burst_refused: :no_pool, burst_wait_ms: 0} =
             job.scatter

    assert job.scatter.backend == nil
    assert_receive {:scatter, _measurements, %{burst_refused: :no_pool, backend: nil}}
  end

  test "auto on a node that leases no runners is quietly peers only", %{distributed: distributed} do
    assert {:ok, %{state: :done} = job, _frame} =
             Client.query(distributed, "SELECT sum(id) AS s FROM analytics.events", burst: :auto)

    assert %{shards: 3, peers: 3, burst: 0, burst_refused: nil} = job.scatter
  end

  @tag burst: [max: 2, min_scan_bytes: 0, target_bytes: 1]
  test "auto bursts over the threshold, one runner per target_bytes up to the pool's max (T-677)",
       %{control: control, distributed: distributed} do
    sql = "SELECT count(*) AS n, max(id) AS m FROM analytics.events"
    both(control, distributed, sql, burst: :auto)

    assert {:ok, %{state: :done} = job, frame} = Client.query(distributed, sql, burst: :auto)
    assert %{"n" => [15], "m" => [15]} = DataFrame.to_columns(frame)
    assert %{shards: 5, peers: 3, burst: 2, burst_refused: nil, burst_wait_ms: wait} = job.scatter
    assert is_integer(wait) and wait >= 0
  end

  @tag burst: 2
  test "auto under the threshold stays on peers and says so", %{distributed: distributed} do
    assert {:ok, %{state: :done} = job, _frame} =
             Client.query(distributed, "SELECT sum(id) AS s FROM analytics.events", burst: :auto)

    assert %{shards: 3, burst: 0, burst_refused: {:under_threshold, bytes, 8_589_934_592}} =
             job.scatter

    assert is_integer(bytes) and bytes > 0
  end

  @tag burst: [dead: true]
  test "a runner shard that cannot be leased is retried on a peer, and the job says runners_unreachable (T-677)",
       %{control: control, distributed: distributed} do
    sql = "SELECT count(*) AS n, max(id) AS m FROM analytics.events"
    both(control, distributed, sql, burst: 2)

    assert {:ok, %{state: :done} = job, _frame} =
             Client.query(distributed, sql, burst: 2, trace: true)

    assert %{shards: 5, peers: 5, burst: 0, burst_refused: :runners_unreachable} = job.scatter

    shards = Enum.filter(job.trace, &(&1.name == :shard))
    failed = Enum.filter(shards, &(&1.meta.kind == :runner))
    retried = Enum.filter(shards, &Map.get(&1.meta, :retry, false))

    assert [_, _] = failed
    assert Enum.all?(failed, &(&1.meta.error =~ "worker_unreachable"))
    assert [_, _] = retried
    assert Enum.all?(retried, &(&1.meta.kind == :peer and &1.meta.rows == 1))

    assert Enum.sort(Enum.map(retried, & &1.meta.shard)) ==
             Enum.sort(Enum.map(failed, & &1.meta.shard))
  end

  @tag burst: [max: 2, spill: true, spill_inline_max_bytes: 0]
  test "a runner partial over the inline max spills to the store, merges from there, and is deleted after (T-678)",
       %{control: control, distributed: distributed, tmp_dir: tmp_dir} do
    sql = "SELECT count(*) AS n, max(id) AS m FROM analytics.events"
    both(control, distributed, sql, burst: 2)

    assert {:ok, %{state: :done} = job, frame} =
             Client.query(distributed, sql, burst: 2, trace: true)

    assert %{"n" => [15], "m" => [15]} = DataFrame.to_columns(frame)
    assert %{shards: 5, peers: 3, burst: 2, partial_bytes: bytes} = job.scatter
    assert bytes > 0

    shards = Enum.filter(job.trace, &(&1.name == :shard))
    runners = Enum.filter(shards, &(&1.meta.kind == :runner))
    peers = Enum.filter(shards, &(&1.meta.kind == :peer))

    assert [_, _] = runners
    assert Enum.all?(runners, &(&1.meta.spilled and &1.meta.partial_bytes > 0))
    assert Enum.all?(peers, &(not &1.meta.spilled and &1.meta.partial_bytes > 0))

    assert {:ok, []} = Store.list(seed_store(tmp_dir), "burst-partials")
  end

  @tag burst: [
         max: 4,
         spill: true,
         spill_inline_max_bytes: 0,
         merge_fan_in: 2,
         merge_min_bytes: 0,
         merge_peer_weight: 0,
         merge_partitions: 1
       ]
  test "spilled partials merge in a tree on runners before the final, and leave nothing behind (T-685, T-700)",
       %{control: control, distributed: distributed, tmp_dir: tmp_dir, catalog: catalog} do
    seal_seventh(catalog, tmp_dir)

    sql =
      "SELECT name, count(*) AS c, sum(id) AS s FROM analytics.events GROUP BY name ORDER BY name"

    both(control, distributed, sql, burst: 4)

    assert {:ok, %{state: :done} = job, _frame} =
             Client.query(distributed, sql, burst: 4, trace: true)

    assert %{peers: 3, burst: 4} = job.scatter

    assert [tree] = Enum.filter(job.trace, &(&1.name == :tree_merge))
    assert %{outcome: :ok, levels: 1, shards: 2} = tree.meta
    assert tree.meta.spilled_bytes > tree.meta.left_bytes and tree.meta.left_bytes > 0

    merges = Enum.filter(job.trace, &(&1.name == :shard and Map.has_key?(&1.meta, :merge_level)))
    assert [_, _] = merges

    for merge <- merges do
      assert %{kind: :runner, merge_level: 1, files: 0, engine: :standalone, rows: rows} =
               merge.meta

      assert merge.meta.inputs == 2 and rows > 0
    end

    assert {:ok, []} = Store.list(seed_store(tmp_dir), "burst-partials")
  end

  @tag burst: [
         max: 4,
         spill: true,
         spill_inline_max_bytes: 0,
         merge_fan_in: 2,
         merge_min_bytes: 0,
         merge_partitions: 1
       ]
  test "merge shards run on the peers first, and spill through the peer's own store (T-701)",
       %{control: control, distributed: distributed, tmp_dir: tmp_dir, catalog: catalog} do
    seal_seventh(catalog, tmp_dir)

    sql =
      "SELECT name, count(*) AS c, sum(id) AS s FROM analytics.events GROUP BY name ORDER BY name"

    both(control, distributed, sql, burst: 4)

    assert {:ok, %{state: :done} = job, _frame} =
             Client.query(distributed, sql, burst: 4, trace: true)

    assert %{peers: 3, burst: 4} = job.scatter

    assert [tree] = Enum.filter(job.trace, &(&1.name == :tree_merge))
    assert %{outcome: :ok, levels: 1, shards: 2, peer_shards: 2, left_bytes: left} = tree.meta
    assert left > 0

    merges = Enum.filter(job.trace, &(&1.name == :shard and Map.has_key?(&1.meta, :merge_level)))
    assert [_, _] = merges

    for merge <- merges do
      assert %{kind: :peer, merge_level: 1, inputs: 2, files: 0, spilled: true, rows: rows} =
               merge.meta

      assert rows > 0 and merge.meta.node in scan_peers(job)
    end

    assert {:ok, []} = Store.list(seed_store(tmp_dir), "burst-partials")
  end

  @tag burst: [
         max: 4,
         spill: true,
         spill_inline_max_bytes: 0,
         merge_min_bytes: 0,
         merge_target_bytes: 1,
         merge_partitions: 2,
         merge_peer_weight: 1
       ]
  test "runners spill their partials split by group-key hash, and one level merges whole buckets (T-701)",
       context do
    {tree, merges} = bucket_level(context)

    assert %{shards: 2, peer_shards: 2} = tree.meta
    assert [_, _] = merges
    assert Enum.all?(merges, &(&1.meta.kind == :peer))
  end

  @tag burst: [
         max: 4,
         spill: true,
         spill_inline_max_bytes: 0,
         merge_min_bytes: 0,
         merge_partitions: 8,
         merge_max_files: 1
       ]
  test "a bucket shard is bound by files: every bucket is a shard of its own, each peer takes one, and the rest go to runners (T-702)",
       context do
    {tree, merges} = bucket_level(context)
    buckets = length(merges)

    assert buckets >= 4
    assert %{shards: ^buckets, peer_shards: 3} = tree.meta
    assert Enum.count(merges, &(&1.meta.kind == :runner)) == buckets - 3
  end

  defp bucket_level(%{
         control: control,
         distributed: distributed,
         tmp_dir: tmp_dir,
         catalog: catalog
       }) do
    seal_seventh(catalog, tmp_dir)
    sql = "SELECT id, count(*) AS c FROM analytics.events GROUP BY id ORDER BY id"
    both(control, distributed, sql, burst: 4)

    assert {:ok, %{state: :done} = job, _frame} =
             Client.query(distributed, sql, burst: 4, trace: true)

    assert %{peers: 3, burst: 4} = job.scatter

    scans =
      Enum.filter(
        job.trace,
        &(&1.name == :shard and &1.meta.kind == :runner and &1.meta.files > 0)
      )

    assert [_, _, _, _] = scans
    assert Enum.all?(scans, & &1.meta.spilled)

    assert [tree] = Enum.filter(job.trace, &(&1.name == :tree_merge))
    assert %{outcome: :ok, levels: 1, partitioned: true, left_bytes: left} = tree.meta
    assert left > 0 and tree.meta.consumed >= 4

    merges = Enum.filter(job.trace, &(&1.name == :shard and Map.has_key?(&1.meta, :merge_level)))

    for merge <- merges do
      assert %{merge_level: 1, partitions: 1, inputs: inputs, rows: rows} = merge.meta
      assert inputs in 1..4 and rows > 0
    end

    assert {:ok, []} = Store.list(seed_store(tmp_dir), "burst-partials")

    {tree, merges}
  end

  @tag burst: [
         max: 4,
         spill: true,
         spill_inline_max_bytes: 0,
         merge_min_bytes: 0,
         merge_target_bytes: 1,
         merge_partitions: 2,
         merge_peer_weight: 0,
         flaky: %{"/7.parquet" => 1}
       ]
  test "a runner merge shard whose spill the store refuses is retried on a peer, and the level answers whole (T-703)",
       context do
    job = flaky_level(context)

    assert %{outcome: :ok, levels: 1, shards: 2, peer_shards: 1, failed_shards: 0} =
             tree_merge(job).meta

    assert [failed] = merge_shards(job, &Map.has_key?(&1.meta, :error))
    assert %{kind: :runner, shard: 7, merge_level: 1} = failed.meta

    assert [retried] = merge_shards(job, &Map.get(&1.meta, :retry, false))
    assert %{kind: :peer, shard: 7, merge_level: 1, spilled: true, rows: rows} = retried.meta
    assert rows > 0 and retried.meta.node in scan_peers(job)
  end

  @tag burst: [
         max: 4,
         spill: true,
         spill_inline_max_bytes: 0,
         merge_min_bytes: 0,
         merge_target_bytes: 1,
         merge_partitions: 2,
         merge_peer_weight: 1,
         flaky: %{"/7.parquet" => 1}
       ]
  test "a peer merge shard whose spill the store refuses is retried on another peer (T-703)",
       context do
    job = flaky_level(context)

    assert %{outcome: :ok, levels: 1, shards: 2, peer_shards: 2, failed_shards: 0} =
             tree_merge(job).meta

    assert [failed] = merge_shards(job, &Map.has_key?(&1.meta, :error))
    assert [retried] = merge_shards(job, &Map.get(&1.meta, :retry, false))
    assert %{kind: :peer, shard: 7} = failed.meta
    assert %{kind: :peer, shard: 7, spilled: true, rows: rows} = retried.meta
    assert rows > 0
  end

  @tag burst: [
         max: 4,
         spill: true,
         spill_inline_max_bytes: 0,
         merge_min_bytes: 0,
         merge_target_bytes: 1,
         merge_partitions: 2,
         merge_peer_weight: 0,
         flaky: %{"/7.parquet" => :infinity}
       ]
  test "a merge shard that fails twice leaves only its own inputs to the coordinator, and the other shards stand (T-703)",
       context do
    job = flaky_level(context)

    assert %{outcome: :partial, levels: 1, shards: 2, peer_shards: 1, failed_shards: 1} =
             tree_merge(job).meta

    assert %{consumed: consumed} = tree_merge(job).meta

    assert consumed > 0 and tree_merge(job).meta.left_bytes > 0
    assert [_runner, _peer] = merge_shards(job, &Map.has_key?(&1.meta, :error))
    assert [_answered] = merge_shards(job, &Map.has_key?(&1.meta, :rows))
  end

  defp flaky_level(%{
         control: control,
         distributed: distributed,
         tmp_dir: tmp_dir,
         catalog: catalog
       }) do
    seal_seventh(catalog, tmp_dir)
    sql = "SELECT id, count(*) AS c FROM analytics.events GROUP BY id ORDER BY id"

    assert {:ok, %{state: :done} = job, frame} =
             Client.query(distributed, sql, burst: 4, trace: true)

    assert {:ok, %{state: :done}, control_frame} = Client.query(control, sql)
    assert DataFrame.names(control_frame) == DataFrame.names(frame)
    assert_columns(DataFrame.to_columns(control_frame), DataFrame.to_columns(frame))

    assert %{peers: 3, burst: 4} = job.scatter
    assert {:ok, []} = Store.list(seed_store(tmp_dir), "burst-partials")

    job
  end

  defp tree_merge(job) do
    assert [tree] = Enum.filter(job.trace, &(&1.name == :tree_merge))
    tree
  end

  defp merge_shards(job, chosen?) do
    Enum.filter(
      job.trace,
      &(&1.name == :shard and Map.has_key?(&1.meta, :merge_level) and chosen?.(&1))
    )
  end

  @tag burst: [max: 4, spill: true, spill_inline_max_bytes: 0, merge_fan_in: 2]
  test "under merge_min_bytes the coordinator merges the spilled partials itself (T-700)",
       %{distributed: distributed} do
    assert {:ok, %{state: :done} = job, _frame} =
             Client.query(distributed, "SELECT count(*) AS n, max(id) AS m FROM analytics.events",
               burst: 4,
               trace: true
             )

    assert %{burst: burst} = job.scatter
    assert burst > 0
    assert [] = Enum.filter(job.trace, &(&1.name == :tree_merge))
  end

  @tag distributed: [max_concurrent_shards: 3]
  @tag burst: [max: 3]
  test "runner shards retried on full peers wait for a slot, and the job still scatters",
       %{distributed: distributed} do
    refusals = fail_runners_on_full_peers(distributed, 3, 3)

    assert {:ok, %{state: :done} = job, frame} =
             Client.query(distributed, "SELECT count(*) AS n, max(id) AS m FROM analytics.events",
               burst: 3,
               trace: true
             )

    assert %{"n" => [15], "m" => [15]} = DataFrame.to_columns(frame)
    assert %{shards: 6, peers: 6, burst: 0} = job.scatter
    assert :counters.get(refusals, 1) >= 3

    retried = Enum.filter(job.trace, &(&1.name == :shard and Map.get(&1.meta, :retry, false)))
    assert [_, _, _] = retried
    refute Enum.any?(retried, &Map.has_key?(&1.meta, :error))
  end

  @tag distributed: [max_concurrent_shards: 3]
  @tag burst: [max: 3, retry_floor_ms: 15_000]
  test "a retried shard stops waiting for a slot at the retry floor, and the job falls back",
       %{distributed: distributed} do
    refusals = fail_runners_on_full_peers(distributed, 3, :infinity)

    assert {:ok, %{state: :done} = job, frame} =
             Client.query(distributed, "SELECT count(*) AS n, max(id) AS m FROM analytics.events",
               burst: 3,
               timeout_ms: 20_000
             )

    assert %{"n" => [15], "m" => [15]} = DataFrame.to_columns(frame)
    assert job.scatter == nil
    assert :counters.get(refusals, 1) > 3
  end

  defp fail_runners_on_full_peers(name, peers, refusals_until_free) do
    registry = QueryService.Runtime.registry(name)
    started = :counters.new(1, [])
    refusals = :counters.new(1, [])
    handler = "scatter-full-peers-#{System.unique_integer([:positive])}"

    :telemetry.attach_many(
      handler,
      [[:smolquery, :query, :engine], [:smolquery, :query, :shard, :refused]],
      fn
        [_, _, :shard, :refused], _measurements, _meta, _config ->
          :counters.add(refusals, 1, 1)

        _engine, _measurements, %{source: :standalone}, _config ->
          Eventually.until(fn -> :counters.get(started, 1) >= peers end, 200, 25)
          Process.exit(self(), :kill)

        _engine, _measurements, _meta, _config ->
          if match?([{:shard, _ref}], Registry.keys(registry, self())),
            do: hold_slot(started, refusals, refusals_until_free)
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler) end)
    refusals
  end

  defp hold_slot(started, refusals, refusals_until_free) do
    :counters.add(started, 1, 1)
    Eventually.until(fn -> :counters.get(refusals, 1) >= refusals_until_free end, 400, 25)
  end

  @tag burst: [dead: true, spill: true, spill_inline_max_bytes: 0]
  test "runner shards retried on peers leave nothing under the spill prefix (T-678)",
       %{distributed: distributed, tmp_dir: tmp_dir} do
    assert {:ok, %{state: :done} = job, _frame} =
             Client.query(distributed, "SELECT count(*) AS n, max(id) AS m FROM analytics.events",
               burst: 2
             )

    assert %{burst: 0, peers: 5, burst_refused: :runners_unreachable} = job.scatter
    assert {:ok, []} = Store.list(seed_store(tmp_dir), "burst-partials")
  end

  @tag burst: [dead: true, spill: true, spill_inline_max_bytes: 0, retry_floor_ms: 600_000]
  test "a gather that fails sweeps the spill prefix before the fallback (T-678)",
       %{distributed: distributed, tmp_dir: tmp_dir} do
    assert {:ok, %{state: :done} = job, frame} =
             Client.query(distributed, "SELECT count(*) AS n, max(id) AS m FROM analytics.events",
               burst: 2,
               trace: true
             )

    assert %{"n" => [15], "m" => [15]} = DataFrame.to_columns(frame)
    assert Enum.find(job.trace, &(&1.name == :gather)).meta.outcome == :error
    assert job.scatter == nil
    assert {:ok, []} = Store.list(seed_store(tmp_dir), "burst-partials")
  end

  @tag burst: [dead: true, retry_floor_ms: 600_000]
  test "under the retry floor a failed runner shard sends the job to the single-engine fallback",
       %{distributed: distributed} do
    assert {:ok, %{state: :done} = job, frame} =
             Client.query(distributed, "SELECT count(*) AS n, max(id) AS m FROM analytics.events",
               burst: 2,
               trace: true
             )

    assert %{"n" => [15], "m" => [15]} = DataFrame.to_columns(frame)
    assert Enum.find(job.trace, &(&1.name == :gather)).meta.outcome == :error
    assert job.scatter == nil
  end

  test "sealed files the planner pruned are not dealt to any shard (T-705)",
       %{control: control, distributed: distributed} do
    sql = "SELECT count(*) AS n, max(id) AS m FROM analytics.events WHERE id > 4"
    both(control, distributed, sql)

    assert {:ok, %{state: :done} = job, frame} = Client.query(distributed, sql, trace: true)
    assert %{"n" => [11], "m" => [15]} = DataFrame.to_columns(frame)

    assert %{files_total: 6, files_scanned: 4} = job.statistics.sealed
    shards = Enum.filter(job.trace, &(&1.name == :shard))
    assert Enum.sum_by(shards, & &1.meta.files) == 5
    assert Enum.sum_by(shards, & &1.meta.hot_files) == 1

    assert Enum.sum_by(shards, & &1.meta.scan_bytes) == job.statistics.sealed.bytes_scanned
    assert Enum.all?(shards, &is_integer(&1.meta.read_bytes))
    assert Enum.sum_by(shards, & &1.meta.read_bytes) > 0
    assert job.scatter.scan_bytes == job.statistics.sealed.bytes_scanned
    assert job.scatter.read_bytes == job.statistics.bytes_read
    assert %{accounting: :plan} = job.statistics
    assert Statistics.bytes_accounted(job.statistics) == Statistics.bytes_scanned(job.statistics)
  end

  test "a query that does not decompose still answers", %{distributed: distributed} do
    assert {:ok, %{state: :done} = job, frame} =
             Client.query(distributed, "SELECT id, name FROM analytics.events ORDER BY id")

    assert DataFrame.to_columns(frame)["id"] == Enum.to_list(1..15)
    assert job.scatter == nil
    refute_received {:scatter, _measurements, _meta}
  end
end
