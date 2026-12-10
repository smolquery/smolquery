defmodule Smolquery.QueryService.PartialWorkerTest do
  use ExUnit.Case, async: false

  alias Explorer.DataFrame
  alias Smolquery.Engine.Connection
  alias Smolquery.Identifier
  alias Smolquery.QueryService.PartialWorker
  alias Smolquery.QueryService.Runtime
  alias Smolquery.Schema
  alias Smolquery.Segments.Store
  alias Smolquery.Test.Eventually
  alias Smolquery.Test.FixedCatalog
  alias Smolquery.Test.FlameParent
  alias Smolquery.Test.MapCatalog
  alias Smolquery.Test.SegmentFixture

  @moduletag :tmp_dir
  @table {"analytics", "events"}
  @slow_sql "SELECT max(a.range * b.range) FROM range(100000) a, range(100000) b"

  setup %{tmp_dir: tmp_dir} do
    spill_dir = Application.get_env(:smolquery, :spill_dir)
    Application.put_env(:smolquery, :spill_dir, tmp_dir)

    on_exit(fn ->
      if spill_dir,
        do: Application.put_env(:smolquery, :spill_dir, spill_dir),
        else: Application.delete_env(:smolquery, :spill_dir)
    end)

    store = Store.Local.new(dir: tmp_dir)
    schema = Schema.new!([{"id", :int64}])

    {:ok, segment} =
      SegmentFixture.write([%{"id" => 1}, %{"id" => 2}, %{"id" => 3}], schema,
        store: store,
        prefix: "analytics/events"
      )

    spec = %{
      extensions: [:httpfs],
      memory_limit: "256MB",
      threads: 2,
      store: store,
      lockdown: true,
      allowed_directories: [tmp_dir],
      clickhouse_functions: false
    }

    request = %{
      engine: spec,
      table_ref: @table,
      schema: schema,
      files: [%{"url" => segment.path, "snapshot" => 1, "bytes" => segment.byte_size}],
      partial_sql: "SELECT sum(id) AS s FROM analytics.events",
      allowed_paths: []
    }

    %{store: store, spec: spec, request: request, tmp_dir: tmp_dir}
  end

  describe "run/2" do
    setup do
      name = :"partial_admission_#{System.unique_integer([:positive])}"

      start_supervised!(
        {Smolquery.QueryService.Supervisor,
         name: name,
         catalog: FixedCatalog.new(%{snapshot: 1, schemas: %{}, segments: %{}}),
         engine_extensions: [],
         warm_engines: 0,
         distributed: [max_concurrent_shards: 1]}
      )

      shard = %{
        table_ref: @table,
        schema: Schema.new!([{"id", :int64}]),
        files: [],
        partial_sql: "SELECT 1 AS one",
        allowed_paths: [],
        timeout_ms: 60_000
      }

      %{name: name, shard: shard}
    end

    test "a node at max_concurrent_shards refuses the next shard and counts it, then admits once one ends",
         %{name: name, shard: shard, tmp_dir: tmp_dir} do
      slow = %{
        shard
        | partial_sql: "SELECT max(a.range * b.range) FROM range(100000) a, range(100000) b"
      }

      running = spawn(fn -> PartialWorker.run(name, slow) end)

      assert Eventually.until(
               fn -> Path.wildcard(Path.join(tmp_dir, "smolquery-partial-*")) != [] end,
               200,
               25
             ),
             "the first shard never started"

      handler = "shard-refused-#{System.unique_integer([:positive])}"
      test_pid = self()

      :telemetry.attach(
        handler,
        [:smolquery, :query, :shard, :refused],
        fn _event, _measurements, _meta, _config ->
          send(test_pid, :refused)
        end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler) end)

      assert PartialWorker.run(name, shard) == {:error, :too_many_shards}
      assert_received :refused

      Process.exit(running, :kill)

      assert Eventually.until(
               fn -> match?({:ok, _reply}, PartialWorker.run(name, shard)) end,
               100,
               20
             ),
             "the slot never came back after the running shard ended"
    end

    test "a shard killed mid-scan leaves no output directory behind",
         %{name: name, shard: shard, tmp_dir: tmp_dir} do
      running = spawn(fn -> PartialWorker.run(name, %{shard | partial_sql: @slow_sql}) end)

      assert Eventually.until(fn -> output_directories(tmp_dir) != [] end, 200, 25),
             "the shard never started"

      own_prefix =
        "smolquery-partial-" <> URI.encode(Atom.to_string(node()), &URI.char_unreserved?/1) <> "-"

      assert [directory] = output_directories(tmp_dir)
      assert Path.basename(directory) =~ ~r/\A#{Regex.escape(own_prefix)}\d+\z/

      Process.exit(running, :kill)

      assert Eventually.until(fn -> output_directories(tmp_dir) == [] end, 100, 20),
             "the killed shard left #{inspect(output_directories(tmp_dir))}"
    end
  end

  describe "sweep_abandoned/0" do
    test "removes this node's shard output and leaves another node's and other names",
         %{tmp_dir: tmp_dir} do
      own_prefix =
        "smolquery-partial-" <> URI.encode(Atom.to_string(node()), &URI.char_unreserved?/1) <> "-"

      own = [own_prefix <> "1", own_prefix <> "22"]

      kept = [
        "smolquery-partial-other%40node-1",
        "smolquery-partial-#{System.pid()}-1",
        own_prefix <> "x",
        own_prefix,
        "duckdb-os1-db"
      ]

      for entry <- own ++ kept, do: File.mkdir_p!(Path.join([tmp_dir, entry, "inner"]))

      assert Enum.sort(PartialWorker.sweep_abandoned()) == Enum.sort(own)
      refute Enum.any?(own, &File.exists?(Path.join(tmp_dir, &1)))
      assert Enum.all?(kept, &File.dir?(Path.join(tmp_dir, &1)))
    end
  end

  describe "run_standalone/1" do
    test "a standalone shard killed mid-scan leaves no output directory behind",
         %{request: request, tmp_dir: tmp_dir} do
      running =
        spawn(fn -> PartialWorker.run_standalone(%{request | partial_sql: @slow_sql}) end)

      assert Eventually.until(fn -> output_directories(tmp_dir) != [] end, 200, 25),
             "the shard never started"

      Process.exit(running, :kill)

      assert Eventually.until(fn -> output_directories(tmp_dir) == [] end, 100, 20),
             "the killed shard left #{inspect(output_directories(tmp_dir))}"
    end

    test "answers a shard with nothing but the request", %{request: request} do
      assert {:ok, %{rows: 1, file_cache: nil, parquet: parquet} = reply} =
               PartialWorker.run_standalone(request)

      assert DataFrame.to_columns(DataFrame.load_parquet!(parquet))["s"] == [6]
      assert reply.node == node()

      assert %{engine: :standalone, engine_us: engine, describe_us: describe, scan_us: scan} =
               reply.timings

      assert engine > 0 and describe > 0 and scan > 0
      assert reply.timings.worker_us >= describe + scan
      assert reply.read == nil
    end

    test "measures what the shard fetched over HTTP when asked, nothing for local files (T-706)",
         %{request: request} do
      assert {:ok, %{read: %{bytes: 0, requests: 0}}} =
               PartialWorker.run_standalone(Map.put(request, :read_bytes, true))
    end

    test "runs without lockdown when the spec says so", %{request: request} do
      request = %{request | engine: %{request.engine | lockdown: false}}
      assert {:ok, %{rows: 1}} = PartialWorker.run_standalone(request)
    end

    test "counts its cold engine as a standalone source", %{request: request} do
      parent = self()
      handler = "partial-worker-engine-#{System.unique_integer([:positive])}"

      :telemetry.attach(
        handler,
        [:smolquery, :query, :engine],
        fn _event, _measurements, meta, _config -> send(parent, {:engine, meta}) end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler) end)

      assert {:ok, _reply} = PartialWorker.run_standalone(request)
      assert_receive {:engine, %{source: :standalone}}
    end

    test "a partial over the inline max spills to the store and answers its location (T-678)",
         %{request: request, store: store} do
      key = "burst-partials/job/0.parquet"
      request = Map.put(request, :spill, %{key: key, inline_max_bytes: 0})

      assert {:ok,
              %{parquet: nil, rows: 1, spilled: %{location: location, key: ^key, bytes: bytes}}} =
               PartialWorker.run_standalone(request)

      assert bytes > 0
      assert location == Store.location(store, key)
      assert DataFrame.to_columns(DataFrame.from_parquet!(location))["s"] == [6]
    end

    test "a partial of long text is written in row groups of about 32 MB (T-727)",
         %{request: request, tmp_dir: tmp_dir} do
      database = start_supervised!({Smolquery.DuckDB, []})
      conn = start_supervised!({Connection, database: database})
      source = Path.join(tmp_dir, "long_text.parquet")

      {:ok, _copied} =
        Connection.query(
          conn,
          "COPY (SELECT repeat('abcdefgh', 128) || range AS t FROM range(60000)) " <>
            "TO #{Identifier.sql_string(source)} (FORMAT parquet, ROW_GROUP_SIZE_BYTES 8388608)"
        )

      request =
        Map.merge(request, %{
          schema: Schema.new!([{"t", :string}]),
          files: [%{"url" => source, "snapshot" => 1, "bytes" => File.stat!(source).size}],
          partial_sql: "SELECT t FROM analytics.events",
          spill: %{key: "burst-partials/job/7.parquet", inline_max_bytes: 0}
        })

      assert {:ok, %{rows: 60_000, spilled: %{location: location}}} =
               PartialWorker.run_standalone(request)

      assert {:ok, %{rows: [[count, biggest]]}} =
               Connection.query(
                 conn,
                 "SELECT count(*), max(total_uncompressed_size) " <>
                   "FROM parquet_metadata($1) WHERE path_in_schema = 't'",
                 [location]
               )

      assert count > 1
      assert biggest < 40_000_000
    end

    test "a spill with partitions is written split by the hash of its group keys (T-701)",
         %{request: request, store: store} do
      key = "burst-partials/job/3.parquet"

      request =
        Map.merge(request, %{
          partial_sql: "SELECT id % 2 AS g, sum(id) AS s FROM analytics.events GROUP BY g",
          spill: %{key: key, inline_max_bytes: 0, partitions: %{count: 4, by: "hash(\"g\")"}}
        })

      assert {:ok,
              %{
                parquet: nil,
                rows: 2,
                spilled: %{location: nil, key: ^key, bytes: bytes, parts: parts}
              }} =
               PartialWorker.run_standalone(request)

      assert length(parts) in 1..2
      assert bytes == Enum.sum_by(parts, & &1.bytes) and bytes > 0

      for %{partition: partition, key: part_key, location: location} <- parts do
        assert partition in 0..3
        assert part_key == "burst-partials/job/3-p#{partition}-0.parquet"
        assert location == Store.location(store, part_key)
      end

      rows =
        parts
        |> Enum.flat_map(fn %{location: location} ->
          frame = DataFrame.from_parquet!(location)
          assert DataFrame.names(frame) == ["g", "s"]
          Enum.zip(DataFrame.to_columns(frame)["g"], DataFrame.to_columns(frame)["s"])
        end)
        |> Enum.sort()

      assert rows == [{0, 2}, {1, 4}]
    end

    test "a small partial splits into fewer buckets, and a split that writes nothing spills whole (T-701)",
         %{request: request, store: store} do
      key = "burst-partials/job/4.parquet"
      partitions = %{count: 16, by: "hash(\"g\")"}

      small =
        Map.merge(request, %{
          partial_sql: "SELECT id AS g, sum(id) AS s FROM analytics.events GROUP BY g",
          spill: %{key: key, inline_max_bytes: 200, partitions: partitions}
        })

      assert {:ok, %{rows: 3, spilled: %{parts: parts}}} = PartialWorker.run_standalone(small)
      assert parts != [] and Enum.all?(parts, &(&1.partition in 0..5))
      location = Store.location(store, key)

      empty =
        Map.merge(request, %{
          partial_sql:
            "SELECT id % 2 AS g, sum(id) AS s FROM analytics.events WHERE id > 100 GROUP BY g",
          spill: %{key: key, inline_max_bytes: 0, partitions: partitions}
        })

      assert {:ok, %{rows: 0, spilled: %{location: ^location, key: ^key} = spilled}} =
               PartialWorker.run_standalone(empty)

      refute Map.has_key?(spilled, :parts)
    end

    test "a spill the store refuses is the shard's failure, not a crash", %{
      request: request,
      tmp_dir: tmp_dir
    } do
      not_a_dir = Path.join(tmp_dir, "a-file")
      File.write!(not_a_dir, "x")
      broken = Store.Local.new(dir: not_a_dir)

      request =
        request
        |> Map.put(:engine, %{request.engine | store: broken})
        |> Map.put(:spill, %{key: "burst-partials/job/0.parquet", inline_max_bytes: 0})

      assert {:error, {:spill_failed, {:put_failed, "burst-partials/job/0.parquet", _reason}}} =
               PartialWorker.run_standalone(request)
    end

    test "a partial under the inline max stays inline", %{request: request} do
      request =
        Map.put(request, :spill, %{
          key: "burst-partials/job/0.parquet",
          inline_max_bytes: 10_000_000
        })

      assert {:ok, %{parquet: parquet, spilled: nil}} = PartialWorker.run_standalone(request)
      assert is_binary(parquet)
    end

    test "under lockdown the shard reads nothing outside its lists, the host's tmp included (T-690)",
         %{request: request} do
      outside = parquet_in_the_hosts_tmp()
      request = %{request | partial_sql: "SELECT count(*) AS s FROM read_parquet('#{outside}')"}

      assert {:error, reason} = PartialWorker.run_standalone(request)
      assert inspect(reason) =~ ~r/Permission Error|disabled by configuration/
    end

    test "without lockdown the shard keeps the trusted posture and reads the same file",
         %{request: request} do
      outside = parquet_in_the_hosts_tmp()

      request = %{
        request
        | engine: %{request.engine | lockdown: false},
          partial_sql: "SELECT count(*) AS s FROM read_parquet('#{outside}')"
      }

      assert {:ok, %{rows: 1, parquet: parquet}} = PartialWorker.run_standalone(request)
      assert DataFrame.to_columns(DataFrame.load_parquet!(parquet))["s"] == [3]
    end

    test "the shard's output directory lives under the spill root and not past the shard",
         %{request: request, tmp_dir: tmp_dir} do
      assert output_directories(tmp_dir) == []

      assert {:ok, _reply} = PartialWorker.run_standalone(request)
      assert {:error, _reason} = PartialWorker.run_standalone(%{request | partial_sql: "SELECT"})

      assert output_directories(tmp_dir) == []
    end

    defp parquet_in_the_hosts_tmp do
      path =
        Path.join(
          System.tmp_dir!(),
          "smolquery-outside-#{System.unique_integer([:positive])}.parquet"
        )

      DataFrame.to_parquet!(DataFrame.new(%{"id" => [1, 2, 3]}), path)
      on_exit(fn -> File.rm(path) end)
      path
    end

    defp output_directories(root), do: root |> Path.join("smolquery-partial-*") |> Path.wildcard()
  end

  describe "standalone_options/1" do
    test "loads the store's extensions, sets the limits, renders only the sealed secret",
         %{spec: spec} do
      %Store{} = s3 = Store.S3.new(bucket: "sealed", staging_dir: "/tmp/staging")
      options = PartialWorker.standalone_options(%{spec | store: s3})

      assert options[:extensions] == [:httpfs, :aws]
      assert options[:settings] == [memory_limit: "256MB", threads: 2]
      assert options[:max_rows] == :infinity
      refute Keyword.has_key?(options, :temp_directory)

      assert [secret] = options[:statements]
      assert secret =~ "CREATE SECRET IF NOT EXISTS smolquery_sealed_tier"
      assert secret =~ "credential_chain"
      refute Enum.any?(options[:statements], &(&1 =~ "ATTACH"))
      refute Enum.any?(options[:statements], &(&1 =~ "smolquery_hot_tier"))
      refute Enum.any?(options[:extensions], &(&1 in [:ducklake, {:cache_httpfs, :community}]))
    end

    test "a local store needs no secret and no extra extension", %{spec: spec} do
      options = PartialWorker.standalone_options(spec)

      assert options[:extensions] == [:httpfs]
      assert options[:statements] == []
    end

    test "drops an unset thread count", %{spec: spec} do
      options = PartialWorker.standalone_options(%{spec | threads: nil})
      assert options[:settings] == [memory_limit: "256MB"]
    end

    test "on a runner the host's limits replace the coordinator's", %{spec: spec} do
      FlameParent.as_runner(runner_memory_limit: "7GB", runner_threads: 6)

      options = PartialWorker.standalone_options(spec)
      assert options[:settings] == [memory_limit: "7GB", threads: 6]
    end

    test "on a runner with no overrides the host sizes the engine, not the spec", %{spec: spec} do
      FlameParent.as_runner([])

      assert [memory_limit: memory_limit, threads: threads] =
               PartialWorker.standalone_options(spec)[:settings]

      refute memory_limit == spec.memory_limit
      assert memory_limit =~ ~r/^\d+MiB$/
      assert threads == System.schedulers_online()
    end
  end

  describe "engine_spec/1" do
    test "takes the worker's limits and the store without its keys, and no local directories",
         %{tmp_dir: tmp_dir} do
      runtime =
        Runtime.new(
          name: :partial_worker_spec_test,
          catalog: MapCatalog.new(),
          store:
            {Store.S3,
             [bucket: "sealed", staging_dir: tmp_dir, access_key_id: "k", secret_access_key: "s"]},
          allowed_directories: [tmp_dir],
          engine_extensions: [:httpfs],
          job_memory_limit: "2GB",
          read_engine_threads: 4,
          distributed: [worker_memory_limit: "1GB", worker_threads: 3],
          lockdown: true,
          clickhouse_functions: false
        )

      spec = PartialWorker.engine_spec(runtime)

      assert spec.memory_limit == "1GB"
      assert spec.threads == 3
      assert spec.extensions == [:httpfs]
      assert spec.lockdown
      refute spec.clickhouse_functions
      assert spec.allowed_directories == []
      refute Map.has_key?(spec, :temp_directory)

      assert %Store{impl: Store.S3, config: config} = spec.store
      assert config.bucket == "sealed"
      assert config.access_key_id == nil
      assert config.secret_access_key == nil
    end

    test "falls back to the job's limits and keeps the directories of a local store",
         %{tmp_dir: tmp_dir} do
      runtime =
        Runtime.new(
          name: :partial_worker_spec_fallback_test,
          catalog: MapCatalog.new(),
          store: {Store.Local, [dir: tmp_dir]},
          allowed_directories: [tmp_dir],
          job_memory_limit: "2GB",
          read_engine_threads: 4
        )

      spec = PartialWorker.engine_spec(runtime)

      assert spec.memory_limit == "2GB"
      assert spec.threads == 4
      assert tmp_dir in spec.allowed_directories
      assert %Store{impl: Store.Local} = spec.store
    end
  end

  describe "the runner's own credentials" do
    setup do
      previous = Application.get_env(:smolquery, Smolquery.QueryService)

      on_exit(fn ->
        if previous,
          do: Application.put_env(:smolquery, Smolquery.QueryService, previous),
          else: Application.delete_env(:smolquery, Smolquery.QueryService)
      end)

      %{keyless: Store.S3.new(bucket: "sealed", staging_dir: "/tmp/staging")}
    end

    test "a static key configured here for the same bucket fills a keyless request store",
         %{spec: spec, keyless: keyless} do
      put_local_store(bucket: "sealed", access_key_id: "k", secret_access_key: "s")

      options = PartialWorker.standalone_options(%{spec | store: keyless})

      assert [secret] = options[:statements]
      assert secret =~ "KEY_ID 'k'"
      assert secret =~ "SECRET 's'"
      refute secret =~ "credential_chain"
      assert options[:extensions] == [:httpfs]
    end

    test "a key for another bucket or endpoint is not used", %{spec: spec, keyless: keyless} do
      put_local_store(bucket: "other", access_key_id: "k", secret_access_key: "s")
      assert [secret] = PartialWorker.standalone_options(%{spec | store: keyless})[:statements]
      assert secret =~ "credential_chain"

      put_local_store(
        bucket: "sealed",
        endpoint: "http://minio:9000",
        access_key_id: "k",
        secret_access_key: "s"
      )

      assert [secret] = PartialWorker.standalone_options(%{spec | store: keyless})[:statements]
      assert secret =~ "credential_chain"
    end

    test "a request store that still carries keys keeps them", %{spec: spec} do
      put_local_store(bucket: "sealed", access_key_id: "local", secret_access_key: "local")

      %Store{} =
        keyed =
        Store.S3.new(
          bucket: "sealed",
          staging_dir: "/tmp/staging",
          access_key_id: "sent",
          secret_access_key: "sent"
        )

      assert [secret] = PartialWorker.standalone_options(%{spec | store: keyed})[:statements]
      assert secret =~ "KEY_ID 'sent'"
    end

    test "spill_store/1 signs the spill with this node's keys for the bucket and stages under tmp",
         %{keyless: keyless} do
      put_local_store(bucket: "sealed", access_key_id: "k", secret_access_key: "s")

      %Store{impl: Store.S3, config: config} = PartialWorker.spill_store(keyless)

      assert config.access_key_id == "k"
      assert config.secret_access_key == "s"
      assert String.starts_with?(config.staging_dir, System.tmp_dir!())

      Application.delete_env(:smolquery, Smolquery.QueryService)
      %Store{config: chain} = PartialWorker.spill_store(keyless)
      assert chain.access_key_id == nil
    end

    test "without a key of its own, the node reads through the credential chain",
         %{spec: spec, keyless: keyless} do
      Application.delete_env(:smolquery, Smolquery.QueryService)

      options = PartialWorker.standalone_options(%{spec | store: keyless})

      assert [secret] = options[:statements]
      assert secret =~ "credential_chain"
      assert :aws in options[:extensions]
    end

    defp put_local_store(options) do
      Application.put_env(:smolquery, Smolquery.QueryService,
        store: {Store.S3, Keyword.put(options, :staging_dir, "/tmp/s")}
      )
    end
  end

  defp output_directories(tmp_dir), do: Path.wildcard(Path.join(tmp_dir, "smolquery-partial-*"))
end
