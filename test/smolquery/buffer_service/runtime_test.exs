defmodule Smolquery.BufferService.RuntimeTest do
  use ExUnit.Case, async: true

  alias Smolquery.BufferService.Replicator
  alias Smolquery.BufferService.Ring
  alias Smolquery.BufferService.Runtime
  alias Smolquery.Segments.Store

  @moduletag :tmp_dir

  defp unique_name, do: :"runtime_#{:erlang.unique_integer([:positive])}"

  describe "new/1" do
    test "resolves options into handles rooted under :dir", %{tmp_dir: dir} do
      name = unique_name()
      runtime = Runtime.new(name: name, dir: dir)

      assert runtime.name == name
      assert %Store{impl: Store.Local} = runtime.store
      assert runtime.store.config.dir == Path.join(dir, "segments")
      assert runtime.manifest.log_dir == Path.join(dir, "manifests")
      assert Ring.owner(runtime.ring, {"analytics", "events"}) == node()
    end

    test "opts override the limits, and the defaults hold otherwise", %{tmp_dir: dir} do
      runtime =
        Runtime.new(
          name: unique_name(),
          dir: dir,
          write_timeout_ms: 456,
          control_timeout_ms: 123
        )

      assert runtime.write_timeout_ms == 456
      assert runtime.control_timeout_ms == 123
      assert runtime.flush_interval_ms == 1_000
      assert runtime.compression == :zstd
    end

    test "refuses an unsupported compression codec at boot, not per group commit", %{
      tmp_dir: dir
    } do
      assert_raise ArgumentError, ~r/unsupported hot-tier compression/, fn ->
        Runtime.new(name: unique_name(), dir: dir, compression: :lz4)
      end
    end

    test "refuses an unusable write pool size at boot, not at first flush", %{tmp_dir: dir} do
      for size <- [0, -1, 33, "4"] do
        assert_raise ArgumentError, ~r/unusable write pool size/, fn ->
          Runtime.new(name: unique_name(), dir: dir, write_pool_size: size)
        end
      end

      assert Runtime.new(name: unique_name(), dir: dir, write_pool_size: 32).write_pool_size ==
               32
    end

    test "catalog connections default to 4, reach the catalog engine, and are validated (T-439)",
         %{
           tmp_dir: dir
         } do
      runtime =
        Runtime.new(
          name: unique_name(),
          dir: dir,
          catalog: [metadata: "sqlite:#{dir}/c.sqlite", data_path: dir]
        )

      assert runtime.catalog_connections == 4
      assert runtime.catalog_opts[:connections] == 4

      runtime = Runtime.new(name: unique_name(), dir: dir, catalog: :none, catalog_connections: 2)
      assert runtime.catalog_connections == 2
      assert runtime.catalog_opts == nil

      assert_raise ArgumentError, ~r/catalog_connections/, fn ->
        Runtime.new(name: unique_name(), dir: dir, catalog: :none, catalog_connections: 0)
      end
    end

    test "the backlog ceilings default to nil, and refuse anything but a positive integer",
         %{tmp_dir: dir} do
      runtime = Runtime.new(name: unique_name(), dir: dir)

      assert runtime.backlog_max_entries == nil
      assert runtime.backlog_max_bytes == nil

      for {key, value} <- [
            backlog_max_entries: 0,
            backlog_max_bytes: -1,
            backlog_max_entries: "1"
          ] do
        assert_raise ArgumentError, ~r/#{key}/, fn ->
          Runtime.new([{:name, unique_name()}, {:dir, dir}, {key, value}])
        end
      end
    end

    test "claim valve factor defaults to 16 and takes an override", %{tmp_dir: dir} do
      assert Runtime.new(name: unique_name(), dir: dir).claim_valve_factor == 16

      assert Runtime.new(name: unique_name(), dir: dir, claim_valve_factor: 2).claim_valve_factor ==
               2
    end

    test "refuses a claim valve factor that would freeze empty claims", %{tmp_dir: dir} do
      for factor <- [0, -1, "2", 1.5] do
        assert_raise ArgumentError, ~r/unusable claim valve factor/, fn ->
          Runtime.new(name: unique_name(), dir: dir, claim_valve_factor: factor)
        end
      end
    end

    test "application config still wins over the host-derived defaults", %{tmp_dir: dir} do
      pinned = Application.fetch_env!(:smolquery, Smolquery.BufferService)
      runtime = Runtime.new(name: unique_name(), dir: dir)

      assert runtime.write_pool_size == Keyword.fetch!(pinned, :write_pool_size)
      assert runtime.encode_concurrency == Keyword.fetch!(pinned, :encode_concurrency)

      overridden = Runtime.new(name: unique_name(), dir: dir, write_pool_size: 4)
      assert overridden.write_pool_size == 4
    end

    test "refuses an unusable encode concurrency at boot, not at first flush", %{tmp_dir: dir} do
      for concurrency <- [0, -1, "2"] do
        assert_raise ArgumentError, ~r/unusable encode concurrency/, fn ->
          Runtime.new(name: unique_name(), dir: dir, encode_concurrency: concurrency)
        end
      end
    end

    test "refuses unusable adaptive-wait settings at boot, not at first accumulation", %{
      tmp_dir: dir
    } do
      for siblings <- [-1, "5", 2.5] do
        assert_raise ArgumentError, ~r/unusable commit siblings/, fn ->
          Runtime.new(name: unique_name(), dir: dir, commit_siblings: siblings)
        end
      end

      for interval <- [-1, "5"] do
        assert_raise ArgumentError, ~r/unusable idle flush interval/, fn ->
          Runtime.new(name: unique_name(), dir: dir, flush_idle_interval_ms: interval)
        end
      end

      off = Runtime.new(name: unique_name(), dir: dir, commit_siblings: 0)
      assert off.commit_siblings == 0
    end
  end

  describe "default_write_pool_size/0 and default_encode_concurrency/0" do
    test "size the write path from the host, not from a number frozen at build time" do
      assert Runtime.default_write_pool_size() == min(System.schedulers_online(), 32)
      assert Runtime.default_encode_concurrency() == System.schedulers_online()
    end

    test "the derived pool size is one boot would accept", %{tmp_dir: dir} do
      size = Runtime.default_write_pool_size()

      assert Runtime.new(name: unique_name(), dir: dir, write_pool_size: size).write_pool_size ==
               size
    end
  end

  describe "engines/1" do
    test "a pool of one names one engine, not a descending range", %{tmp_dir: dir} do
      name = unique_name()
      runtime = Runtime.new(name: name, dir: dir, write_pool_size: 1)

      assert Runtime.engines(runtime) == [Runtime.engine(name, 0)]
    end

    test "names every member in index order", %{tmp_dir: dir} do
      name = unique_name()
      runtime = Runtime.new(name: name, dir: dir, write_pool_size: 3)

      assert Runtime.engines(runtime) == Enum.map(0..2, &Runtime.engine(name, &1))
    end
  end

  describe "write_engine_budget/1" do
    test "divides the engine's resolved thread count by the pool size", %{tmp_dir: dir} do
      configured = Smolquery.Engine.thread_count()
      runtime = Runtime.new(name: unique_name(), dir: dir, write_pool_size: 2)

      assert Runtime.write_engine_budget(runtime) == [threads: max(div(configured, 2), 1)]
    end

    test "floors at one thread once the pool outgrows the thread count", %{tmp_dir: dir} do
      runtime = Runtime.new(name: unique_name(), dir: dir, write_pool_size: 32)

      assert Runtime.write_engine_budget(runtime)[:threads] == 1
    end

    test "an explicit thread count replaces the division", %{tmp_dir: dir} do
      runtime =
        Runtime.new(
          name: unique_name(),
          dir: dir,
          write_pool_size: 16,
          write_engine_threads: 4
        )

      assert Runtime.write_engine_budget(runtime) == [threads: 4]
    end

    test "a memory limit joins the budget only when configured", %{tmp_dir: dir} do
      unlimited = Runtime.new(name: unique_name(), dir: dir, write_pool_size: 2)
      refute Keyword.has_key?(Runtime.write_engine_budget(unlimited), :memory_limit)

      limited =
        Runtime.new(
          name: unique_name(),
          dir: dir,
          write_pool_size: 2,
          write_engine_memory_limit: "512MB"
        )

      assert Runtime.write_engine_budget(limited)[:memory_limit] == "512MB"
    end
  end

  describe "backlog_max_entries/2 and with_backlog_ceiling/1 (T-457)" do
    test "an explicit ceiling wins over the cgroup", %{tmp_dir: dir} do
      runtime = Runtime.new(name: unique_name(), dir: dir, backlog_max_entries: 12_345)

      assert Runtime.backlog_max_entries(runtime, {:ok, 6_442_450_944}) == 12_345
    end

    test "derives the ceiling from the container limit over twice the boot cost of an entry",
         %{tmp_dir: dir} do
      runtime = Runtime.new(name: unique_name(), dir: dir)
      per_entry = Runtime.boot_bytes_per_entry()

      assert Runtime.backlog_max_entries(runtime, {:ok, 6_442_450_944}) ==
               div(6_442_450_944, 2 * per_entry)

      assert Runtime.backlog_max_entries(runtime, {:ok, 1}) == 4_096
      assert Runtime.backlog_max_entries(runtime, :none) == 200_000
    end

    test "with_backlog_ceiling/1 resolves the field once, and a bare runtime admits everything",
         %{tmp_dir: dir} do
      runtime = Runtime.new(name: unique_name(), dir: dir)

      assert runtime.backlog_max_entries == nil
      assert is_integer(Runtime.with_backlog_ceiling(runtime).backlog_max_entries)
    end
  end

  describe "put/1, fetch/1, delete/1" do
    test "publishes, reads back, and withdraws", %{tmp_dir: dir} do
      name = unique_name()
      runtime = Runtime.new(name: name, dir: dir)

      assert Runtime.fetch(name) == :error
      assert Runtime.put(runtime) == :ok
      assert Runtime.fetch(name) == {:ok, runtime}
      assert Runtime.delete(name)
      assert Runtime.fetch(name) == :error
    end
  end

  describe "naming" do
    test "derives every process name from the instance name" do
      assert Runtime.supervisor(MyBuffer) == MyBuffer.Supervisor
      assert Runtime.registry(MyBuffer) == MyBuffer.Registry
      assert Runtime.manifest(MyBuffer) == MyBuffer.HotManifest
      assert Runtime.buffers(MyBuffer) == MyBuffer.Buffers
      assert Runtime.hot_server(MyBuffer) == MyBuffer.HotServer
    end

    test "via/2 registers a buffer under its table", %{tmp_dir: dir} do
      name = unique_name()
      runtime = Runtime.new(name: name, dir: dir)

      assert Runtime.via(runtime, {"analytics", "events"}) ==
               {:via, Registry, {Runtime.registry(name), {"analytics", "events"}}}
    end
  end

  describe "fullsweep_after (T-330)" do
    test "defaults to a fullsweep on every collection", %{tmp_dir: dir} do
      assert Runtime.new(name: unique_name(), dir: dir).fullsweep_after == 0
    end

    test "spawn_opt/1 carries the configured value", %{tmp_dir: dir} do
      runtime = Runtime.new(name: unique_name(), dir: dir, fullsweep_after: 25)

      assert runtime.fullsweep_after == 25
      assert Runtime.spawn_opt(runtime) == [fullsweep_after: 25]
    end

    test "refuses a negative value at boot", %{tmp_dir: dir} do
      assert_raise ArgumentError, ~r/unusable fullsweep_after/, fn ->
        Runtime.new(name: unique_name(), dir: dir, fullsweep_after: -1)
      end
    end

    test "refuses a non-integer value at boot", %{tmp_dir: dir} do
      assert_raise ArgumentError, ~r/unusable fullsweep_after/, fn ->
        Runtime.new(name: unique_name(), dir: dir, fullsweep_after: :never)
      end
    end
  end

  describe "capacity and replication gates" do
    test "warns on a byte ceiling at or below the flush trigger", %{tmp_dir: dir} do
      log =
        ExUnit.CaptureLog.capture_log(fn ->
          Runtime.new(
            name: unique_name(),
            dir: dir,
            flush_max_bytes: 100,
            max_buffered_bytes: 100
          )
        end)

      assert log =~ "max_buffered_bytes (100) is not above flush_max_bytes (100)"
    end

    test "warns on a row ceiling at or below the flush trigger", %{tmp_dir: dir} do
      log =
        ExUnit.CaptureLog.capture_log(fn ->
          Runtime.new(
            name: unique_name(),
            dir: dir,
            flush_max_rows: 10,
            max_buffered_rows: 9
          )
        end)

      assert log =~ "max_buffered_rows (9) is not above flush_max_rows (10)"
    end

    test "a pair with headroom logs nothing", %{tmp_dir: dir} do
      log =
        ExUnit.CaptureLog.capture_log(fn ->
          Runtime.new(name: unique_name(), dir: dir)
        end)

      refute log =~ "is not above"
    end

    test "keeps batch ids as long as their entries unless a time is set", %{tmp_dir: dir} do
      keep = fn opts ->
        Runtime.new([name: unique_name(), dir: dir] ++ opts).manifest.batch_id_keep_ms
      end

      assert keep.([]) == nil
      assert keep.(batch_id_keep_ms: 15_000) == 15_000

      for refused <- [0, -1, "15000"] do
        assert_raise ArgumentError, ~r/batch_id_keep_ms/, fn ->
          keep.(batch_id_keep_ms: refused)
        end
      end
    end

    test "refuses SegmentShipping below a factor of 2, in either shape", %{tmp_dir: dir} do
      assert_raise ArgumentError, ~r/replication factor of at least 2/, fn ->
        Runtime.new(
          name: unique_name(),
          dir: dir,
          replicator: {Replicator.SegmentShipping, replication_factor: 1}
        )
      end

      prebuilt = Replicator.new({Replicator.SegmentShipping, replication_factor: 1})

      assert_raise ArgumentError, ~r/replication factor of at least 2/, fn ->
        Runtime.new(name: unique_name(), dir: dir, replicator: prebuilt)
      end
    end

    test "accepts SegmentShipping at a factor of 2", %{tmp_dir: dir} do
      runtime =
        Runtime.new(
          name: unique_name(),
          dir: dir,
          replicator: {Replicator.SegmentShipping, replication_factor: 2}
        )

      assert Replicator.redundancy(runtime.replicator) == 1
    end
  end
end
