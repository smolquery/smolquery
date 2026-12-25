defmodule Smolquery.BufferService.TableBuffer.CommitLogTest do
  use ExUnit.Case, async: true

  alias Smolquery.BufferService
  alias Smolquery.BufferService.Client
  alias Smolquery.BufferService.Endpoint
  alias Smolquery.BufferService.HotManifest
  alias Smolquery.BufferService.HotServer
  alias Smolquery.BufferService.Replicator
  alias Smolquery.BufferService.Runtime
  alias Smolquery.BufferService.TableBuffer
  alias Smolquery.BufferService.TableBuffer.CommitLog
  alias Smolquery.BufferService.TableBuffer.Committer
  alias Smolquery.Catalog
  alias Smolquery.InternalSecret
  alias Smolquery.Schema
  alias Smolquery.Schema.Field
  alias Smolquery.Segments.Store
  alias Smolquery.Test.Eventually
  alias Smolquery.Test.MapCatalog

  defmodule Replicated do
    @behaviour Smolquery.BufferService.Replicator

    @impl Replicator
    def new(_opts), do: nil

    @impl Replicator
    def commit(_config, _commit), do: :ok

    @impl Replicator
    def append(_config, _mutation), do: :ok

    @impl Replicator
    def redundancy(_config), do: 1
  end

  defmodule RefusingStore do
    @behaviour Smolquery.Segments.Store

    def new(dir, refuse),
      do: %Store{impl: __MODULE__, config: {Store.Local.new(dir: dir), refuse}}

    @impl Store
    def put({local, refuse}, key, encoder) do
      if :atomics.get(refuse, 1) == 1,
        do: {:error, {:put_failed, key, :enospc}},
        else: Store.put(local, key, encoder)
    end

    @impl Store
    def location({local, _refuse}, key), do: Store.location(local, key)

    @impl Store
    def list({local, _refuse}, prefix), do: Store.list(local, prefix)

    @impl Store
    def delete({local, _refuse}, key), do: Store.delete(local, key)

    @impl Store
    def shared?(_config), do: false

    @impl Store
    def sweep_staging({local, _refuse}, age_ms), do: Store.sweep_staging(local, age_ms)
  end

  @moduletag :tmp_dir

  @table {"metrics", "samples"}

  defp schema do
    fields = [{"series", :int64, nullable: false}, {"value", :float64}]

    %{Schema.new!(fields) | clustering: ["series"]}
  end

  defp batch(series, opts \\ []) do
    columns = %{
      "series" => for(id <- series, into: <<>>, do: <<id::little-signed-64>>),
      "value" => for(id <- series, into: <<>>, do: <<id / 2::little-float-64>>)
    }

    %{
      schema: schema(),
      columns: %{count: Enum.count(series), columns: columns},
      byte_size: 16 * Enum.count(series)
    }
    |> Map.merge(Map.new(opts))
  end

  defp start_service(context, opts \\ []) do
    opts =
      Keyword.merge(
        [
          name: :"buffer_#{:erlang.unique_integer([:positive])}",
          dir: Path.join(context.tmp_dir, "buffer"),
          flush_interval_ms: 60_000
        ],
        opts
      )

    name = Keyword.fetch!(opts, :name)
    start_supervised!({BufferService.Supervisor, opts}, id: name)
    on_exit(fn -> Runtime.delete(name) end)
    {:ok, runtime} = Runtime.fetch(name)

    %{name: name, runtime: runtime}
  end

  defp logs(context),
    do: Path.wildcard(Path.join(context.tmp_dir, "buffer/**/*.rows"))

  defp buffer(%{name: name}) do
    [{pid, _load}] = Registry.lookup(Runtime.registry(name), @table)
    pid
  end

  defp kill(service) do
    pid = buffer(service)
    reference = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^reference, :process, ^pid, :killed}
  end

  defp rows(entries), do: Enum.sum_by(entries, & &1.row_count)

  describe "the file" do
    setup context do
      service = start_service(context)
      {:ok, _ack} = Client.write_batch(service.name, @table, batch(1..1))
      :ok = Endpoint.settle(service.runtime, @table)

      service
    end

    defp record(series) do
      %{columns: columns, byte_size: bytes} = batch(series)

      %{
        schema: schema(),
        chunks: [{:columns, columns}],
        batch_ids: ["batch-#{Enum.at(series, 0)}"],
        row_count: Enum.count(series),
        byte_size: bytes
      }
    end

    test "gives back what was appended", %{runtime: runtime} do
      {:ok, log} = CommitLog.open(runtime, @table)
      :ok = CommitLog.append(log, record(1..3))
      :ok = CommitLog.append(log, record(4..5))
      :ok = CommitLog.close(log)

      assert CommitLog.unwritten(runtime, @table) == [{log.id, [record(1..3), record(4..5)]}]
    end

    test "stops at a torn record and at a wrong checksum", context do
      for damage <- [
            &binary_part(&1, 0, byte_size(&1) - 1),
            &(&1 <> <<0, 0, 0, 1, 9, 9, 9, 9, 7>>)
          ] do
        {:ok, log} = CommitLog.open(context.runtime, @table)
        :ok = CommitLog.append(log, record(1..3))
        :ok = CommitLog.append(log, record(4..5))
        :ok = CommitLog.close(log)
        [path] = logs(context)
        File.write!(path, damage.(File.read!(path)))

        [{_id, records}] = CommitLog.unwritten(context.runtime, @table)
        assert record(1..3) == hd(records)
        :ok = CommitLog.delete(context.runtime, @table, log.id)
      end
    end

    test "deletes an empty log and one whose segment the manifest holds", context do
      {:ok, empty} = CommitLog.open(context.runtime, @table)
      :ok = CommitLog.close(empty)

      [entry] = HotManifest.entries(context.runtime.manifest, @table)
      {:ok, manifest_log} = HotManifest.log_path(context.runtime.manifest, @table)
      File.write!(Path.join(Path.dirname(manifest_log), entry.id <> ".rows"), "done")

      assert CommitLog.any?(context.runtime, @table)
      assert CommitLog.unwritten(context.runtime, @table) == []
      refute CommitLog.any?(context.runtime, @table)
    end
  end

  describe "a commit" do
    test "answers from the log and writes one segment for many commits", context do
      service = start_service(context)

      for id <- 1..5,
          do: {:ok, %{row_count: 1}} = Client.write_batch(service.name, @table, batch(id..id))

      assert HotManifest.entries(service.runtime.manifest, @table) == []
      assert [_log] = logs(context)

      assert {:ok, [entry]} = Client.hot_manifest(service.name, @table)
      assert entry.row_count == 5
      assert logs(context) == []
    end

    test "is in the manifest that the hot server answers with", context do
      service = start_service(context, hot_server_port: 0)
      {:ok, _ack} = Client.write_batch(service.name, @table, batch(1..4))

      url = HotServer.base_url(service.name) <> "/v1/datasets/metrics/tables/samples/manifest"

      assert [%{"row_count" => 4}] =
               Req.get!(url, headers: [{InternalSecret.header(), InternalSecret.value()}]).body
    end

    test "becomes a segment after the flush interval without a reader", context do
      service = start_service(context, flush_interval_ms: 30)
      {:ok, _ack} = Client.write_batch(service.name, @table, batch(1..4))

      assert Eventually.until(fn ->
               rows(HotManifest.entries(service.runtime.manifest, @table)) == 4
             end)
    end

    test "becomes a segment once the tail is full", context do
      service = start_service(context, flush_max_rows: 10)
      {:ok, _ack} = Client.write_batch(service.name, @table, batch(1..6))
      {:ok, _ack} = Client.write_batch(service.name, @table, batch(7..12))

      assert Eventually.until(fn ->
               rows(HotManifest.entries(service.runtime.manifest, @table)) == 12
             end)
    end

    test "sent again is a duplicate while logged and after it landed", context do
      service = start_service(context)
      batch = batch(1..4, batch_id: "once")

      for _try <- 1..3,
          do: assert({:ok, %{row_count: 4}} = Client.write_batch(service.name, @table, batch))

      assert {:ok, entries} = Client.hot_manifest(service.name, @table)
      assert rows(entries) == 4
    end

    test "with replicas goes to a segment as before", context do
      service = start_service(context, replicator: {Replicated, []}, flush_interval_ms: 20)
      {:ok, %{segment_id: id}} = Client.write_batch(service.name, @table, batch(1..4))

      assert is_binary(id)
      assert logs(context) == []
    end
  end

  describe "the commit rule" do
    setup do
      handler = "log-trigger-#{:erlang.unique_integer([:positive])}"
      test = self()

      :telemetry.attach(
        handler,
        [:smolquery, :buffer, :flush_trigger],
        fn _event, %{rows: rows}, meta, _config ->
          send(test, {:flush_trigger, self(), meta.reason, rows})
        end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler) end)
    end

    defp commit_while_three_arrive(service) do
      buffer = buffer(service)
      test = self()

      holder =
        Task.async(fn ->
          Committer.with_log(Runtime.committer_via(service.runtime, @table), fn _log ->
            send(test, {:held, self()})
            receive do: (:release -> :ok)
          end)
        end)

      assert_receive {:held, held}
      first = write_later(service, 2)
      assert_receive {:flush_trigger, ^buffer, :returned, 1}

      later = for id <- 3..5, do: write_later(service, id)
      assert Eventually.until(fn -> :sys.get_state(buffer).row_count == 3 end)
      send(held, :release)
      assert {:ok, %{row_count: 1}} = Task.await(first)
      assert Task.await(holder) == :ok

      later
    end

    defp write_later(service, id),
      do: Task.async(fn -> Client.write_batch(service.name, @table, batch(id..id)) end)

    test "a quiet table commits at once", context do
      service = start_service(context, commit_siblings: 5, flush_idle_interval_ms: 5_000)

      assert {:ok, %{row_count: 1}} = Client.write_batch(service.name, @table, batch(1..1))
      buffer = buffer(service)
      assert_receive {:flush_trigger, ^buffer, :ready, 1}
    end

    test "what arrives during a commit shares the next with the callers it answered", context do
      service = start_service(context, commit_siblings: 5, flush_idle_interval_ms: 5_000)
      {:ok, _ack} = Client.write_batch(service.name, @table, batch(1..1))
      buffer = buffer(service)

      later = commit_while_three_arrive(service)
      refute_receive {:flush_trigger, ^buffer, _reason, 3}, 50

      returned = write_later(service, 6)
      assert_receive {:flush_trigger, ^buffer, :returned, 4}
      assert Enum.all?(Task.await_many([returned | later]), &match?({:ok, _ack}, &1))
    end

    test "waits for a caller that stays away no longer than the idle window", context do
      service = start_service(context, commit_siblings: 5, flush_idle_interval_ms: 100)
      {:ok, _ack} = Client.write_batch(service.name, @table, batch(1..1))
      buffer = buffer(service)

      later = commit_while_three_arrive(service)
      assert_receive {:flush_trigger, ^buffer, :idle, 3}, 1_000
      assert Enum.all?(Task.await_many(later), &match?({:ok, _ack}, &1))

      Process.sleep(150)
      assert {:ok, _ack} = Client.write_batch(service.name, @table, batch(6..6))
      assert_receive {:flush_trigger, ^buffer, :ready, 1}
    end
  end

  describe "column ids against the catalog (T-439)" do
    setup context do
      catalog = MapCatalog.new()
      :ok = Catalog.create_dataset(catalog, "metrics")
      :ok = Catalog.create_table(catalog, @table, schema())
      {:ok, identified} = Catalog.table_schema(catalog, @table)

      Map.merge(start_service(context, catalog: catalog), %{
        catalog: catalog,
        identified: %{identified | clustering: ["series"]}
      })
    end

    test "a column dropped and added again refuses the old id at once, inside the second",
         %{name: name, catalog: catalog, identified: before} do
      assert {:ok, _ack} = Client.write_batch(name, @table, %{batch(1..1) | schema: before})

      :ok = Catalog.alter_table(catalog, @table, {:drop_column, "value"})
      :ok = Catalog.alter_table(catalog, @table, {:add_column, Field.new!("value", :float64)})

      assert Client.write_batch(name, @table, %{batch(2..2) | schema: before}) ==
               {:error, {:stale_schema, @table, ["value"]}}

      assert {:ok, [%{row_count: 1}]} = Client.hot_manifest(name, @table)
    end
  end

  describe "a crash" do
    test "of the buffer loses no acked row, and a reader waits for them", context do
      service = start_service(context)
      {:ok, _ack} = Client.write_batch(service.name, @table, batch(1..4, batch_id: "first"))
      {:ok, _ack} = Client.write_batch(service.name, @table, batch(5..6, batch_id: "second"))

      kill(service)

      assert Eventually.until(fn ->
               match?({:ok, [%{row_count: 6}]}, Client.hot_manifest(service.name, @table))
             end)

      assert {:ok, _ack} =
               Client.write_batch(service.name, @table, batch(1..4, batch_id: "first"))

      assert {:ok, entries} = Client.hot_manifest(service.name, @table)
      assert rows(entries) == 6
    end

    test "between the segment and the deletion of the log writes nothing twice", context do
      service = start_service(context)
      {:ok, _ack} = Client.write_batch(service.name, @table, batch(1..4))
      [path] = logs(context)
      copy = File.read!(path)
      :ok = Endpoint.settle(service.runtime, @table)
      File.write!(path, copy)

      kill(service)

      assert Eventually.until(fn ->
               logs(context) == [] and
                 match?({:ok, [%{row_count: 4}]}, Client.hot_manifest(service.name, @table))
             end)
    end
  end

  describe "a shutdown" do
    test "leaves the rows in the log and the next start serves them", context do
      service = start_service(context)
      {:ok, _ack} = Client.write_batch(service.name, @table, batch(1..4))
      :ok = stop_supervised(service.name)

      assert [_log] = logs(context)

      again = start_service(context)

      assert {:ok, [%{row_count: 4}]} = Client.hot_manifest(again.name, @table)
      assert logs(context) == []
    end
  end

  describe "a store that refuses the segment" do
    test "keeps the rows, fails the reader, and lands them later", context do
      refuse = :atomics.new(1, [])
      :atomics.put(refuse, 1, 1)
      dir = Path.join(context.tmp_dir, "buffer/segments")

      service =
        start_service(context, store: RefusingStore.new(dir, refuse), control_timeout_ms: 100)

      {:ok, _ack} = Client.write_batch(service.name, @table, batch(1..4))

      assert {:error, _unavailable} = Client.hot_manifest(service.name, @table)
      assert [log] = logs(context)

      left_over = Path.join([dir, "metrics/samples", Path.basename(log, ".rows") <> ".parquet"])
      File.mkdir_p!(Path.dirname(left_over))
      File.write!(left_over, "of an encoder that died")
      :atomics.put(refuse, 1, 0)

      assert Eventually.until(
               fn ->
                 match?({:ok, [%{row_count: 4}]}, Client.hot_manifest(service.name, @table))
               end,
               300
             )
    end
  end

  test "a flush puts the logged rows into the manifest", context do
    service = start_service(context)
    {:ok, _ack} = Client.write_batch(service.name, @table, batch(1..4))
    :ok = TableBuffer.flush(buffer(service))

    assert rows(HotManifest.entries(service.runtime.manifest, @table)) == 4
  end
end
