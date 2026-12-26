defmodule Smolquery.BufferService.TableBuffer.CommitLogTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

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
    def fetch({local, _refuse}, location, into), do: Store.fetch(local, location, into)

    @impl Store
    def list({local, _refuse}, prefix), do: Store.list(local, prefix)

    @impl Store
    def delete({local, _refuse}, key), do: Store.delete(local, key)

    @impl Store
    def shared?(_config), do: false

    @impl Store
    def sweep_staging({local, _refuse}, age_ms), do: Store.sweep_staging(local, age_ms)
  end

  defmodule ReplicaBackLater do
    @behaviour Smolquery.BufferService.Replicator

    @impl Replicator
    def new(commits), do: commits

    @impl Replicator
    def commit(commits, _commit),
      do: if(:atomics.add_get(commits, 1, 1) == 1, do: {:error, :replica_away}, else: :ok)

    @impl Replicator
    def append(_commits, _mutation), do: {:error, :replica_away}

    @impl Replicator
    def redundancy(_commits), do: 1
  end

  defmodule SlowDrop do
    @moduledoc "A follower that fails the first commit and gets a drop when the test lets it."
    @behaviour Smolquery.BufferService.Replicator

    @impl Replicator
    def new(config), do: config

    @impl Replicator
    def commit(%{copies: copies, commits: commits}, %{entry: %{id: id}}) do
      if :atomics.add_get(commits, 1, 1) == 1,
        do: {:error, :replica_away},
        else: :ets.insert(copies, {id}) && :ok
    end

    @impl Replicator
    def append(%{copies: copies, test: test}, %{op: :drop, args: %{ids: [id]}}) do
      send(test, {:drop_on_its_way, self(), id})
      receive do: (:arrive -> :ets.delete(copies, id) && :ok)
    end

    def append(_config, _mutation), do: :ok

    @impl Replicator
    def redundancy(_config), do: 1
  end

  defmodule FailingDisk do
    @moduledoc "A raw file that takes what is written and cannot sync it, once."

    def over({:file_descriptor, _module, _data} = file),
      do: {:file_descriptor, __MODULE__, {file, :atomics.new(1, [])}}

    def write({_tag, _module, {file, _syncs}}, bytes), do: :file.write(file, bytes)
    def position({_tag, _module, {file, _syncs}}, at), do: :file.position(file, at)
    def truncate({_tag, _module, {file, _syncs}}), do: :file.truncate(file)
    def close({_tag, _module, {file, _syncs}}), do: :file.close(file)

    def sync({_tag, _module, {file, syncs}}),
      do: if(:atomics.add_get(syncs, 1, 1) == 1, do: {:error, :eio}, else: :file.sync(file))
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

  defp committer(%{runtime: runtime}),
    do: runtime |> Runtime.committer_via(@table) |> GenServer.whereis()

  defp store_that_refuses(context) do
    refuse = :atomics.new(1, [])
    :atomics.put(refuse, 1, 1)

    {RefusingStore.new(Path.join(context.tmp_dir, "buffer/segments"), refuse), refuse}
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
      {:ok, log} = CommitLog.append(log, record(1..3))
      {:ok, log} = CommitLog.append(log, record(4..5))
      :ok = CommitLog.close(log)

      assert CommitLog.leftover(runtime, @table) == [{log.id, [record(1..3), record(4..5)]}]
    end

    defp damaged_log(context, damage) do
      {:ok, log} = CommitLog.open(context.runtime, @table)
      {:ok, %{size: second} = log} = CommitLog.append(log, record(1..3))
      {:ok, %{size: third} = log} = CommitLog.append(log, record(4..5))
      {:ok, log} = CommitLog.append(log, record(6..6))
      :ok = CommitLog.close(log)
      [path] = logs(context)
      File.write!(path, damage.(File.read!(path), second, third))

      {log, path}
    end

    defp said_of_leftover(context, damage) do
      {log, path} = damaged_log(context, damage)

      {leftover, said} =
        with_log(fn -> CommitLog.leftover(context.runtime, @table) end)

      kept? = File.exists?(path <> ".damaged")
      :ok = CommitLog.delete(context.runtime, @table, log.id)
      _deleted = File.rm(path <> ".damaged")
      assert [{id, records}] = leftover
      assert id == log.id
      assert kept? == (said =~ path)

      {records, kept?}
    end

    test "passes over zeros behind the last record", context do
      assert said_of_leftover(context, fn file, _second, _third ->
               file <> <<0::size(4096)-unit(8)>>
             end) == {[record(1..3), record(4..5), record(6..6)], false}
    end

    test "says so and keeps the file when it cannot read a part of it", context do
      [first, second, third] = [record(1..3), record(4..5), record(6..6)]

      for {damage, readable} <- [
            {fn file, _second, _third -> binary_part(file, 0, byte_size(file) - 1) end,
             [first, second]},
            {fn file, _second, _third -> file <> <<0, 0, 0, 1, 9, 9, 9, 9, 7>> end,
             [first, second, third]},
            {fn file, _second, third_at ->
               zeros(file, third_at + 8, byte_size(file) - third_at - 8)
             end, [first, second]},
            {fn file, second_at, third_at ->
               zeros(file, second_at + 4, third_at - second_at - 4)
             end, [first, third]},
            {fn file, second_at, _third -> zeros(file, second_at, 8) end, [first]},
            {fn file, second_at, _third -> zeros(file, second_at + 3, 1) end, [first]}
          ],
          do: assert(said_of_leftover(context, damage) == {readable, true})
    end

    defp zeros(file, at, length) do
      <<before::binary-size(^at), _damaged::binary-size(^length), rest::binary>> = file
      <<before::binary, 0::size(length)-unit(8), rest::binary>>
    end

    test "is not taken for missing when its directory cannot be listed", context do
      table = {"metrics", "unlisted"}
      {:ok, manifest_log} = HotManifest.log_path(context.runtime.manifest, table)
      File.write!(Path.dirname(manifest_log), "a file, so it cannot be listed")

      assert {:commit_logs_not_listed, _directory, :enotdir} =
               catch_exit(CommitLog.leftover(context.runtime, table))

      assert Endpoint.settle(context.runtime, table) == {:error, :buffer_unavailable}
    end

    test "of a later release is kept, and the table answers nobody", context do
      table = {"metrics", "later"}
      {:ok, manifest_log} = HotManifest.log_path(context.runtime.manifest, table)
      File.mkdir_p!(Path.dirname(manifest_log))
      {:ok, log} = CommitLog.open(context.runtime, table)
      :ok = CommitLog.close(log)
      path = Path.join(Path.dirname(manifest_log), log.id <> ".rows")
      body = {2, %{}} |> :erlang.term_to_iovec() |> :zstd.compress() |> IO.iodata_to_binary()
      later = <<byte_size(body)::32, :erlang.crc32(body)::32, body::binary>>
      File.write!(path, later)

      assert catch_exit(CommitLog.leftover(context.runtime, table)) ==
               {:commit_log_of_a_later_release, 2}

      capture_log(fn ->
        assert {:error, _reason} = Endpoint.settle(context.runtime, table)
      end)

      assert File.read!(path) == later
    end

    test "cuts off a record that could not be synced", context do
      {:ok, log} = CommitLog.open(context.runtime, @table)
      {:ok, log} = CommitLog.append(log, record(1..3))
      failing = %{log | file: FailingDisk.over(log.file)}

      assert CommitLog.append(failing, record(4..5)) == {:error, :eio}
      :ok = CommitLog.close(log)
      assert CommitLog.leftover(context.runtime, @table) == [{log.id, [record(1..3)]}]
    end

    test "lists an empty log and one whose segment the manifest holds as done", context do
      {:ok, empty} = CommitLog.open(context.runtime, @table)
      :ok = CommitLog.close(empty)

      [entry] = HotManifest.entries(context.runtime.manifest, @table)
      {:ok, manifest_log} = HotManifest.log_path(context.runtime.manifest, @table)
      File.write!(Path.join(Path.dirname(manifest_log), entry.id <> ".rows"), "done")

      assert Enum.sort(CommitLog.leftover(context.runtime, @table)) ==
               Enum.sort([{empty.id, []}, {entry.id, []}])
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

  describe "a commit that the disk refuses" do
    defp fail_next_sync(service) do
      :sys.replace_state(committer(service), fn %{rows_log: log} = state ->
        %{state | rows_log: %{log | file: FailingDisk.over(log.file)}}
      end)
    end

    test "does not come back after a crash, and is taken when it is sent again", context do
      {store, refuse} = store_that_refuses(context)
      service = start_service(context, store: store)
      {:ok, _ack} = Client.write_batch(service.name, @table, batch(1..4, batch_id: "first"))
      fail_next_sync(service)
      second = batch(5..6, batch_id: "second")

      capture_log(fn ->
        assert Client.write_batch(service.name, @table, second) ==
                 {:error, {:commit_log_failed, :eio}}

        assert {:ok, %{row_count: 2}} = Client.write_batch(service.name, @table, second)
        :ok = stop_supervised(service.name)
      end)

      :atomics.put(refuse, 1, 0)
      again = start_service(context, store: store)
      assert {:ok, entries} = Client.hot_manifest(again.name, @table)
      assert rows(entries) == 6
      assert logs(context) == []
    end

    test "leaves no file of a log that holds nothing else", context do
      service = start_service(context)
      {:ok, _ack} = Client.write_batch(service.name, @table, batch(1..4))
      {:ok, _entries} = Client.hot_manifest(service.name, @table)

      :sys.replace_state(committer(service), fn state ->
        {:ok, log} = CommitLog.open(service.runtime, @table)
        %{state | rows_log: log}
      end)

      fail_next_sync(service)

      assert {:error, {:commit_log_failed, :eio}} =
               Client.write_batch(service.name, @table, batch(5..6))

      assert logs(context) == []
    end
  end

  describe "while no segment can be written" do
    test "the tails in memory and on disk stay few, also after a restart", context do
      {store, refuse} = store_that_refuses(context)
      opts = [store: store, encode_concurrency: 1, flush_interval_ms: 5, control_timeout_ms: 10]

      capture_log(fn ->
        service = start_service(context, opts)

        for id <- 1..15 do
          {:ok, _ack} = Client.write_batch(service.name, @table, batch(id..id))
          Process.sleep(8)
          {:error, _unavailable} = Client.hot_manifest(service.name, @table)
        end

        assert map_size(:sys.get_state(committer(service)).encoding) == 1
        assert [_encoding, _tail] = logs(context)
        :ok = stop_supervised(service.name)

        again = start_service(context, opts)
        {:error, _unavailable} = Client.hot_manifest(again.name, @table)
        writer = Task.async(fn -> Client.write_batch(again.name, @table, batch(16..16)) end)
        Process.sleep(50)

        assert [_encoding, _tail] = logs(context)
        :atomics.put(refuse, 1, 0)
        assert {:ok, %{row_count: 1}} = Task.await(writer)

        assert Eventually.until(fn ->
                 case Client.hot_manifest(again.name, @table) do
                   {:ok, entries} -> rows(entries) == 16
                   {:error, _unavailable} -> false
                 end
               end)
      end)
    end

    test "a commit with another schema is not logged on top of a full house", context do
      {store, refuse} = store_that_refuses(context)
      service = start_service(context, store: store, encode_concurrency: 1)
      other = %{schema() | fields: Enum.map(schema().fields, &%{&1 | id: 7})}

      capture_log(fn ->
        write = fn schema, id ->
          Client.write_batch(service.name, @table, %{batch(id..id) | schema: schema})
        end

        for {schema, id} <- [{schema(), 1}, {other, 2}, {schema(), 3}],
            do: assert({:ok, _ack} = write.(schema, id))

        writers =
          for {schema, id} <- [{other, 4}, {schema(), 5}],
              do: Task.async(fn -> write.(schema, id) end)

        assert Enum.map(Task.yield_many(writers, 100), &elem(&1, 1)) == [nil, nil]
        assert [_first, _second, _tail] = logs(context)
        :atomics.put(refuse, 1, 0)
        assert Enum.all?(Task.await_many(writers), &match?({:ok, _ack}, &1))
      end)

      assert {:ok, entries} = Client.hot_manifest(service.name, @table)
      assert rows(entries) == 5
    end

    test "a batch sent again is answered at once and holds up no other writer", context do
      {store, _refuse} = store_that_refuses(context)
      service = start_service(context, store: store, control_timeout_ms: 10)
      first = batch(1..4, batch_id: "first")

      capture_log(fn ->
        {:ok, %{row_count: 4}} = Client.write_batch(service.name, @table, first)
        {:error, _unavailable} = Client.hot_manifest(service.name, @table)

        assert {:ok, %{row_count: 4}} = Client.write_batch(service.name, @table, first)
        assert {:ok, %{row_count: 1}} = Client.write_batch(service.name, @table, batch(9..9))

        kill(service)

        assert Eventually.until(fn ->
                 match?({:ok, %{row_count: 4}}, Client.write_batch(service.name, @table, first))
               end)

        assert map_size(:sys.get_state(buffer(service)).logged_acks) == 1
      end)
    end
  end

  describe "a read while the buffer starts" do
    defp end_buffer(service, table) do
      [{pid, _load}] = Registry.lookup(Runtime.registry(service.name), table)
      partition = {:via, PartitionSupervisor, {Runtime.buffers(service.name), table}}
      :ok = DynamicSupervisor.terminate_child(GenServer.whereis(partition), pid)
    end

    test "waits for the rows of its log, also when writers came first", context do
      service = start_service(context, commit_siblings: 5)

      for round <- 1..20 do
        table = {"metrics", "round_#{round}"}
        {:ok, _ack} = Client.write_batch(service.name, table, batch(1..4))
        end_buffer(service, table)

        writers =
          for writer <- 1..8 do
            Task.async(fn ->
              for id <- 1..6,
                  do: Client.write_batch(service.name, table, batch([writer * 9 + id]))
            end)
          end

        assert {:ok, entries} = Client.hot_manifest(service.name, table)
        assert Enum.any?(entries, &(&1.stats["series"].min == 1))
        Task.await_many(writers)
      end
    end

    test "looks again when the registry still names the buffer that died", context do
      service = start_service(context)
      {:ok, _ack} = Client.write_batch(service.name, @table, batch(1..4))

      partitions =
        for {_id, pid, _type, _modules} <-
              Supervisor.which_children(Runtime.registry(service.name)),
            do: pid

      Enum.each(partitions, &:sys.suspend/1)
      end_buffer(service, @table)
      reader = Task.async(fn -> Client.hot_manifest(service.name, @table) end)
      Process.sleep(15)
      Enum.each(partitions, &:sys.resume/1)

      assert {:ok, entries} = Task.await(reader)
      assert rows(entries) == 4
    end

    test "is answered for a table of rows too", context do
      service = start_service(context, flush_interval_ms: 20)
      rows = %{schema: Schema.new!([{"id", :int64}]), rows: [%{"id" => 1}]}

      for round <- 1..40 do
        table = {"text", "round_#{round}"}
        writer = Task.async(fn -> Client.write_batch(service.name, table, rows) end)

        readers =
          for _reader <- 1..4,
              do:
                Task.async(fn ->
                  for _read <- 1..5, do: Client.hot_manifest(service.name, table)
                end)

        answers = readers |> Task.await_many() |> List.flatten()
        assert Enum.all?(answers, &match?({:ok, _entries}, &1))
        {:ok, _ack} = Task.await(writer)
      end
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

    defp hold_committer(service) do
      test = self()

      holder =
        Task.async(fn ->
          Committer.with_log(Runtime.committer_via(service.runtime, @table), fn _log ->
            send(test, {:held, self()})
            receive do: (:release -> :ok)
          end)
        end)

      assert_receive {:held, held}
      {holder, held}
    end

    defp commit_while_three_arrive(service) do
      buffer = buffer(service)
      {holder, held} = hold_committer(service)
      first = write_later(service, 2)
      assert_receive {:flush_trigger, ^buffer, :returned, 1}

      later = for id <- 3..5, do: write_later(service, id)
      assert Eventually.until(fn -> :sys.get_state(buffer).row_count == 3 end)
      send(held, :release)
      assert {:ok, %{row_count: 1}} = Task.await(first)
      assert Task.await(holder) == :ok

      later
    end

    defp write_later(service, id, opts \\ []),
      do: Task.async(fn -> Client.write_batch(service.name, @table, batch(id..id, opts)) end)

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

    test "commits what waits also when a batch in flight is sent again", context do
      service = start_service(context)
      {:ok, _ack} = Client.write_batch(service.name, @table, batch(1..1))
      buffer = buffer(service)
      {holder, held} = hold_committer(service)

      first = write_later(service, 2, batch_id: "first")
      assert Eventually.until(fn -> :sys.get_state(buffer).in_flight == 1 end)
      second = write_later(service, 3, batch_id: "second")
      assert Eventually.until(fn -> :sys.get_state(buffer).row_count == 1 end)
      again = write_later(service, 2, batch_id: "first")

      assert Eventually.until(fn ->
               {:current_stacktrace, calls} = Process.info(buffer, :current_stacktrace)
               Enum.any?(calls, &match?({TableBuffer, :await_answers, _arity, _at}, &1))
             end)

      send(held, :release)
      assert Task.await(holder) == :ok
      answers = Task.await_many([first, second, again])
      assert Enum.all?(answers, &match?({:ok, %{row_count: 1}}, &1))
      assert {:ok, entries} = Client.hot_manifest(service.name, @table)
      assert rows(entries) == 3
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

  describe "a log that is done" do
    test "and cannot be deleted is tried again until it is gone", context do
      service = start_service(context)
      {:ok, _ack} = Client.write_batch(service.name, @table, batch(1..4))
      {:ok, [entry]} = Client.hot_manifest(service.name, @table)
      {:ok, manifest_log} = HotManifest.log_path(service.runtime.manifest, @table)
      path = Path.join(Path.dirname(manifest_log), entry.id <> ".rows")
      File.mkdir!(path)
      registry = Runtime.registry(service.name)
      died = buffer(service)

      said =
        capture_log(fn ->
          kill(service)

          assert Eventually.until(fn ->
                   match?(
                     [{pid, load}] when pid != died and is_reference(load),
                     Registry.lookup(registry, @table)
                   )
                 end)

          _started = :sys.get_state(buffer(service))
          File.rmdir!(path)
          File.write!(path, "done")
          assert Eventually.until(fn -> not File.exists?(path) end, 300)
        end)

      assert said =~ "could not be deleted"
      assert {:ok, [%{row_count: 4}]} = Client.hot_manifest(service.name, @table)
    end
  end

  describe "replicas that are switched on over a log" do
    test "keep the copy of the second attempt when the first one failed", context do
      service = start_service(context)
      {:ok, _ack} = Client.write_batch(service.name, @table, batch(1..4))
      :ok = stop_supervised(service.name)

      capture_log(fn ->
        again =
          start_service(context, replicator: {ReplicaBackLater, :atomics.new(1, [])})

        assert Eventually.until(
                 fn ->
                   match?({:ok, [%{row_count: 4}]}, Client.hot_manifest(again.name, @table))
                 end,
                 300
               )

        assert HotManifest.owed_drops(again.runtime.manifest, @table) == []
      end)
    end

    test "keep that copy also when the drop of the first is on its way", context do
      service = start_service(context)
      {:ok, _ack} = Client.write_batch(service.name, @table, batch(1..4))
      :ok = stop_supervised(service.name)
      copies = :ets.new(:copies, [:public])
      follower = %{copies: copies, commits: :atomics.new(1, []), test: self()}

      capture_log(fn ->
        again =
          start_service(context,
            replicator: {SlowDrop, follower},
            maintenance_interval_ms: 5,
            seal_retry_ms: 1
          )

        assert_receive {:drop_on_its_way, shipper, id}, 5_000
        refute Eventually.until(fn -> :ets.member(copies, id) end, 150)
        send(shipper, :arrive)
        assert Eventually.until(fn -> :ets.member(copies, id) end, 300)
        assert HotManifest.owed_drops(again.runtime.manifest, @table) == []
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
