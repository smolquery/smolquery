defmodule Smolquery.StorageService.PackedMergeTest do
  use ExUnit.Case, async: false

  alias Smolquery.Engine
  alias Smolquery.Schema
  alias Smolquery.Schema.Field
  alias Smolquery.Schema.Materialized
  alias Smolquery.Segments.ColumnarWriter
  alias Smolquery.Segments.Store
  alias Smolquery.Segments.Store.S3
  alias Smolquery.StorageService.PackedMerge
  alias Smolquery.StorageService.Runtime
  alias Smolquery.Test.MapCatalog
  alias Smolquery.Test.OpenFiles
  alias Smolquery.Test.SegmentServer

  @moduletag :tmp_dir

  @ids %{"series" => 1, "ts" => 2, "value" => 3}
  @source %{"url" => "http://127.0.0.1/a.parquet", "field_ids" => @ids}

  describe "takes?/3" do
    test "a table of packed columns, also when an input has a column more" do
      wider = put_in(@source, ["field_ids", "dropped"], 9)

      assert PackedMerge.takes?(schema(), :hot, [@source, wider])
    end

    test "not a type, a null, an expression or a key that packed columns do not have" do
      for change <- [
            &%{&1 | type: :string},
            &%{&1 | nullable: true},
            &%{&1 | materialized: %Materialized{expression: "1", sources: []}}
          ] do
        %Schema{fields: [first | rest]} = schema()
        refute PackedMerge.takes?(%{schema() | fields: [change.(first) | rest]}, :hot, [@source])
      end

      refute PackedMerge.takes?(%{schema() | clustering: []}, :hot, [@source])
      refute PackedMerge.takes?(%{schema() | clustering: ["series", "value"]}, :hot, [@source])
    end

    test "not a table so wide that its row groups would fill the memory" do
      for {count, taken?} <- [{8, true}, {9, false}] do
        fields =
          for id <- 1..count, do: %Field{name: "c#{id}", type: :int64, nullable: false, id: id}

        source = %{@source | "field_ids" => Map.new(fields, &{&1.name, &1.id})}

        assert PackedMerge.takes?(%Schema{fields: fields, clustering: ["c1"]}, :hot, [source]) ==
                 taken?
      end
    end

    test "not when one input lacks a column or its ids, or is an object of a shared store" do
      for other <- [
            put_in(@source["field_ids"], Map.delete(@ids, "ts")),
            put_in(@source["field_ids"], %{@ids | "ts" => 7}),
            put_in(@source["field_ids"], nil),
            put_in(@source["url"], "s3://bucket/a.parquet")
          ] do
        refute PackedMerge.takes?(schema(), :hot, [@source, other])
      end
    end
  end

  test "takes?/3 takes a sealed file from a disk or an object store, by its column ids" do
    for url <- ["/sealed/a.parquet", "s3://bucket/a.parquet"] do
      source = %{@source | "url" => url}

      assert PackedMerge.takes?(schema(), :sealed, [source])
      refute PackedMerge.takes?(schema(), :sealed, [source, %{source | "field_ids" => nil}])
    end
  end

  describe "write/6" do
    setup %{tmp_dir: dir} do
      name = :"packed_merge_#{System.unique_integer([:positive])}"
      start_supervised!({Engine, name: Runtime.engine(name), extensions: []})
      server = start_supervised!(SegmentServer.bandit_spec(dir))

      %{
        runtime:
          Runtime.new(name: name, dir: Path.join(dir, "sealed"), catalog: MapCatalog.new()),
        base_url: SegmentServer.base_url(server),
        staged: Path.join(dir, "staged.parquet")
      }
    end

    test "sorts the rows of all inputs, under the names they had", context do
      sources = [
        source(context, [{2, 5, 0.5}, {1, 9, 1.5}], schema()),
        source(context, [{1, 3, 2.5}], renamed(schema()))
      ]

      assert PackedMerge.write(context.runtime, schema(), :hot, sources, 3, context.staged) == :ok

      sql = "SELECT series, epoch_us(ts), value FROM read_parquet($1)"
      rows = Engine.query!(Runtime.engine(context.runtime.name), sql, [context.staged]).rows
      assert rows == [[1, 3, 2.5], [1, 9, 1.5], [2, 5, 0.5]]
    end

    test "a row group ends at its size in rows or in bytes", context do
      sources = [source(context, for(row <- 1..10, do: {1, row, 0.5}), schema())]

      for {setting, expected} <- [
            {%{seal_row_group_size: 4}, [4, 4, 2]},
            {%{seal_row_group_bytes: 6 * 24}, [6, 4]}
          ] do
        runtime = Map.merge(context.runtime, setting)
        assert PackedMerge.write(runtime, schema(), :hot, sources, 10, context.staged) == :ok

        sql =
          "SELECT DISTINCT row_group_id, row_group_num_rows FROM parquet_metadata($1) ORDER BY 1"

        rows = Engine.query!(Runtime.engine(runtime.name), sql, [context.staged]).rows
        assert Enum.map(rows, &List.last/1) == expected
      end
    end

    test "other rows than the manifest says, and a segment that is gone, are errors", context do
      source = source(context, [{1, 1, 0.5}], schema())
      gone = %{source | "url" => context.base_url <> "/gone.parquet"}

      assert PackedMerge.write(context.runtime, schema(), :hot, [source], 2, context.staged) ==
               {:error, {:row_count_mismatch, 2, 1}}

      assert PackedMerge.write(context.runtime, schema(), :hot, [source, gone], 2, context.staged) ==
               {:error, {:segment_status, 404, gone["url"]}}
    end

    test "a segment that is not Parquet is an error with its URL", context do
      File.write!(Path.join(context.tmp_dir, "junk.parquet"), "junk")
      url = context.base_url <> "/junk.parquet"
      source = %{@source | "url" => url}

      assert {:error, {:packed_input_damaged, ^url, _message}} =
               PackedMerge.write(context.runtime, schema(), :hot, [source], 1, context.staged)
    end
  end

  describe "write/6 with a budget that is too short" do
    setup %{tmp_dir: dir} do
      runtime = Runtime.new(name: :no_engine, dir: dir, catalog: MapCatalog.new())
      %{runtime: runtime, copy: Path.join(dir, "copy.parquet"), staged: Path.join(dir, "staged")}
    end

    test "ends the copy of an object that stays silent or comes in drops", context do
      for wait_ms <- [60_000, 20] do
        port = serve(&drip(&1, wait_ms))

        assert_timed_out(context, port, 500)
        assert_receive {:answered, ^port}, 5_000
      end
    end

    test "gives a retry of the copy no time of its own", context do
      busy = "HTTP/1.1 503 Slow Down\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
      port = serve(&:gen_tcp.send(&1, busy))

      assert_timed_out(context, port, 1_500)
      assert_received {:answered, ^port}
      assert_received {:answered, ^port}
    end

    test "ends a hot segment that comes in drops", context do
      port = serve(&drip(&1, 20))
      source = %{@source | "url" => "http://127.0.0.1:#{port}/a.parquet"}
      runtime = %{context.runtime | merge_copy_timeout_ms: 500}

      assert PackedMerge.write(runtime, schema(), :hot, [source], 1, context.staged) ==
               {:error, {:merge_timed_out, :copy_input, 500}}
    end

    test "is one for all inputs", context do
      rows = [{1, 1, 0.5}]
      %{"url" => url} = source(Map.put(context, :base_url, context.tmp_dir), rows, schema())
      segment = File.read!(url)
      head = "HTTP/1.1 200 OK\r\ncontent-length: #{byte_size(segment)}\r\n\r\n"

      port =
        serve(fn socket ->
          Process.sleep(200)
          :gen_tcp.send(socket, [head, segment])
        end)

      source = %{@source | "url" => "http://127.0.0.1:#{port}/a.parquet"}
      runtime = %{context.runtime | merge_copy_timeout_ms: 500}
      sources = List.duplicate(source, 5)

      assert PackedMerge.write(runtime, schema(), :hot, sources, 5, context.staged) ==
               {:error, {:merge_timed_out, :copy_input, 500}}

      assert_received {:answered, ^port}
      assert_received {:answered, ^port}
    end

    test "stops between two runs and between two row groups, and holds no file", context do
      start_supervised!({Engine, name: :budget_inputs, extensions: []})

      for {rows, changes, step} <- [
            {5_000_000, %{merge_copy_timeout_ms: 50}, :read_input},
            {30_000, %{merge_copy_timeout_ms: 300, seal_row_group_size: 1}, :write_output}
          ] do
        path = Path.join(context.tmp_dir, "#{rows}.parquet")

        Engine.query!(
          :budget_inputs,
          "COPY (SELECT i AS series, make_timestamp(i) AS ts, i::DOUBLE AS value " <>
            "FROM range(#{rows}) t(i)) TO '#{path}' (FORMAT PARQUET)",
          []
        )

        runtime = Map.merge(context.runtime, changes)
        source = %{@source | "url" => path}
        origin = {:sealed, context.copy}

        assert PackedMerge.write(runtime, schema(), origin, [source], rows, context.staged) ==
                 {:error, {:merge_timed_out, step, changes.merge_copy_timeout_ms}}

        assert OpenFiles.containing(context.tmp_dir) == []
        assert OpenFiles.containing("packed_seal_runs") == []
      end
    end

    defp assert_timed_out(context, port, budget_ms) do
      store =
        S3.new(
          bucket: "sealed",
          access_key_id: "test",
          secret_access_key: "test-secret",
          staging_dir: context.tmp_dir,
          endpoint: "http://127.0.0.1:#{port}"
        )

      runtime = %{context.runtime | store: store, merge_copy_timeout_ms: budget_ms}
      source = %{@source | "url" => "s3://sealed/a.parquet"}
      origin = {:sealed, context.copy}

      {microseconds, answer} =
        :timer.tc(fn ->
          PackedMerge.write(runtime, schema(), origin, [source], 1, context.staged)
        end)

      assert answer == {:error, {:merge_timed_out, :copy_input, budget_ms}}
      assert div(microseconds, 1_000) in budget_ms..(budget_ms + 2_000)
      refute File.exists?(context.copy)
      assert OpenFiles.containing(context.tmp_dir) == []
      assert OpenFiles.containing("packed_seal_runs") == []
    end
  end

  defp serve(answer) do
    {:ok, listener} = :gen_tcp.listen(0, [:binary, active: false, reuseaddr: true])
    {:ok, port} = :inet.port(listener)
    test = self()
    start_supervised!({Task, fn -> accept(listener, port, test, answer) end}, id: port)
    port
  end

  defp accept(listener, port, test, answer) do
    {:ok, socket} = :gen_tcp.accept(listener)
    {:ok, _request} = :gen_tcp.recv(socket, 0)
    answer.(socket)
    :gen_tcp.close(socket)
    send(test, {:answered, port})
    accept(listener, port, test, answer)
  end

  defp drip(socket, wait_ms) do
    :ok = :gen_tcp.send(socket, "HTTP/1.1 200 OK\r\ncontent-length: 1000000\r\n\r\n")
    drip_until_closed(socket, wait_ms)
  end

  defp drip_until_closed(socket, wait_ms) do
    with {:error, :timeout} <- :gen_tcp.recv(socket, 0, wait_ms) do
      :gen_tcp.send(socket, "drop")
      drip_until_closed(socket, wait_ms)
    end
  end

  defp schema do
    fields =
      for {{name, type}, id} <-
            Enum.with_index([{"series", :int64}, {"ts", :timestamp}, {"value", :float64}], 1),
          do: %{Field.new!(name, type, nullable: false) | id: id}

    %{Schema.new!(fields) | clustering: ["series", "ts"]}
  end

  defp renamed(%Schema{fields: fields} = schema),
    do: %{
      schema
      | fields: Enum.map(fields, &%{&1 | name: "old_" <> &1.name}),
        clustering: ["old_series"]
    }

  defp source(%{tmp_dir: dir, base_url: base_url}, rows, schema) do
    [series, ts, value] = Schema.names(schema)

    columns = %{
      series => for({series, _, _} <- rows, into: <<>>, do: <<series::signed-little-64>>),
      ts => for({_, ts, _} <- rows, into: <<>>, do: <<ts::signed-little-64>>),
      value => for({_, _, value} <- rows, into: <<>>, do: <<value::float-little-64>>)
    }

    store = Store.Local.new(dir: dir)

    {:ok, segment} =
      ColumnarWriter.write(%{count: length(rows), columns: columns}, schema, store: store)

    %{"url" => "#{base_url}/#{segment.id}.parquet", "field_ids" => segment.field_ids}
  end
end
