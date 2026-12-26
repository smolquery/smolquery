defmodule Smolquery.StorageService.PackedMergeTest do
  use ExUnit.Case, async: false

  alias Smolquery.Engine
  alias Smolquery.Schema
  alias Smolquery.Schema.Field
  alias Smolquery.Schema.Materialized
  alias Smolquery.Segments.ColumnarWriter
  alias Smolquery.Segments.Store
  alias Smolquery.StorageService.PackedMerge
  alias Smolquery.StorageService.Runtime
  alias Smolquery.Test.MapCatalog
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
