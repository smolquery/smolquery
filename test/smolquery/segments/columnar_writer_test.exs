defmodule Smolquery.Segments.ColumnarWriterTest do
  @moduledoc """
  A segment from packed columns holds the rows, the schema and the facts of the
  segment `Smolquery.Segments.Writer` makes from the same rows as NDJSON.
  """

  use ExUnit.Case, async: false

  alias Smolquery.Engine
  alias Smolquery.Schema
  alias Smolquery.Segments.ColumnarWriter
  alias Smolquery.Segments.Store
  alias Smolquery.Segments.Writer

  @moduletag :tmp_dir
  @engine __MODULE__.Engine
  @epoch ~N[1970-01-01 00:00:00.000000]
  @greatest 1.797_693_134_862_315_7e308

  setup %{tmp_dir: dir} do
    start_supervised!({Engine, name: @engine, extensions: []})
    %{store: Store.Local.new(dir: Path.join(dir, "segments"))}
  end

  for {label, rows} <- [
        {"one row", [{-5, 1_767_225_600_000_000, 1.25}]},
        {"no rows", []},
        {"the ends of each type",
         [
           {-9_223_372_036_854_775_808, -1, @greatest},
           {9_223_372_036_854_775_807, 0, -@greatest},
           {0, 1_767_225_600_123_456, -0.0}
         ]},
        {"both zeros", [{1, 1, 0.0}, {1, 2, -0.0}]},
        {"more than one row group", quote(do: many_rows())}
      ],
      compression <- [{:zstd, 1}, :uncompressed] do
    test "#{label}, #{inspect(compression)}", %{tmp_dir: dir, store: store} do
      rows = unquote(if is_list(rows), do: Macro.escape(rows), else: rows)
      reference = reference(rows, dir, store)

      assert {:ok, segment} =
               ColumnarWriter.write(packed(rows), schema(),
                 store: store,
                 engine: @engine,
                 compression: unquote(Macro.escape(compression))
               )

      assert segment.row_count == reference.row_count
      assert segment.field_ids == reference.field_ids
      assert segment.stats === reference.stats
      assert segment.byte_size == File.stat!(segment.path).size
      assert columns(segment.path) == columns(reference.path)
      assert different_rows(segment.path, reference.path) == 0
      assert different_rows(reference.path, segment.path) == 0
    end
  end

  test "every column is REQUIRED, where the other writer says OPTIONAL, and a query reads both",
       %{tmp_dir: dir, store: store} do
    rows = [{1, 1, 0.5}]
    reference = reference(rows, dir, store)
    {:ok, segment} = ColumnarWriter.write(packed(rows), schema(), store: store, engine: @engine)

    assert repetitions(segment.path) == ["REQUIRED", "REQUIRED", "REQUIRED"]
    assert repetitions(reference.path) == ["OPTIONAL", "OPTIONAL", "OPTIONAL"]

    sql = "SELECT series, value FROM read_parquet([$1, $2])"
    both = Engine.query!(@engine, sql, [segment.path, reference.path])
    assert both.rows == [[1, 0.5], [1, 0.5]]
  end

  test "an infinity or a NaN fails the write", %{store: store} do
    for bits <- [0x7FF0000000000000, 0x7FF8000000000000] do
      columns = %{"series" => <<1::64>>, "ts" => <<1::64>>, "value" => <<bits::little-64>>}

      assert {:error, {:put_failed, _key, :not_finite}} =
               ColumnarWriter.write(%{count: 1, columns: columns}, schema(), store: store)
    end
  end

  test "columns of unequal length fail the write", %{store: store} do
    columns = %{"series" => <<1::64>>, "ts" => <<>>, "value" => <<0::64>>}

    assert {:error, {:put_failed, _key, :column_length_mismatch}} =
             ColumnarWriter.write(%{count: 1, columns: columns}, schema(), store: store)
  end

  defp many_rows, do: for(row <- 1..130_000, do: {rem(row, 7) - 3, row * 1_000, row / 3})

  defp schema do
    schema = Schema.new!([{"series", :int64}, {"ts", :timestamp}, {"value", :float64}])

    fields =
      schema.fields |> Enum.with_index(1) |> Enum.map(fn {field, id} -> %{field | id: id} end)

    %{schema | fields: fields, clustering: ["series", "ts"]}
  end

  defp packed(rows) do
    %{
      count: length(rows),
      columns: %{
        "series" => for({series, _, _} <- rows, into: <<>>, do: <<series::signed-little-64>>),
        "ts" => for({_, ts, _} <- rows, into: <<>>, do: <<ts::signed-little-64>>),
        "value" => for({_, _, value} <- rows, into: <<>>, do: <<value::float-little-64>>)
      }
    }
  end

  defp reference(rows, dir, store) do
    path = Path.join(dir, "rows.ndjson")

    lines =
      Enum.map(rows, fn {series, ts, value} ->
        ts = NaiveDateTime.add(@epoch, ts, :microsecond)
        [JSON.encode_to_iodata!(%{"series" => series, "ts" => ts, "value" => value}), "\n"]
      end)

    File.write!(path, lines)
    {:ok, segment} = Writer.write({:ndjson, [path]}, schema(), store: store, engine: @engine)
    segment
  end

  defp columns(path) do
    sql = "SELECT name, type, converted_type, field_id, duckdb_type FROM parquet_schema($1)"
    Engine.query!(@engine, sql, [path]).rows
  end

  defp repetitions(path) do
    sql = "SELECT repetition_type FROM parquet_schema($1) WHERE type IS NOT NULL"
    List.flatten(Engine.query!(@engine, sql, [path]).rows)
  end

  defp different_rows(path, other) do
    rows = "SELECT *, printf('%a', value) FROM read_parquet"
    sql = "SELECT count(*) FROM (#{rows}($1) EXCEPT ALL #{rows}($2))"
    [[count]] = Engine.query!(@engine, sql, [path, other]).rows
    count
  end
end
