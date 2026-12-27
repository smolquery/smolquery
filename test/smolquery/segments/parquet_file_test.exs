defmodule Smolquery.Segments.ParquetFileTest do
  @moduledoc """
  DuckDB reads the bytes as the file they say they are. What a whole segment
  holds is in `Smolquery.Segments.ColumnarWriterTest`.
  """

  use ExUnit.Case, async: true

  alias Smolquery.Engine
  alias Smolquery.Segments.ParquetFile

  @moduletag :tmp_dir

  setup %{tmp_dir: dir} do
    engine = :"parquet_file_#{System.unique_integer([:positive])}"
    start_supervised!({Engine, name: engine, extensions: []})
    %{engine: engine, path: Path.join(dir, "file.parquet")}
  end

  defp written(path, elements, row_groups) do
    file = ParquetFile.encode(elements, row_groups)
    File.write!(path, file)
    IO.iodata_length(file)
  end

  defp element, do: %{name: "n", type: :int64, converted: :int_64, field_id: 7}

  defp row_group(first, last) do
    page = for(value <- first..last, into: <<>>, do: <<value::signed-little-64>>)

    column = %{
      name: "n",
      type: :int64,
      page: page,
      min: <<first::signed-little-64>>,
      max: <<last::signed-little-64>>
    }

    {last - first + 1, [column]}
  end

  test "each row group has its rows, bounds, codec and place in the file", context do
    size = written(context.path, [element()], [row_group(-2, 5), row_group(6, 1_000)])

    sql =
      "SELECT row_group_num_rows, stats_min_value, stats_max_value, compression, " <>
        "stats_null_count, data_page_offset + total_compressed_size FROM parquet_metadata($1)"

    assert [[8, "-2", "5", "ZSTD", 0, first_ends], [995, "6", "1000", "ZSTD", 0, second_ends]] =
             Engine.query!(context.engine, sql, [context.path]).rows

    assert first_ends < second_ends
    assert second_ends < size

    values = "SELECT count(*), min(n), max(n), sum(n)::BIGINT FROM read_parquet($1)"

    assert Engine.query!(context.engine, values, [context.path]).rows ==
             [[1_003, -2, 1_000, Enum.sum(-2..1_000)]]

    field = "SELECT field_id, repetition_type FROM parquet_schema($1) WHERE name = 'n'"
    assert Engine.query!(context.engine, field, [context.path]).rows == [[7, "REQUIRED"]]
  end

  test "a file without a row group has its schema and no rows", context do
    written(context.path, [element()], [])

    assert Engine.query!(context.engine, "SELECT n FROM read_parquet($1)", [context.path]).rows ==
             []
  end
end
