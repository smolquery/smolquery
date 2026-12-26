defmodule Smolquery.Segments.PackedSealTest do
  @moduledoc """
  A file from `Smolquery.Segments.PackedSeal` holds the rows, the order, the
  schema and the bounds that DuckDB's sorted `COPY` of the same inputs holds.

  One bound differs in its bits and not in its value: a lowest value of zero is
  `-0.0` in this file, as the Parquet format asks, and `0.0` in DuckDB's.
  """

  use ExUnit.Case, async: false

  alias Smolquery.Engine
  alias Smolquery.Segments.PackedSeal
  alias Smolquery.Segments.ParquetFile
  alias Smolquery.Test.OpenFiles
  alias Smolquery.Test.PackedSegment

  @moduletag :tmp_dir
  @engine __MODULE__.Engine
  @names ["series", "ts", "value"]
  @columns [{"series", :int64, 1}, {"ts", :timestamp, 2}, {"value", :float64, 3}]
  @options %{compression: :zstd, row_group_rows: 1_048_576, page_bytes: nil}
  @greatest 0x7FEFFFFFFFFFFFFF
  @infinity 0x7FF0000000000000
  @minus_infinity 0xFFF0000000000000
  @minus_zero 0x8000000000000000
  @nan 0x7FF8000000000000
  @nan_with_payload 0x7FF00000DEADBEEF

  setup do
    start_supervised!({Engine, name: @engine, extensions: []})
    :ok
  end

  for {label, segments} <- [
        {"no rows", [[]]},
        {"one row", [[{-5, 1, 0x3FF0000000000000}]]},
        {"an empty segment between others", [[{2, 1, 0}], [], [{1, 1, 0}]]},
        {"the ends of each type",
         [
           [{-9_223_372_036_854_775_808, -1, @greatest}, {0, 0, @minus_zero}],
           [{9_223_372_036_854_775_807, 0, @minus_zero}, {0, -5, 0}]
         ]},
        {"equal times", [[{1, 7, 1}, {1, 7, 2}, {1, 8, 3}], [{1, 7, 1}, {1, 7, 4}]]},
        {"segments out of order", [[{3, 1, 1}, {1, 9, 2}, {1, 3, 3}], [{2, 2, 4}, {1, 5, 5}]]}
      ],
      compression <- [:zstd, :snappy, :gzip, :uncompressed] do
    test "#{label}, #{compression}", %{tmp_dir: dir} do
      segments = write_segments(unquote(Macro.escape(segments)), dir)
      options = %{@options | compression: unquote(compression)}

      assert_as_duckdb(segments, seal!(segments, dir, options), dir)
    end
  end

  test "more runs than one and more row groups than one", %{tmp_dir: dir} do
    segments =
      for segment <- 0..8 do
        for row <- 0..99_999, do: {rem(row * 7, 1_000), segment * 100_000 + div(row, 1_000), row}
      end

    segments = write_segments(segments, dir)
    sealed = seal!(segments, dir, %{@options | row_group_rows: 400_000})

    assert group_rows(sealed) == [400_000, 400_000, 100_000]
    assert_as_duckdb(segments, sealed, dir)
  end

  test "a file of distinct times and values is no larger than DuckDB makes it", %{tmp_dir: dir} do
    path = Path.join(dir, "distinct.parquet")
    copy = "(FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 1048576)"

    select =
      "SELECT i // 4096 AS series, make_timestamp(i * 15000001) AS ts, " <>
        "(hash(i) >> 12) / 1e9 AS value FROM range(1048576) t(i)"

    Engine.query!(@engine, "COPY (#{select}) TO '#{path}' #{copy}", [])
    sealed = seal!([path], dir, @options)

    assert group_rows(sealed) == [1_048_576]
    assert File.stat!(sealed).size < 1.03 * File.stat!(path).size
  end

  test "keeps every bit of a NaN and an infinity, and gives them no bounds that hide them",
       %{tmp_dir: dir} do
    values = [@nan, @nan_with_payload, @infinity, @minus_infinity, @minus_zero, 0]
    rows = for {bits, row} <- Enum.with_index(values), do: {1, row, bits}
    sealed = seal!(write_segments([rows], dir), dir, %{@options | compression: :uncompressed})

    in_order = for bits <- values, into: <<>>, do: <<bits::little-64>>
    assert :binary.match(File.read!(sealed), in_order) != :nomatch

    for condition <- ["isnan(value)", "value = 'nan'::DOUBLE", "value > 1e300"] do
      sql = "SELECT count(*) FROM read_parquet($1) WHERE #{condition}"
      expected = if condition == "value > 1e300", do: 3, else: 2
      assert {condition, Engine.query!(@engine, sql, [sealed]).rows} == {condition, [[expected]]}
    end
  end

  test "reads what DuckDB wrote, by the name the file gives a column", %{tmp_dir: dir} do
    for {codec, index} <- Enum.with_index(["ZSTD", "SNAPPY", "GZIP", "UNCOMPRESSED"]) do
      path = Path.join(dir, "duckdb_#{index}.parquet")

      Engine.query!(
        @engine,
        "COPY (SELECT 'x' AS extra, (random() * 50)::BIGINT AS id, " <>
          "'2026-01-01'::TIMESTAMP + to_microseconds(i) AS ts, i / 3 AS value " <>
          "FROM range(150000) t(i)) TO '#{path}' (FORMAT PARQUET, COMPRESSION #{codec})",
        []
      )

      sealed = seal!([path], dir, @options, ["id", "ts", "value"])
      assert difference("SELECT id AS series, ts, value FROM read_parquet($1)", path, sealed) == 0
      assert out_of_order(sealed) == 0
    end
  end

  test "a segment with a codec it does not have is refused as such", %{tmp_dir: dir} do
    select = "1::BIGINT AS series, now()::TIMESTAMP AS ts, 1.5::DOUBLE AS value"

    for codec <- ["LZ4_RAW", "BROTLI"] do
      path = Path.join(dir, "refused.parquet")
      options = "FORMAT PARQUET, COMPRESSION #{codec}"
      Engine.query!(@engine, "COPY (SELECT #{select}) TO '#{path}' (#{options})", [])
      {:ok, inputs} = open(dir)

      assert PackedSeal.add(inputs, File.read!(path), @names) == {:error, :unsupported_segment}
    end
  end

  test "takes a time with the flag for UTC and without it, as the same number", %{tmp_dir: dir} do
    for {time, flag} <- [
          {"make_timestamp(1767225600000001)", "0"},
          {"to_timestamp(1767225600) + to_microseconds(1)", "1"}
        ] do
      path = Path.join(dir, "utc_#{flag}.parquet")

      Engine.query!(
        @engine,
        "COPY (SELECT 1::BIGINT AS series, #{time} AS ts, 1.5::DOUBLE AS value) " <>
          "TO '#{path}' (FORMAT PARQUET)",
        []
      )

      assert %{"ts" => {_converted, logical}} = marks(path)
      assert logical =~ "isAdjustedToUTC=#{flag}"

      sealed = seal!([path], dir, @options)
      sql = "SELECT epoch_us(ts) FROM read_parquet($1)"
      assert Engine.query!(@engine, sql, [sealed]).rows == [[1_767_225_600_000_001]]
    end
  end

  test "refuses a column whose bits mean something else, or that has other bits", %{tmp_dir: dir} do
    fitting = %{
      "series" => "1::BIGINT",
      "ts" => "'2025-01-02 03:04:05'::TIMESTAMP",
      "value" => "1.5::DOUBLE"
    }

    for {column, other} <- [
          {"series", "18446744073709551615::UBIGINT"},
          {"series", "12.34::DECIMAL(18, 2)"},
          {"series", "'01:02:03'::TIME"},
          {"series", "'2025-01-02'::TIMESTAMP"},
          {"series", "1::INTEGER"},
          {"ts", "'2025-01-02 03:04:05'::TIMESTAMP_MS"},
          {"ts", "'2025-01-02 03:04:05'::TIMESTAMP_NS"},
          {"ts", "'01:02:03'::TIME"},
          {"ts", "1::BIGINT"},
          {"ts", "'2025-01-02'::DATE"},
          {"value", "1.5::FLOAT"},
          {"value", "1::BIGINT"}
        ] do
      path = Path.join(dir, "other.parquet")

      select =
        Enum.map_join(%{fitting | column => other}, ", ", fn {name, sql} ->
          "#{sql} AS #{name}"
        end)

      Engine.query!(@engine, "COPY (SELECT #{select}) TO '#{path}' (FORMAT PARQUET)", [])

      {:ok, inputs} = open(dir)

      assert {other, PackedSeal.add_file(inputs, path, @names)} ==
               {other, {:error, :unsupported_segment}}

      {:ok, inputs} = open(dir)
      assert PackedSeal.add(inputs, File.read!(path), @names) == {:error, :unsupported_segment}
    end
  end

  test "a null, a missing column and a broken file are errors that end the seal",
       %{tmp_dir: dir} do
    for {select, message} <- [
          {"NULL::BIGINT AS series, now()::TIMESTAMP AS ts, 1.5::DOUBLE AS value",
           "column series holds 0 values in 1 rows"},
          {"1::BIGINT AS series, 1.5::DOUBLE AS value", "no column ts in the segment"}
        ] do
      path = Path.join(dir, "refused.parquet")
      Engine.query!(@engine, "COPY (SELECT #{select}) TO '#{path}' (FORMAT PARQUET)", [])
      {:ok, inputs} = open(dir)

      assert {:error, error} = PackedSeal.add(inputs, File.read!(path), @names)
      assert said(error) =~ message
      assert PackedSeal.add(inputs, File.read!(path), @names) == {:error, "this seal has ended"}
    end

    [whole] = write_segments([[{1, 1, 1}]], dir)
    {:ok, inputs} = open(dir)

    assert {:error, {:damaged, _message}} =
             PackedSeal.add(inputs, binary_part(File.read!(whole), 0, 60), @names)
  end

  test "a footer that names far more rows than there are is an error, and takes no memory for them",
       %{tmp_dir: dir} do
    value = <<1.5::little-float-64>>
    id = <<1::little-64>>

    elements = [
      %{name: "value", type: :double, converted: nil, field_id: 1},
      %{name: "id", type: :int64, converted: :int_64, field_id: 2}
    ]

    pages = [
      %{name: "value", type: :double, page: value, min: value, max: value},
      %{name: "id", type: :int64, page: id, min: id, max: id}
    ]

    file = elements |> ParquetFile.encode([{2 ** 45, pages}], {:zstd, 1}) |> IO.iodata_to_binary()

    {:ok, inputs} =
      PackedSeal.open([{"value", :float64, 1}, {"id", :int64, 2}], [1], scratch(dir))

    assert {:error, {:damaged, message}} = PackedSeal.add(inputs, file, ["value", "id"])
    assert message =~ "in #{2 ** 45} rows"
  end

  test "a footer that names two billion columns is an error, and does not end the node",
       %{tmp_dir: dir} do
    version = <<0x15, 0x04>>
    two_billion_structs = <<0x19, 0xFC, 0xFF, 0xFF, 0xFF, 0xFF, 0x07>>
    footer = version <> two_billion_structs
    file = "PAR1" <> footer <> <<byte_size(footer)::little-32>> <> "PAR1"

    {:ok, inputs} = PackedSeal.open([{"id", :int64, 1}], [0], scratch(dir))
    assert {:error, {:damaged, _message}} = PackedSeal.add(inputs, file, ["id"])
  end

  test "a footer that names fewer rows than there are is an error", %{tmp_dir: dir} do
    ids = <<1::little-64, 2::little-64>>
    elements = [%{name: "id", type: :int64, converted: :int_64, field_id: 1}]
    pages = [%{name: "id", type: :int64, page: ids, min: <<1::little-64>>, max: <<2::little-64>>}]
    path = Path.join(dir, "short.parquet")
    File.write!(path, footer_names(ParquetFile.encode(elements, [{2, pages}], {:zstd, 1}), 2, 1))

    {:ok, inputs} = PackedSeal.open([{"id", :int64, 1}], [0], scratch(dir))
    assert PackedSeal.add_file(inputs, path, ["id"]) == {:ok, 1}
    assert {:error, {:damaged, message}} = PackedSeal.read_run(inputs)
    assert message =~ "more than 1 values in 1 rows"
  end

  describe "a file, read by its path" do
    test "gives the rows of the same segments as binaries, over runs and row groups",
         %{tmp_dir: dir} do
      path = Path.join(dir, "large.parquet")
      other = Path.join(dir, "other.parquet")

      for {file, count, seed, options} <- [
            {path, 1_000_000, 3, "ROW_GROUP_SIZE 300000, COMPRESSION ZSTD"},
            {other, 1_200_000, 7, "ROW_GROUP_SIZE 122880, COMPRESSION SNAPPY"}
          ] do
        select =
          "SELECT (i * #{seed}) % 1000 AS series, " <>
            "'2026-01-01'::TIMESTAMP + to_microseconds(i * #{seed}) AS ts, i / 3 AS value " <>
            "FROM range(#{count}) t(i)"

        Engine.query!(@engine, "COPY (#{select}) TO '#{file}' (FORMAT PARQUET, #{options})", [])
      end

      {:ok, inputs} = open(dir)
      assert PackedSeal.add_file(inputs, path, @names) == {:ok, 1_000_000}
      assert read_runs(inputs) == 1
      assert PackedSeal.add_file(inputs, other, @names) == {:ok, 1_200_000}
      assert read_runs(inputs) == 2

      sealed = Path.join(dir, "sealed.parquet")
      {:ok, output} = PackedSeal.create(inputs, sealed, @options)
      write_all(output)

      assert group_rows(sealed) == [1_048_576, 1_048_576, 102_848]
      assert_as_duckdb([path, other], sealed, dir)
    end

    test "must be read to its end before anything follows it", %{tmp_dir: dir} do
      [path] = write_segments([[{1, 1, 1}]], dir)
      sealed = Path.join(dir, "sealed.parquet")

      for next <- [
            &PackedSeal.add_file(&1, path, @names),
            &PackedSeal.create(&1, sealed, @options)
          ] do
        {:ok, inputs} = open(dir)
        {:ok, 1} = PackedSeal.add_file(inputs, path, @names)
        assert next.(inputs) == {:error, "a file was not read to its end"}
      end

      {:ok, inputs} = open(dir)
      assert PackedSeal.read_run(inputs) == {:error, "no file is open"}
      refute File.exists?(sealed)
    end

    test "that is cut or has a damaged page is damaged, one that is gone is not",
         %{tmp_dir: dir} do
      path = Path.join(dir, "whole.parquet")

      rows =
        "SELECT i AS series, now()::TIMESTAMP AS ts, random() AS value FROM range(100000) t(i)"

      Engine.query!(@engine, "COPY (#{rows}) TO '#{path}' (FORMAT PARQUET)", [])
      whole = File.read!(path)

      File.write!(path, binary_part(whole, 0, div(byte_size(whole), 2)))
      {:ok, inputs} = open(dir)
      assert {:error, {:damaged, _message}} = PackedSeal.add_file(inputs, path, @names)

      <<"PAR1", _page_header::binary-size(64), pages::binary>> = whole
      File.write!(path, ["PAR1", :binary.copy(<<255>>, 64), pages])
      {:ok, inputs} = open(dir)
      assert {:ok, 100_000} = PackedSeal.add_file(inputs, path, @names)
      assert {:error, {:damaged, _message}} = PackedSeal.read_run(inputs)
      assert PackedSeal.read_run(inputs) == {:error, "this seal has ended"}

      File.rm!(path)
      {:ok, inputs} = open(dir)
      assert {:error, message} = PackedSeal.add_file(inputs, path, @names)
      assert message =~ "No such file"
    end

    test "is closed with the inputs, and closing twice is harmless", %{tmp_dir: dir} do
      [path] = write_segments([[{1, 1, 1}]], dir)
      {:ok, inputs} = open(dir)
      {:ok, 1} = PackedSeal.add_file(inputs, path, @names)
      assert OpenFiles.containing(dir) != []

      assert PackedSeal.close(inputs) == :ok
      assert OpenFiles.containing(dir) == []
      assert PackedSeal.close(inputs) == :ok
      assert PackedSeal.read_run(inputs) == {:error, "this seal has ended"}
    end

    test "gives up an output between two row groups, and leaves what was written", %{tmp_dir: dir} do
      [path] = write_segments([[{1, 1, 1}, {2, 2, 2}]], dir)
      sealed = Path.join(dir, "sealed.parquet")
      {:ok, inputs} = open(dir)
      {:ok, 2} = PackedSeal.add(inputs, File.read!(path), @names)
      {:ok, output} = PackedSeal.create(inputs, sealed, %{@options | row_group_rows: 1})
      assert PackedSeal.write_row_group(output) == {:ok, :more}
      assert OpenFiles.containing(dir) != []

      assert PackedSeal.close(output) == :ok
      assert OpenFiles.containing(dir) == []
      assert File.exists?(sealed)
      assert PackedSeal.close(output) == :ok
      assert PackedSeal.write_row_group(output) == {:error, "this seal has ended"}
    end
  end

  test "leaves no scratch file, and takes one away that a kill left", %{tmp_dir: dir} do
    File.write!(scratch(dir), "")
    {:ok, _inputs} = open(dir)

    refute File.exists?(scratch(dir))
  end

  test "a panic is an error, closes the files and does not raise", %{tmp_dir: dir} do
    [path] = write_segments([[{1, 1, 1}]], dir)
    {:ok, inputs} = open(dir)
    {:ok, 1} = PackedSeal.add(inputs, File.read!(path), @names)
    no_rows = %{@options | row_group_rows: 0}

    assert {:error, "the seal panicked: " <> _reason} =
             PackedSeal.create(inputs, Path.join(dir, "sealed.parquet"), no_rows)

    assert OpenFiles.containing(dir) == []
    assert PackedSeal.read_run(inputs) == {:error, "this seal has ended"}
  end

  test "keys that are not columns are refused", %{tmp_dir: dir} do
    assert {:error, _message} = PackedSeal.open(@columns, [], scratch(dir))
    assert {:error, _message} = PackedSeal.open(@columns, [3], scratch(dir))
  end

  defp scratch(dir), do: Path.join(dir, "scratch")
  defp open(dir), do: PackedSeal.open(@columns, [0, 1], scratch(dir))

  defp seal!(paths, dir, options, names \\ @names) do
    sealed = Path.join(dir, "sealed.parquet")
    {:ok, inputs} = open(dir)

    Enum.each(paths, fn path ->
      {:ok, _rows} = PackedSeal.add(inputs, File.read!(path), names)
    end)

    {:ok, output} = PackedSeal.create(inputs, sealed, options)
    write_all(output)
    sealed
  end

  defp said({:damaged, message}), do: message
  defp said(message), do: message

  defp read_runs(inputs, full \\ 0) do
    case PackedSeal.read_run(inputs) do
      {:ok, :more} -> read_runs(inputs, full + 1)
      {:ok, :done} -> full
    end
  end

  defp footer_names(file, rows, claimed) do
    file = IO.iodata_to_binary(file)
    footer_at = byte_size(file) - 8 - footer_length(file)
    <<pages::binary-size(^footer_at), footer::binary>> = file

    [pages, :binary.replace(footer, <<0x16, rows * 2>>, <<0x16, claimed * 2>>, [:global])]
  end

  defp footer_length(file) do
    <<length::little-32, "PAR1">> = binary_part(file, byte_size(file), -8)
    length
  end

  defp write_all(output) do
    case PackedSeal.write_row_group(output) do
      {:ok, :more} -> write_all(output)
      {:ok, :done} -> :ok
    end
  end

  defp marks(path) do
    sql =
      "SELECT name, converted_type, logical_type FROM parquet_schema($1) WHERE type IS NOT NULL"

    for [name, converted, logical] <- Engine.query!(@engine, sql, [path]).rows,
        into: %{},
        do: {name, {converted, logical}}
  end

  defp write_segments(segments, dir) do
    for {rows, index} <- Enum.with_index(segments) do
      path = Path.join(dir, "segment_#{index}.parquet")
      File.write!(path, PackedSegment.encode(rows))
      path
    end
  end

  defp assert_as_duckdb(paths, sealed, dir) do
    reference = Path.join(dir, "reference.parquet")
    list = Enum.map_join(paths, ", ", &"'#{&1}'")

    Engine.query!(
      @engine,
      "COPY (SELECT * FROM read_parquet([#{list}]) ORDER BY series NULLS LAST, ts NULLS LAST) " <>
        "TO '#{reference}' (FORMAT PARQUET, COMPRESSION ZSTD, " <>
        "FIELD_IDS {'series': 1, 'ts': 2, 'value': 3})",
      []
    )

    all = "SELECT * FROM read_parquet($1)"
    assert difference(all, reference, sealed) == 0
    assert difference(all, sealed, reference) == 0
    assert out_of_order(sealed) == 0
    assert described(sealed) == described(reference)
    assert bounds(sealed) == bounds(reference)
  end

  defp difference(select, path, other) do
    sql =
      "SELECT count(*) FROM (SELECT * REPLACE (printf('%a', value) AS value) FROM (#{select}) " <>
        "EXCEPT ALL SELECT * REPLACE (printf('%a', value) AS value) FROM read_parquet($2))"

    [[count]] = Engine.query!(@engine, sql, [path, other]).rows
    count
  end

  defp out_of_order(path) do
    sql = """
    SELECT count(*) FROM (
      SELECT file_row_number > 0 AND (series, ts) < (lag(series) OVER rows, lag(ts) OVER rows) AS before
      FROM read_parquet($1, file_row_number := true) WINDOW rows AS (ORDER BY file_row_number)
    ) WHERE before
    """

    [[count]] = Engine.query!(@engine, sql, [path]).rows
    count
  end

  defp described(path) do
    sql = "SELECT name, type, converted_type, field_id, duckdb_type FROM parquet_schema($1)"
    Engine.query!(@engine, sql, [path]).rows
  end

  defp bounds(path) do
    sql =
      "SELECT path_in_schema, min(stats_min_value::VARCHAR), max(stats_max_value::VARCHAR), " <>
        "sum(stats_null_count) FROM parquet_metadata($1) GROUP BY 1 ORDER BY 1"

    for [column, min, max, nulls] <- Engine.query!(@engine, sql, [path]).rows,
        do: [column, zero(min), zero(max), nulls]
  end

  defp zero("-0.0"), do: "0.0"
  defp zero(bound), do: bound

  defp group_rows(path) do
    sql = "SELECT DISTINCT row_group_id, row_group_num_rows FROM parquet_metadata($1) ORDER BY 1"
    Enum.map(Engine.query!(@engine, sql, [path]).rows, fn [_group, rows] -> rows end)
  end
end
