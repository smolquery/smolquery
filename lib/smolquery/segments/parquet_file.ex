defmodule Smolquery.Segments.ParquetFile do
  @moduledoc """
  The bytes of a Parquet file whose column data is already encoded.

  Parquet's PLAIN encoding of a fixed-width column is its packed
  little-endian values, so a column that arrives packed needs no encoder:
  the file is a magic number, one page per column and a footer. This module
  writes the page headers and the footer (Thrift's compact protocol) and
  leaves the values to the caller. It writes the fields DuckDB 2.0.1 writes
  and no others.

  Each row group holds one data page per column. Every column is `REQUIRED`,
  so a page is values alone, without levels, and nothing in the file is null.
  """

  import Bitwise

  @magic "PAR1"
  @created_by "smolquery columnar segment writer"

  @physical_types %{int64: 2, double: 5}
  @converted_types %{timestamp_micros: 10, int_64: 18}
  @codecs %{uncompressed: 0, zstd: 6}
  @required 0
  @plain 0
  @rle 3

  @typedoc "One column of the file's schema."
  @type element :: %{
          name: String.t(),
          type: :int64 | :double,
          converted: :timestamp_micros | :int_64 | nil,
          field_id: pos_integer() | nil
        }

  @typedoc """
  One column of a row group. `page` is its values as they go to disk before
  compression; `min` and `max` are packed as they are.
  """
  @type column :: %{
          name: String.t(),
          type: :int64 | :double,
          page: binary(),
          min: binary(),
          max: binary()
        }

  @type compression :: :uncompressed | {:zstd, integer()}

  @typep fields :: [{pos_integer(), term(), term()}]

  @doc "Encodes `row_groups`, each a row count and its columns in the order of `elements`."
  @spec encode([element()], [{pos_integer(), [column()]}], compression()) :: iodata()
  def encode(elements, row_groups, compression) do
    {encoded, _end} =
      Enum.map_reduce(row_groups, byte_size(@magic), &row_group(&1, &2, compression))

    {pages, described} = Enum.unzip(encoded)
    footer = footer(elements, Enum.sum_by(row_groups, &elem(&1, 0)), described)
    [@magic, pages, footer, <<IO.iodata_length(footer)::little-32>>, @magic]
  end

  @spec row_group({pos_integer(), [column()]}, pos_integer(), compression()) ::
          {{iodata(), fields()}, pos_integer()}
  defp row_group({rows, columns}, offset, compression) do
    {encoded, next} = Enum.map_reduce(columns, offset, &column_chunk(&1, &2, rows, compression))
    {pages, chunks} = Enum.unzip(encoded)

    described = [
      {1, {:list, :struct}, Enum.map(chunks, & &1.fields)},
      {2, :i64, Enum.sum_by(chunks, & &1.raw_size)},
      {3, :i64, rows},
      {5, :i64, offset},
      {6, :i64, next - offset}
    ]

    {{pages, described}, next}
  end

  @spec column_chunk(column(), pos_integer(), pos_integer(), compression()) ::
          {{iodata(), %{fields: fields(), raw_size: pos_integer()}}, pos_integer()}
  defp column_chunk(column, offset, rows, compression) do
    body = compress(column.page, compression)
    header = page_header(byte_size(column.page), IO.iodata_length(body), rows)
    raw_size = IO.iodata_length(header) + byte_size(column.page)
    stored_size = IO.iodata_length([header, body])

    metadata = [
      {1, :i32, @physical_types[column.type]},
      {2, {:list, :i32}, [@plain]},
      {3, {:list, :binary}, [column.name]},
      {4, :i32, codec(compression)},
      {5, :i64, rows},
      {6, :i64, raw_size},
      {7, :i64, stored_size},
      {9, :i64, offset},
      {12, :struct, statistics(column)}
    ]

    chunk = %{fields: [{2, :i64, 0}, {3, :struct, metadata}], raw_size: raw_size}
    {{[header, body], chunk}, offset + stored_size}
  end

  @spec page_header(non_neg_integer(), non_neg_integer(), pos_integer()) :: iodata()
  defp page_header(raw_size, stored_size, rows) do
    thrift([
      {1, :i32, 0},
      {2, :i32, raw_size},
      {3, :i32, stored_size},
      {5, :struct, [{1, :i32, rows}, {2, :i32, @plain}, {3, :i32, @rle}, {4, :i32, @rle}]}
    ])
  end

  @spec compress(binary(), compression()) :: iodata()
  defp compress(page, :uncompressed), do: page
  defp compress(page, {:zstd, level}), do: :zstd.compress(page, %{compressionLevel: level})

  @spec codec(compression()) :: non_neg_integer()
  defp codec(:uncompressed), do: @codecs.uncompressed
  defp codec({:zstd, _level}), do: @codecs.zstd

  @spec statistics(column()) :: fields()
  defp statistics(%{type: type, min: min, max: max}) do
    [
      {3, :i64, 0},
      {5, :binary, max},
      {6, :binary, min},
      {7, :bool, true},
      {8, :bool, true},
      {9, :i64, if(type == :double, do: 0)}
    ]
  end

  @spec footer([element()], non_neg_integer(), [fields()]) :: iodata()
  defp footer(elements, rows, row_groups) do
    columns = length(elements)
    root = [{3, :i32, @required}, {4, :binary, "duckdb_schema"}, {5, :i32, columns}]

    thrift([
      {1, :i32, 1},
      {2, {:list, :struct}, [root | Enum.map(elements, &element_fields/1)]},
      {3, :i64, rows},
      {4, {:list, :struct}, row_groups},
      {6, :binary, @created_by},
      {7, {:list, :struct}, List.duplicate([{1, :struct, []}], columns)}
    ])
  end

  @spec element_fields(element()) :: fields()
  defp element_fields(%{name: name, type: type, converted: converted, field_id: field_id}) do
    [
      {1, :i32, @physical_types[type]},
      {3, :i32, @required},
      {4, :binary, name},
      {6, :i32, @converted_types[converted]},
      {9, :i32, field_id},
      {10, :struct, logical_type(converted)}
    ]
  end

  @spec logical_type(atom()) :: fields() | nil
  defp logical_type(:timestamp_micros),
    do: [{8, :struct, [{1, :bool, false}, {2, :struct, [{2, :struct, []}]}]}]

  defp logical_type(_converted), do: nil

  @spec thrift(fields(), non_neg_integer()) :: iodata()
  defp thrift(fields, previous \\ 0)
  defp thrift([], _previous), do: [0]
  defp thrift([{_id, _type, nil} | fields], previous), do: thrift(fields, previous)

  defp thrift([{id, type, value} | fields], previous),
    do: [
      (id - previous) <<< 4 ||| type_code(type, value),
      value(type, value) | thrift(fields, id)
    ]

  @spec type_code(term(), term()) :: 1..12
  defp type_code(:bool, true), do: 1
  defp type_code(:bool, false), do: 2
  defp type_code(:i32, _value), do: 5
  defp type_code(:i64, _value), do: 6
  defp type_code(:binary, _value), do: 8
  defp type_code({:list, _item}, _value), do: 9
  defp type_code(:struct, _value), do: 12

  @spec value(term(), term()) :: byte() | iolist()
  defp value(:bool, _value), do: []
  defp value(type, integer) when type in [:i32, :i64], do: varint(zigzag(integer))
  defp value(:binary, binary), do: [varint(byte_size(binary)), binary]
  defp value(:struct, fields), do: thrift(fields)

  defp value({:list, type}, items) do
    [list_header(length(items), type_code(type, nil)) | Enum.map(items, &value(type, &1))]
  end

  @spec list_header(non_neg_integer(), 1..12) :: byte() | iolist()
  defp list_header(length, type) when length < 15, do: length <<< 4 ||| type
  defp list_header(length, type), do: [0xF0 ||| type, varint(length)]

  @spec zigzag(non_neg_integer()) :: non_neg_integer()
  defp zigzag(integer) when integer >= 0, do: integer <<< 1

  @spec varint(non_neg_integer()) :: byte() | iolist()
  defp varint(integer) when integer < 128, do: integer
  defp varint(integer), do: [(integer &&& 127) ||| 128 | List.wrap(varint(integer >>> 7))]
end
