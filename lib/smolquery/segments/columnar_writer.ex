defmodule Smolquery.Segments.ColumnarWriter do
  @moduledoc """
  Writes a segment from packed columns, without DuckDB in the write.

  The columns are packed little-endian binaries, which is what a Parquet
  PLAIN page holds, so nothing is encoded value by value
  (`Smolquery.Segments.ParquetFile`). Bounds come from one pass over each
  column (`Smolquery.Segments.PackedColumns`). Durability is the store's, as in
  `Smolquery.Segments.Writer`.

  `write/3` keeps the order of the rows. `sorted/2` puts them in the order of
  the table's clustering key first, as the other writer does at every flush.
  The seal sorts all its inputs again, and sorted inputs halve that sort.

  A NaN or an infinity in a `:float64` column fails the write: neither has an
  Elixir float, so its bounds would not be sound.

  Packed columns hold no nulls, so every column of the file is `REQUIRED`, also
  one the table allows nulls in. `Smolquery.Segments.Writer` writes `OPTIONAL`
  for all of them. DuckDB reads both, and files of both in one table.
  """

  alias Smolquery.Schema
  alias Smolquery.Schema.Field
  alias Smolquery.Segments.Id
  alias Smolquery.Segments.PackedColumns
  alias Smolquery.Segments.ParquetFile
  alias Smolquery.Segments.Segment
  alias Smolquery.Segments.Store
  alias Smolquery.Segments.Writer

  @row_group_rows 122_880

  @typedoc "A row count and, by column name, that many packed 64-bit values."
  @type columns :: %{count: non_neg_integer(), columns: %{String.t() => binary()}}

  @doc """
  Writes `columns` as one segment. Takes the options of
  `Smolquery.Segments.Writer.write/3`; with `:engine`, DuckDB must also read
  the footer back and agree on the row count.
  """
  @spec write(columns(), Schema.t(), keyword()) :: {:ok, Segment.t()} | {:error, term()}
  def write(%{count: count} = columns, %Schema{} = schema, opts) do
    store = Keyword.fetch!(opts, :store)
    id = Keyword.get_lazy(opts, :id, &Id.generate/0)
    compression = Keyword.get(opts, :compression, {:zstd, 1})

    encoder = fn staged ->
      with {:ok, file, stats} <- encode(columns, schema, compression),
           :ok <- File.write(staged, file, [:raw]),
           :ok <- footer_agrees(Keyword.get(opts, :engine), staged, count),
           do: {:ok, stats}
    end

    with {:ok, key} <- Store.key(Keyword.get(opts, :prefix, ""), id),
         {:ok, put} <- Store.put(store, key, encoder) do
      {:ok,
       %Segment{
         id: id,
         key: key,
         path: put.location,
         row_count: count,
         byte_size: put.byte_size,
         field_ids: Schema.field_ids(schema),
         stats: put.meta
       }}
    end
  end

  @spec footer_agrees(atom(), Path.t(), non_neg_integer()) :: :ok | {:error, term()}
  defp footer_agrees(nil, _path, _rows), do: :ok
  defp footer_agrees(engine, path, rows), do: Writer.footer_agrees(engine, path, rows)

  @doc "Whether a column of `type` can be written from packed values."
  @spec packs?(Schema.logical_type()) :: boolean()
  def packs?(type), do: type in [:int64, :timestamp, :float64]

  @doc """
  One set of columns with the rows of all `batches`, sorted by the clustering
  key of `schema`. The rows stay in order of arrival when the table has no key,
  or when a column of the key is a float.
  """
  @spec sorted([columns(), ...], Schema.t()) :: columns()
  def sorted(batches, %Schema{fields: fields} = schema) do
    types = Map.new(fields, &{&1.name, &1.type})
    keys = Schema.clustering_columns(schema)

    if keys == [] or Enum.any?(keys, &(types[&1] == :float64)) do
      concat(batches)
    else
      names = keys ++ (Enum.map(fields, & &1.name) -- keys)
      packed = Enum.map(batches, fn batch -> Enum.map(names, &Map.fetch!(batch.columns, &1)) end)
      columns = names |> Enum.zip(PackedColumns.sort(packed, length(keys))) |> Map.new()

      %{count: Enum.sum_by(batches, & &1.count), columns: columns}
    end
  end

  @doc """
  One set of columns with the rows of all `batches`, in order. They must have
  the same columns.
  """
  @spec concat([columns(), ...]) :: columns()
  def concat([single]), do: single

  def concat([first | _rest] = batches) do
    joined =
      Map.new(first.columns, fn {name, _packed} ->
        {name, IO.iodata_to_binary(Enum.map(batches, &Map.fetch!(&1.columns, name)))}
      end)

    %{count: Enum.sum_by(batches, & &1.count), columns: joined}
  end

  @doc "The Parquet file for `columns` and each column's bounds and null count."
  @spec encode(columns(), Schema.t(), ParquetFile.compression()) ::
          {:ok, iodata(), map()} | {:error, term()}
  def encode(%{count: count, columns: columns}, %Schema{fields: fields} = schema, compression) do
    ids = Schema.field_ids(schema) || %{}

    if Enum.all?(fields, &(byte_size(Map.fetch!(columns, &1.name)) == count * 8)) do
      groups = Enum.map(slices(count), &row_group(&1, fields, columns))
      elements = Enum.map(fields, &element(&1, ids[&1.name]))
      file = ParquetFile.encode(elements, Enum.map(groups, &elem(&1, 0)), compression)
      {:ok, file, stats(fields, Enum.map(groups, &elem(&1, 1)))}
    else
      {:error, :column_length_mismatch}
    end
  catch
    :not_finite -> {:error, :not_finite}
  end

  @spec slices(non_neg_integer()) :: [{non_neg_integer(), pos_integer()}]
  defp slices(0), do: []

  defp slices(count) do
    for start <- 0..(count - 1)//@row_group_rows, do: {start, min(@row_group_rows, count - start)}
  end

  @spec row_group({non_neg_integer(), pos_integer()}, [Field.t()], map()) ::
          {{pos_integer(), [ParquetFile.column()]}, [{term(), term()}]}
  defp row_group({start, rows}, fields, columns) do
    {described, bounds} =
      fields
      |> Enum.map(fn %Field{name: name, type: type} ->
        page = columns |> Map.fetch!(name) |> binary_part(start * 8, rows * 8)
        {min, max} = bounds(type, page)

        {%{
           name: name,
           type: physical(type),
           page: page,
           min: packed(type, min),
           max: packed(type, max)
         }, {min, max}}
      end)
      |> Enum.unzip()

    {{rows, described}, bounds}
  end

  @spec stats([Field.t()], [[{term(), term()}]]) :: map()
  defp stats(fields, []), do: Map.new(fields, &{&1.name, Writer.column_stats(nil, nil, 0)})

  defp stats(fields, groups) do
    fields
    |> Enum.zip(Enum.zip_with(groups, & &1))
    |> Map.new(fn {%Field{name: name, type: type}, bounds} ->
      {mins, maxes} = Enum.unzip(bounds)
      min = manifest(type, Enum.min(mins))
      max = manifest(type, Enum.max(maxes))
      {name, Writer.column_stats(min, max, 0)}
    end)
  end

  @spec element(Field.t(), pos_integer() | nil) :: ParquetFile.element()
  defp element(%Field{name: name, type: type}, field_id),
    do: %{name: name, type: physical(type), converted: converted(type), field_id: field_id}

  @spec physical(Schema.logical_type()) :: :int64 | :double
  defp physical(:float64), do: :double
  defp physical(type) when type in [:int64, :timestamp], do: :int64

  @spec converted(Schema.logical_type()) :: :int_64 | :timestamp_micros | nil
  defp converted(:int64), do: :int_64
  defp converted(:timestamp), do: :timestamp_micros
  defp converted(:float64), do: nil

  @spec packed(Schema.logical_type(), number()) :: binary()
  defp packed(:float64, value), do: <<value::float-little-64>>
  defp packed(_type, value), do: <<value::signed-little-64>>

  @spec manifest(Schema.logical_type(), number()) :: term()
  defp manifest(:timestamp, microseconds),
    do: NaiveDateTime.add(~N[1970-01-01 00:00:00.000000], microseconds, :microsecond)

  defp manifest(_type, value), do: value

  @spec bounds(Schema.logical_type(), binary()) :: {number(), number()}
  defp bounds(:float64, page) do
    case PackedColumns.float_bounds(page) do
      :not_finite -> throw(:not_finite)
      bounds -> bounds
    end
  end

  defp bounds(_int64, page), do: PackedColumns.integer_bounds(page)
end
