defmodule Smolquery.StorageService.PackedMerge do
  @moduledoc """
  The merge of a claim whose table has only columns that can be packed, without
  DuckDB.

  `Smolquery.StorageService.Merge` sorts a claim in DuckDB, and that sort is
  the largest use of memory on a node. This module writes the same rows in the
  same order with `Smolquery.Segments.PackedSeal`. Everything around the file
  is the same: the claim, the key, the store, the registration, the retirement.

  ## Which claims it takes

  `takes?/2` decides from the table's schema and the claim's manifest entries,
  before any work. How the rows arrived does not matter: a table that only ever
  took JSON goes here too when its columns fit. Schema and entries are the same at
  every attempt, so a claim does not change its way after an error.

  | the claim goes to DuckDB when | why |
  |---|---|
  | a column has a type other than `:int64`, `:timestamp`, `:float64` | not packed |
  | a column is nullable, as every added column is | packed columns hold no nulls |
  | a column is materialized | DuckDB computes it |
  | the table has more than 8 columns | a row group is held in memory, 8 MiB for each column, and nothing here spills it |
  | the clustering key is empty or holds a float | nothing to sort by, or no integer order |
  | an entry has no field ids, or lacks the id of a column | DuckDB finds columns by name and fills in nulls |
  | the hot tier is a shared store | the entry names an object, not a URL of a buffer node |

  The codec of a segment is not in its entry, so `write/5` finds out: it answers
  `:unsupported_codec` for a segment that the buffer compressed with `:lz4raw`,
  and `Smolquery.StorageService.Merge` hands that claim to DuckDB. Any other
  error here is an error of the seal.

  A dropped column needs no rule. Columns are found by field id, so what an
  older segment holds under another id is not read. A changed clustering key
  and rows that DuckDB wrote need none either, since every input is sorted here.
  """

  alias Smolquery.BufferService.HotClient
  alias Smolquery.Schema
  alias Smolquery.Schema.Field
  alias Smolquery.Segments.ColumnarWriter
  alias Smolquery.Segments.PackedSeal
  alias Smolquery.Segments.Writer
  alias Smolquery.StorageService.Runtime

  @max_columns 8

  @typedoc "One input: the URL of a segment, and its columns' ids by name."
  @type source :: %{String.t() => term()}

  @doc "Whether this module merges a claim of `sources` for a table of `schema`."
  @spec takes?(Schema.t(), [source()]) :: boolean()
  def takes?(%Schema{fields: fields} = schema, sources) do
    length(fields) <= @max_columns and Enum.all?(fields, &packed?/1) and integer_keys?(schema) and
      Enum.all?(sources, &holds?(&1, fields))
  end

  @spec packed?(Field.t()) :: boolean()
  defp packed?(%Field{type: type, nullable: nullable, materialized: materialized}),
    do: ColumnarWriter.packs?(type) and not nullable and is_nil(materialized)

  @spec integer_keys?(Schema.t()) :: boolean()
  defp integer_keys?(schema) do
    keys = Schema.clustering_columns(schema)

    keys != [] and
      Enum.all?(
        keys,
        &match?({:ok, %Field{type: type}} when type != :float64, Schema.field(schema, &1))
      )
  end

  @spec holds?(source(), [Field.t()]) :: boolean()
  defp holds?(%{"url" => "http" <> _rest, "field_ids" => %{} = field_ids}, fields) do
    ids = Map.values(field_ids)
    Enum.all?(fields, &(&1.id in ids))
  end

  defp holds?(_source, _fields), do: false

  @doc """
  Writes the rows of `sources`, `row_count` in all, to the file `staged`.

  Answers `{:error, :unsupported_codec}` when it cannot read a source. Fails when
  the inputs hold another number of rows than the manifest says, or when DuckDB does not read the footer of the file, before the store takes it.
  """
  @spec write(Runtime.t(), Schema.t(), [source()], non_neg_integer(), Path.t()) ::
          :ok | {:error, term()}
  def write(%Runtime{} = runtime, %Schema{} = schema, sources, row_count, staged) do
    with {:ok, scratch} <- scratch_file(),
         {:ok, inputs} <- native(PackedSeal.open(columns(schema), keys(schema), scratch)),
         {:ok, ^row_count} <- add_all(inputs, runtime, schema, sources),
         {:ok, output} <- native(PackedSeal.create(inputs, staged, options(runtime, schema))),
         :ok <- write_row_groups(output) do
      Writer.footer_agrees(Runtime.merge_engine(runtime), staged, row_count)
    else
      {:ok, other} -> {:error, {:row_count_mismatch, row_count, other}}
      {:error, reason} -> {:error, reason}
    end
  end

  @spec scratch_file() :: {:ok, Path.t()} | {:error, term()}
  defp scratch_file do
    directory = Path.expand(Runtime.spill_root())

    case File.mkdir_p(directory) do
      :ok -> {:ok, Path.join(directory, "packed_seal_runs")}
      {:error, reason} -> {:error, {:merge_scratch_failed, reason, directory}}
    end
  end

  @spec columns(Schema.t()) :: [PackedSeal.column()]
  defp columns(%Schema{fields: fields}), do: Enum.map(fields, &{&1.name, &1.type, &1.id})

  @spec keys(Schema.t()) :: [non_neg_integer(), ...]
  defp keys(schema) do
    names = Schema.names(schema)

    Enum.map(Schema.clustering_columns(schema), fn key -> Enum.find_index(names, &(&1 == key)) end)
  end

  @spec options(Runtime.t(), Schema.t()) :: PackedSeal.options()
  defp options(runtime, %Schema{fields: fields}) do
    %{
      compression: runtime.compression,
      row_group_rows: row_group_rows(runtime, length(fields) * 8),
      page_bytes: runtime.seal_data_page_bytes
    }
  end

  @spec row_group_rows(Runtime.t(), pos_integer()) :: pos_integer()
  defp row_group_rows(%Runtime{seal_row_group_bytes: nil} = runtime, _row_bytes),
    do: runtime.seal_row_group_size

  defp row_group_rows(runtime, row_bytes),
    do: min(runtime.seal_row_group_size, max(div(runtime.seal_row_group_bytes, row_bytes), 1))

  @spec add_all(PackedSeal.inputs(), Runtime.t(), Schema.t(), [source()]) ::
          {:ok, non_neg_integer()} | {:error, term()}
  defp add_all(inputs, runtime, %Schema{fields: fields}, sources) do
    Enum.reduce_while(sources, {:ok, 0}, fn source, {:ok, total} ->
      with {:ok, segment} <- HotClient.segment(source["url"], runtime.buffer_timeout_ms),
           {:ok, rows} <- native(PackedSeal.add(inputs, segment, names(source, fields))) do
        {:cont, {:ok, total + rows}}
      else
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
  end

  @spec names(source(), [Field.t()]) :: [String.t()]
  defp names(%{"field_ids" => field_ids}, fields) do
    by_id = Map.new(field_ids, fn {name, id} -> {id, name} end)
    Enum.map(fields, &Map.fetch!(by_id, &1.id))
  end

  @spec write_row_groups(PackedSeal.output()) :: :ok | {:error, term()}
  defp write_row_groups(output) do
    case native(PackedSeal.write_row_group(output)) do
      {:ok, :more} -> write_row_groups(output)
      {:ok, :done} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  @spec native({:ok, result} | {:error, PackedSeal.read_error()}) ::
          {:ok, result} | {:error, {:packed_seal_failed, String.t()} | :unsupported_codec}
        when result: term()
  defp native({:ok, result}), do: {:ok, result}
  defp native({:error, :unsupported_codec}), do: {:error, :unsupported_codec}
  defp native({:error, {:damaged, message}}), do: {:error, {:packed_seal_failed, message}}
  defp native({:error, message}), do: {:error, {:packed_seal_failed, message}}
end
