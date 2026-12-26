defmodule Smolquery.StorageService.PackedMerge do
  @moduledoc """
  The merge of files whose table has only columns that can be packed, without
  DuckDB: a claim of the hot tier, or a group of sealed files that is compacted.

  `Smolquery.StorageService.Merge` sorts in DuckDB, and that sort is the largest
  use of memory on a node. This module writes the same rows in the same order
  with `Smolquery.Segments.PackedSeal`. Everything around the file is the same:
  the plan or the claim, the key, the store, the catalog, the retirement.

  ## Which inputs it takes

  `takes?/3` decides from the table's schema and what is known of the inputs,
  before any work. How the rows arrived does not matter: a table that only ever
  took JSON goes here too when its columns fit. Schema and inputs are the same at
  every attempt, so a claim does not change its way after an error.

  | the inputs go to DuckDB when | why |
  |---|---|
  | a column has a type other than `:int64`, `:timestamp`, `:float64` | not packed |
  | a column is nullable, as every added column is | packed columns hold no nulls |
  | a column is materialized | DuckDB computes it |
  | the table has more than 8 columns | a row group is held in memory, 8 MiB for each column, and nothing here spills it |
  | the clustering key is empty or holds a float | nothing to sort by, or no integer order |
  | an input has no field ids, or lacks the id of a column | DuckDB finds columns by name and fills in nulls |
  | the inputs are a claim and the hot tier is a shared store | the entry names an object, not a URL of a buffer node |

  It is the table's column that must not be nullable. DuckDB writes every column
  of a file as one that may be null, and such a file is taken.

  The codec of an input and the types of its columns are not known before it is
  opened, so `write/6` finds out. It answers `:unsupported_segment` for a file
  compressed with LZ4 and for one where a column has another type than the
  table's, and `Smolquery.StorageService.Merge` hands those inputs to DuckDB, which
  converts the values or says why it cannot. Only the buffer writes LZ4, and none
  of our writers another type, so both are the exception. Any other error here is
  an error of the merge.

  A dropped column needs no rule. Columns are found by field id, so what an
  older file holds under another id is not read. A changed clustering key
  and rows that DuckDB wrote need none either, since every input is sorted here.

  ## Sealed files

  A sealed file is up to 1 GiB large, so it is read by its path and in pieces,
  see `Smolquery.Segments.PackedSeal`. A file in an object store is copied to
  local disk first (`Smolquery.Segments.Store.fetch/3`), added to the runs and
  deleted before the next one is copied.

  On disk are the runs, one input when they are objects, and the output. The runs
  are packed fast and not small, so they are larger than the inputs: 1.1 GB for
  0.9 GB of values that hardly compress, 117 MB for 29 MB of values that repeat.
  They take about 8 bytes a value at most, which is the rows as they are in
  memory.

  ## Errors

  A damaged input is `{:packed_input_damaged, url, message}`. It names the input
  by its URL and not by the copy, so the error of a file is the same at every
  attempt, which is what `Smolquery.StorageService.Scheduler.Quarantine` counts.
  Everything else that Rust cannot do, such as a write to a full disk, is
  `{:packed_seal_failed, message}`. Nothing here spills or has a limit to run
  into, so no error says how much memory a row takes.

  ## Time

  One budget covers a whole merge, from its start to the last row group: the
  runtime's `merge_copy_timeout_ms`, see
  `Smolquery.StorageService.PackedMerge.Budget`. It is looked at between two
  inputs, two runs and two row groups, and it ends the copy of an input at once.
  A merge that runs out of it is `{:merge_timed_out, step, ms}`. Not in it are the
  look of DuckDB at the footer, which has the engine's own timeout, and the upload
  of the file, which is the store's.
  """

  alias Smolquery.BufferService.HotClient
  alias Smolquery.Engine.CallExited
  alias Smolquery.Schema
  alias Smolquery.Schema.Field
  alias Smolquery.Segments.ColumnarWriter
  alias Smolquery.Segments.PackedSeal
  alias Smolquery.Segments.Store
  alias Smolquery.Segments.Writer
  alias Smolquery.StorageService.PackedMerge.Budget
  alias Smolquery.StorageService.Runtime

  @max_columns 8

  @typedoc "One input: where it is, and its columns' ids by name."
  @type source :: %{String.t() => term()}

  @typedoc """
  Where the inputs are read from: over HTTP from the buffer nodes, or from the
  store of sealed files, with the path at which one of its objects may be copied.
  """
  @type origin :: :hot | {:sealed, copy :: Path.t()}

  @doc "Whether this module merges `sources` of the hot or the sealed tier for a table of `schema`."
  @spec takes?(Schema.t(), :hot | :sealed, [source()]) :: boolean()
  def takes?(%Schema{fields: fields} = schema, tier, sources) do
    length(fields) <= @max_columns and Enum.all?(fields, &packed?/1) and integer_keys?(schema) and
      Enum.all?(sources, &(reachable?(tier, &1) and holds?(&1, fields)))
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

  @spec reachable?(:hot | :sealed, source()) :: boolean()
  defp reachable?(:hot, %{"url" => url}), do: String.starts_with?(url, "http")
  defp reachable?(:sealed, _source), do: true

  @spec holds?(source(), [Field.t()]) :: boolean()
  defp holds?(%{"field_ids" => %{} = field_ids}, fields) do
    ids = Map.values(field_ids)
    Enum.all?(fields, &(&1.id in ids))
  end

  defp holds?(_source, _fields), do: false

  @doc """
  Writes the rows of `sources`, `row_count` in all, to the file `staged`.

  Answers `{:error, :unsupported_segment}` when DuckDB has to read a source. Fails when
  the inputs hold another number of rows than `row_count`, or when DuckDB does not
  read the footer of the file, before the store takes it. After an error only
  `staged` is left, which the store deletes.
  """
  @spec write(Runtime.t(), Schema.t(), origin(), [source()], non_neg_integer(), Path.t()) ::
          :ok | {:error, term()}
  def write(%Runtime{} = runtime, %Schema{} = schema, origin, sources, row_count, staged) do
    budget = Budget.start(runtime.merge_copy_timeout_ms)

    with {:ok, scratch} <- scratch_file(),
         {:ok, inputs} <- native(PackedSeal.open(columns(schema), keys(schema), scratch)) do
      try do
        with {:ok, ^row_count} <- add_all(inputs, budget, runtime, schema, origin, sources),
             {:ok, output} <- native(PackedSeal.create(inputs, staged, options(runtime, schema))),
             :ok <- write_output(output, budget) do
          footer_agrees(runtime, staged, row_count)
        else
          {:ok, other} -> {:error, {:row_count_mismatch, row_count, other}}
          {:error, reason} -> {:error, reason}
        end
      after
        PackedSeal.close(inputs)
      end
    end
  end

  @spec footer_agrees(Runtime.t(), Path.t(), non_neg_integer()) :: :ok | {:error, term()}
  defp footer_agrees(runtime, staged, row_count) do
    engine = Runtime.merge_engine(runtime)

    case CallExited.catching(fn -> Writer.footer_agrees(engine, staged, row_count) end) do
      {:error, %CallExited{} = exited} -> {:error, {:merge_failed, exited}}
      answer -> answer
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

  @spec add_all(
          PackedSeal.inputs(),
          Budget.t(),
          Runtime.t(),
          Schema.t(),
          origin(),
          [source()]
        ) :: {:ok, non_neg_integer()} | {:error, term()}
  defp add_all(inputs, budget, runtime, %Schema{fields: fields}, origin, sources) do
    Enum.reduce_while(sources, {:ok, 0}, fn source, {:ok, total} ->
      case add(inputs, budget, runtime, origin, source["url"], names(source, fields)) do
        {:ok, rows} -> {:cont, {:ok, total + rows}}
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
  end

  @spec add(PackedSeal.inputs(), Budget.t(), Runtime.t(), origin(), String.t(), [String.t()]) ::
          {:ok, non_neg_integer()} | {:error, term()}
  defp add(inputs, budget, runtime, :hot, url, names) do
    copy = fn -> HotClient.segment(url, runtime.buffer_timeout_ms) end

    with {:ok, segment} <- Budget.call(budget, :copy_input, copy),
         do: inputs |> PackedSeal.add(segment, names) |> read(url)
  end

  defp add(inputs, budget, runtime, {:sealed, into}, url, names) do
    copy = fn -> Store.fetch(runtime.store, url, into) end

    with {:ok, path} <- Budget.call(budget, :copy_input, copy),
         {:ok, rows} <- inputs |> PackedSeal.add_file(path, names) |> read(url),
         {:ok, :done} <- read_runs(inputs, budget, url) do
      {:ok, rows}
    end
  after
    File.rm(into)
  end

  @spec read_runs(PackedSeal.inputs(), Budget.t(), String.t()) ::
          {:ok, :done} | {:error, term()}
  defp read_runs(inputs, budget, url) do
    with :ok <- Budget.check(budget, :read_input),
         {:ok, :more} <- inputs |> PackedSeal.read_run() |> read(url),
         do: read_runs(inputs, budget, url)
  end

  @spec names(source(), [Field.t()]) :: [String.t()]
  defp names(%{"field_ids" => field_ids}, fields) do
    by_id = Map.new(field_ids, fn {name, id} -> {id, name} end)
    Enum.map(fields, &Map.fetch!(by_id, &1.id))
  end

  @spec write_output(PackedSeal.output(), Budget.t()) :: :ok | {:error, term()}
  defp write_output(output, budget) do
    write_row_groups(output, budget)
  after
    PackedSeal.close(output)
  end

  @spec write_row_groups(PackedSeal.output(), Budget.t()) :: :ok | {:error, term()}
  defp write_row_groups(output, budget) do
    with :ok <- Budget.check(budget, :write_output),
         {:ok, progress} <- native(PackedSeal.write_row_group(output)) do
      if progress == :more, do: write_row_groups(output, budget), else: :ok
    end
  end

  @spec read({:ok, result} | {:error, PackedSeal.read_error()}, String.t()) ::
          {:ok, result} | {:error, term()}
        when result: term()
  defp read({:error, :unsupported_segment}, _url), do: {:error, :unsupported_segment}

  defp read({:error, {:damaged, message}}, url),
    do: {:error, {:packed_input_damaged, url, message}}

  defp read(answer, _url), do: native(answer)

  @spec native({:ok, result} | {:error, String.t()}) ::
          {:ok, result} | {:error, {:packed_seal_failed, String.t()}}
        when result: term()
  defp native({:ok, result}), do: {:ok, result}
  defp native({:error, message}), do: {:error, {:packed_seal_failed, message}}
end
