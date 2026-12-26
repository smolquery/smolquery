defmodule Smolquery.BufferService.TableBuffer.CommitLog do
  @moduledoc """
  The rows of a table that are on disk and not yet in a micro-segment.

  A group commit of packed columns needs only one thing before its callers may
  be answered: its rows on disk. A micro-segment costs a file, a hard link, a
  read of the footer and two fsyncs for that. One record appended to an open
  file costs one write and one fsync. So
  `Smolquery.BufferService.TableBuffer.Committer` appends here, answers, keeps
  the rows in memory, and writes one micro-segment for many commits later.

  ## One file for one segment

  A log is named after the micro-segment its rows will become, and is deleted
  once the manifest holds that segment. So recovery needs no positions and no
  marks: a log whose id the manifest knows is done and is deleted, and any
  other log is read back and written as the segment of that id. A crash at any
  point between the two leaves either the one or the other.

  The files lie beside the table's manifest log, whose existence is what makes
  `Smolquery.BufferService.Adopter` start the table's buffer after a restart.

  ## A record

  Four bytes of length, four bytes of CRC-32, and a compressed Erlang term with
  the schema, the columns and the batch ids of the commit.

  A record that could not be written or synced is cut off again, because its
  callers are told so and may send the batch once more. Nothing is appended to
  such a file afterwards.

  So what `leftover/2` cannot read is one of two things. At the end of the file
  it is a record that a crash cut short, or the zeros that a file system can
  leave there after a power cut. It was never synced, so no caller was answered
  for it, and it is passed over. A record in front of others was synced before
  they were written, so the disk has damaged it. That is logged as an error, the
  records behind it are read, and the file is kept with `.damaged` in its name.

  The term is decoded with `:safe`, which refuses an atom the node does not know
  yet. The atoms of a schema come from `Smolquery.Schema` and
  `Smolquery.Schema.Field`. Recovery runs at boot, before anything else needs
  those modules, so it loads them first.

  The fsync of a record covers the contents of the file. Its name is in the
  directory, so `open/2` syncs that once, before the first record.

  ## Where it does not apply

  A log on this disk is what the commit promises only where the segment would
  be on this disk alone. A table with replicas, or with a shared store, commits
  a segment as before (`usable?/1`).
  """

  require Logger

  alias Smolquery.BufferService.HotManifest
  alias Smolquery.BufferService.Replicator
  alias Smolquery.BufferService.Runtime
  alias Smolquery.Schema
  alias Smolquery.Segments.ColumnarWriter
  alias Smolquery.Segments.Id
  alias Smolquery.Segments.Store

  @extension ".rows"
  @compression %{compressionLevel: 1}

  @enforce_keys [:id, :file]
  defstruct [:id, :file, size: 0]

  @typedoc "An open log. `size` is where its last good record ends."
  @type t :: %__MODULE__{id: String.t(), file: :file.fd(), size: non_neg_integer()}

  @type logged :: %{
          schema: Schema.t(),
          chunks: [{:columns, ColumnarWriter.columns()}],
          batch_ids: [String.t()],
          row_count: non_neg_integer(),
          byte_size: non_neg_integer()
        }

  @doc """
  Whether a log on this node's disk is as durable as a segment would be.
  """
  @spec usable?(Runtime.t()) :: boolean()
  def usable?(%Runtime{store: store, replicator: replicator}),
    do: not Store.shared?(store) and Replicator.redundancy(replicator) == 0

  @doc """
  Opens a new, empty log for a table.
  """
  @spec open(Runtime.t(), Store.table_ref()) :: {:ok, t()} | {:error, term()}
  def open(%Runtime{} = runtime, table_ref) do
    id = Id.generate()

    with {:ok, path} <- path(runtime, table_ref, id),
         {:ok, file} <- :file.open(path, [:append, :raw, :binary, :exclusive]) do
      case sync_directory(Path.dirname(path)) do
        :ok ->
          {:ok, %__MODULE__{id: id, file: file}}

        {:error, _reason} = error ->
          _closed = :file.close(file)
          _deleted = :file.delete(path, [:raw])
          error
      end
    end
  end

  @spec sync_directory(Path.t()) :: :ok | {:error, term()}
  defp sync_directory(path) do
    with {:ok, directory} <- :file.open(path, [:read, :raw, :directory]) do
      synced = :file.sync(directory)
      _closed = :file.close(directory)
      synced
    end
  end

  @doc """
  Appends one record and returns once it is on disk.

  After an error the record is not in the log, and the log takes no more
  records: close it.
  """
  @spec append(t(), logged()) :: {:ok, t()} | {:error, term()}
  def append(%__MODULE__{file: file, size: size} = log, record) do
    fields = Map.take(record, [:schema, :chunks, :batch_ids, :row_count, :byte_size])
    body = fields |> :erlang.term_to_iovec() |> :zstd.compress(@compression)
    length = IO.iodata_length(body)

    with :ok <- :file.write(file, [<<length::32, :erlang.crc32(body)::32>>, body]),
         :ok <- :file.sync(file) do
      {:ok, %{log | size: size + 8 + length}}
    else
      {:error, _reason} = error ->
        cut_back(log)
        error
    end
  end

  @spec cut_back(t()) :: :ok
  defp cut_back(%__MODULE__{id: id, file: file, size: size}) do
    with {:ok, ^size} <- :file.position(file, size),
         :ok <- :file.truncate(file),
         :ok <- :file.sync(file) do
      :ok
    else
      {:error, reason} ->
        Logger.error(
          "a refused commit could not be cut off the commit log #{id}: #{inspect(reason)}. " <>
            "Its rows may be there after a restart"
        )
    end
  end

  @doc """
  Closes a log that takes no more records.
  """
  @spec close(t()) :: :ok | {:error, term()}
  def close(%__MODULE__{file: file}), do: :file.close(file)

  @doc """
  Deletes the log of a segment that the manifest holds.
  """
  @spec delete(Runtime.t(), Store.table_ref(), String.t()) :: :ok | {:error, term()}
  def delete(%Runtime{} = runtime, table_ref, id) do
    with {:ok, path} <- path(runtime, table_ref, id), do: :file.delete(path, [:raw])
  end

  @doc """
  Whether a table has logs on disk, written as segments or not.
  """
  @spec any?(Runtime.t(), Store.table_ref()) :: boolean()
  def any?(%Runtime{} = runtime, table_ref), do: ids(runtime, table_ref) != []

  @doc """
  The logs on disk, oldest first, with the records that no segment holds.

  A log that is done comes with no records, as an empty one does, and can be
  deleted. For recovery, before the table takes a write.
  """
  @spec leftover(Runtime.t(), Store.table_ref()) :: [{String.t(), [logged()]}]
  def leftover(%Runtime{} = runtime, table_ref),
    do: for(id <- ids(runtime, table_ref), do: {id, records(runtime, table_ref, id)})

  @spec records(Runtime.t(), Store.table_ref(), String.t()) :: [logged()]
  defp records(runtime, table_ref, id) do
    with :error <- HotManifest.entry(runtime.manifest, table_ref, id),
         {:ok, path} <- path(runtime, table_ref, id) do
      {records, damaged?} = path |> File.read!() |> parse([], false)
      if damaged?, do: keep_damaged(path)

      records
    else
      _written_as_a_segment -> []
    end
  end

  @spec parse(binary(), [logged()], boolean()) :: {[logged()], boolean()}
  defp parse(<<size::32, checksum::32, body::binary-size(size), rest::binary>>, records, damaged?)
       when size > 0 do
    cond do
      :erlang.crc32(body) == checksum ->
        parse(rest, [body |> :zstd.decompress() |> decode() | records], damaged?)

      rest == "" ->
        {Enum.reverse(records), damaged?}

      true ->
        parse(rest, records, true)
    end
  end

  defp parse(_torn_or_empty, records, damaged?), do: {Enum.reverse(records), damaged?}

  @spec keep_damaged(Path.t()) :: :ok
  defp keep_damaged(path) do
    kept = path <> ".damaged"
    linked = File.ln(path, kept)

    Logger.error(
      "a record in the commit log #{path} is damaged and its rows are lost. " <>
        "The other records are read. The file is kept as #{kept}: #{inspect(linked)}"
    )
  end

  @spec decode(iodata()) :: logged()
  defp decode(term) do
    Enum.each([Schema, Schema.Field], &Code.ensure_loaded!/1)

    term |> IO.iodata_to_binary() |> :erlang.binary_to_term([:safe])
  end

  @spec ids(Runtime.t(), Store.table_ref()) :: [String.t()]
  defp ids(runtime, table_ref) do
    with {:ok, manifest_log} <- HotManifest.log_path(runtime.manifest, table_ref),
         {:ok, names} <- File.ls(Path.dirname(manifest_log)) do
      names
      |> Enum.filter(&(Path.extname(&1) == @extension))
      |> Enum.map(&Path.rootname/1)
      |> Enum.sort()
    else
      _no_directory -> []
    end
  end

  @spec path(Runtime.t(), Store.table_ref(), String.t()) :: {:ok, Path.t()} | {:error, term()}
  defp path(runtime, table_ref, id) do
    with {:ok, manifest_log} <- HotManifest.log_path(runtime.manifest, table_ref),
         do: {:ok, Path.join(Path.dirname(manifest_log), id <> @extension)}
  end
end
