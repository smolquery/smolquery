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
  the schema, the columns and the batch ids of the commit. `unwritten/2` stops
  at the first record that is short or does not match its checksum. It was never
  fsynced, so no caller was answered for it. Nothing is ever appended behind
  such a record, because a failed append closes the file for good.

  The term is decoded with `:safe`, which refuses an atom the node does not know
  yet. The atoms of a schema come from `Smolquery.Schema` and
  `Smolquery.Schema.Field`. Recovery runs at boot, before anything else needs
  those modules, so it loads them first.

  The fsync covers the contents of the file and not its directory entry, the
  same accepted window as in `Smolquery.Segments.Store.Local`.

  ## Where it does not apply

  A log on this disk is what the commit promises only where the segment would
  be on this disk alone. A table with replicas, or with a shared store, commits
  a segment as before (`usable?/1`).
  """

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
  defstruct [:id, :file]

  @type t :: %__MODULE__{id: String.t(), file: :file.fd()}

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
      {:ok, %__MODULE__{id: id, file: file}}
    end
  end

  @doc """
  Appends one record and returns once it is on disk.
  """
  @spec append(t(), logged()) :: :ok | {:error, term()}
  def append(%__MODULE__{file: file}, record) do
    fields = Map.take(record, [:schema, :chunks, :batch_ids, :row_count, :byte_size])
    body = fields |> :erlang.term_to_iovec() |> :zstd.compress(@compression)

    with :ok <- :file.write(file, [<<IO.iodata_length(body)::32, :erlang.crc32(body)::32>>, body]),
         do: :file.sync(file)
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
  The logs whose rows no segment holds, oldest first, with their records.

  Deletes the logs that are done or empty. For recovery, before the table takes
  a write.
  """
  @spec unwritten(Runtime.t(), Store.table_ref()) :: [{String.t(), [logged(), ...]}]
  def unwritten(%Runtime{} = runtime, table_ref) do
    runtime
    |> ids(table_ref)
    |> Enum.flat_map(fn id ->
      case records(runtime, table_ref, id) do
        [] ->
          _deleted = delete(runtime, table_ref, id)
          []

        records ->
          [{id, records}]
      end
    end)
  end

  @spec records(Runtime.t(), Store.table_ref(), String.t()) :: [logged()]
  defp records(runtime, table_ref, id) do
    with :error <- HotManifest.entry(runtime.manifest, table_ref, id),
         {:ok, path} <- path(runtime, table_ref, id) do
      path |> File.read!() |> parse([])
    else
      _written_as_a_segment -> []
    end
  end

  @spec parse(binary(), [logged()]) :: [logged()]
  defp parse(<<size::32, checksum::32, body::binary-size(size), rest::binary>>, records) do
    if :erlang.crc32(body) == checksum do
      parse(rest, [body |> :zstd.decompress() |> decode() | records])
    else
      Enum.reverse(records)
    end
  end

  defp parse(_torn_or_empty, records), do: Enum.reverse(records)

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
