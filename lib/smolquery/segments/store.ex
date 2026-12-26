defmodule Smolquery.Segments.Store do
  @moduledoc """
  Where written segments live — the seam between the write path and its storage.

  Both tiers write through this: buffer nodes put micro-segments, the sealer puts
  merged sealed segments. One abstraction serves both because a segment is the
  same kind of thing either way — write-once bytes named by a key — and because
  the hot tier's storage is a live architectural question. Micro-segments on
  local disk make ack latency a local fsync; micro-segments in an object store
  close the single-copy loss window instead. Which one a deployment wants is a
  trade-off, not a truth, so it is configuration.

  A store is a value, not a process: `%Store{}` pairs an implementation module
  with its configuration, the same shape as `Smolquery.Catalog`.

  ## The durability contract

  `put/3` returns only once the object is durable *by that store's definition* —
  `Store.Local` fsyncs and renames, an object store would return on a committed
  upload. Everything above this module writes its ack contract against `put/3`
  and needs to know nothing else, which is what lets the BufferService promise
  "acked means durable" without naming a storage medium. What differs between
  stores is the size of the loss window, and that belongs in each
  implementation's `@moduledoc`.

  ## Encoding happens inside `put/3`

  `put/3` takes a function rather than bytes or a path the caller chose. The
  store creates the staging location, hands it over to be written, and commits
  it. Two reasons, both structural: DuckDB's `COPY` writes Parquet to a file,
  so no segment ever becomes an Elixir binary on the way to storage — which
  matters most for the sealer's 128–512 MB segments — and a caller cannot stage a
  file on the wrong filesystem, which would silently turn `Store.Local`'s atomic
  rename into a cross-device copy.

  ## Reading a segment back

  `location/2` is what a reader opens: an absolute path for `Store.Local`, an
  `s3://` URL for an object store. `shared?/1` says whether that location means
  anything from another node. It is `false` for local disk, which is precisely
  why `BufferService.HotServer` exists to serve those bytes over HTTP; a shared
  store makes that hop unnecessary and the query engine reads the location
  directly through `httpfs`.

  A reader that is not DuckDB needs a file. `fetch/3` gives it one: the segment
  itself where the store is this node's disk, a copy where it is not.

  ## Usage

      store = Smolquery.Segments.Store.Local.new(dir: "/var/lib/smolquery/buffer")

      {:ok, prefix} = Smolquery.Segments.Store.prefix({"analytics", "events"})
      {:ok, segment} =
        Smolquery.Segments.Writer.write({:ndjson, [spooled_path]}, schema,
          store: store, prefix: prefix, engine: MyEngine)

      {:ok, keys} = Smolquery.Segments.Store.list(store, prefix)

  """

  alias Smolquery.Identifier
  alias Smolquery.Segments.Id

  @enforce_keys [:impl, :config]
  defstruct [:impl, :config]

  @type t :: %__MODULE__{impl: module(), config: term()}

  @typedoc """
  How a store is configured: an implementation and its options, as
  `config/runtime.exs` writes `{Smolquery.Segments.Store.S3, s3_options}`,
  a built store, or nothing.
  """
  @type configured :: {module(), keyword()} | t() | nil

  @doc """
  The store a configuration names, built; a built store or `nil` as given.

      iex> %Smolquery.Segments.Store{impl: Smolquery.Segments.Store.Local} =
      ...>   Smolquery.Segments.Store.from_config({Smolquery.Segments.Store.Local, dir: "/tmp/sealed"})
      iex> Smolquery.Segments.Store.from_config(nil)
      nil

  """
  @spec from_config(configured()) :: t() | nil
  def from_config(nil), do: nil
  def from_config({impl, opts}) when is_atom(impl), do: impl.new(opts)
  def from_config(%__MODULE__{} = store), do: store

  @typedoc """
  A segment's name within a store — `"<dataset>/<table>/<ulid>.parquet"`.

  Keys are store-agnostic on purpose: the same key names a path under
  `Store.Local` and an object under an object store, so `list/2` over a table
  prefix means the same thing in both.
  """
  @type key :: String.t()

  @typedoc """
  A table, qualified by its dataset: `{dataset, table}`.

  Defined here rather than borrowed from `Smolquery.Catalog` so the buffer service
  can name a table without depending on a catalog it is forbidden to touch.
  """
  @type table_ref :: {String.t(), String.t()}

  @typedoc """
  Writes the segment's bytes to the staging path it is given.

  The store calls it once, in the caller's process, before it commits the
  file. An encoder that learns something while it has the staged file — the
  row count and stats DuckDB reads off it — answers `{:ok, meta}`, and `put/3`
  hands `meta` back in its result; nothing else has to read the file again
  from wherever the store put it.
  """
  @type encoder :: (Path.t() -> :ok | {:ok, term()} | {:error, term()})

  @type put_result :: %{location: String.t(), byte_size: non_neg_integer(), meta: term()}

  @extension ".parquet"
  @parquet_magic "PAR1"
  @magic_bytes byte_size(@parquet_magic)
  @footer_length_bytes 4
  @min_parquet_bytes @magic_bytes * 2 + @footer_length_bytes

  @callback put(config :: term(), key(), encoder()) :: {:ok, put_result()} | {:error, term()}
  @callback location(config :: term(), key()) :: String.t()
  @callback fetch(config :: term(), location :: String.t(), into :: Path.t()) ::
              {:ok, Path.t()} | {:error, term()}
  @callback list(config :: term(), prefix :: String.t()) :: {:ok, [key()]} | {:error, term()}
  @callback delete(config :: term(), key()) :: :ok | {:error, term()}
  @callback shared?(config :: term()) :: boolean()
  @callback sweep_staging(config :: term(), age_ms :: non_neg_integer()) ::
              {:ok, [String.t()]} | {:error, term()}

  @doc """
  Stores a segment at `key`, calling `encoder` with the staging path to write.

  Returns the object's location and its size once the write is durable. A failed
  encode leaves nothing behind at `key`, so a reader never sees a partial
  segment.

  The key is validated here, not only in `key/2` — a key recovered from a log,
  a catalog row, or a wire message gets the same traversal check as one this
  module built.

  The staged bytes are validated here too: the encoder every implementation
  receives is wrapped so `validate_parquet/1` runs on the staged file the
  moment the encode returns, before any implementation commits it (T-309).
  Enforcing it in this dispatcher rather than per implementation means a new
  backend cannot forget the check.
  """
  @spec put(t(), key(), encoder()) :: {:ok, put_result()} | {:error, term()}
  def put(%__MODULE__{} = store, key, encoder) do
    with {:ok, key} <- validate_key(key) do
      store.impl.put(store.config, key, validating(encoder))
    end
  end

  defp validating(encoder) do
    fn staged ->
      with {:ok, meta} <- encoded(encoder.(staged)),
           :ok <- validate_parquet(staged) do
        {:ok, meta}
      end
    end
  end

  defp encoded(:ok), do: {:ok, nil}
  defp encoded({:ok, _meta} = encoded), do: encoded
  defp encoded({:error, _reason} = error), do: error

  @doc """
  Deletes staged writes older than `age_ms`, returning what was deleted.

  `put/3` cleans up after a failure it can see, but a killed encoder leaves its
  staging bytes behind with nothing else naming them — they are never a
  segment, so no manifest, catalog, or garbage collector will ever delete
  them. This is that deleter.

  The age is the guard against sweeping a write that is merely in flight: pass
  a duration comfortably longer than the slowest write this store serves, or
  `0` only from a boot path where nothing can be writing yet.
  """
  @spec sweep_staging(t(), non_neg_integer()) :: {:ok, [String.t()]} | {:error, term()}
  def sweep_staging(%__MODULE__{} = store, age_ms) when is_integer(age_ms) and age_ms >= 0 do
    store.impl.sweep_staging(store.config, age_ms)
  end

  @doc """
  Where a reader opens the segment at `key`.

  Raises on a key that fails validation: every key reaching this function came
  from this module or from a manifest this module wrote, so an invalid one is a
  bug or tampering, never a routine outcome.
  """
  @spec location(t(), key()) :: String.t()
  def location(%__MODULE__{} = store, key) do
    case validate_key(key) do
      {:ok, key} -> store.impl.location(store.config, key)
      {:error, reason} -> raise ArgumentError, "invalid store key: #{inspect(reason)}"
    end
  end

  @doc """
  A path on this node's disk that holds the segment at `location`, one that
  `location/2` gave.

  A store on local disk answers the path of the segment itself and copies
  nothing. An object store copies the object to the file `into`, piece by piece,
  so its size does not matter to memory, and answers `into`. So a caller deletes
  `into` when it is done, whatever the answer was, and never the path it got.

  A copy that is not whole is an error, and no error leaves a file at `into`.
  """
  @spec fetch(t(), String.t(), Path.t()) :: {:ok, Path.t()} | {:error, term()}
  def fetch(%__MODULE__{} = store, location, into),
    do: store.impl.fetch(store.config, location, into)

  @doc """
  Every segment key under `prefix`.

  This is how recovery finds what storage actually holds, which the manifest is
  then reconciled against.
  """
  @spec list(t(), String.t()) :: {:ok, [key()]} | {:error, term()}
  def list(%__MODULE__{} = store, prefix) do
    with {:ok, prefix} <- validate_prefix(prefix) do
      store.impl.list(store.config, prefix)
    end
  end

  @doc """
  Removes the segment at `key`.

  Deleting a key the store does not hold is `:ok` — retirement and GC both retry,
  and neither should need to know whether a previous attempt got that far.
  """
  @spec delete(t(), key()) :: :ok | {:error, term()}
  def delete(%__MODULE__{} = store, key) do
    with {:ok, key} <- validate_key(key) do
      store.impl.delete(store.config, key)
    end
  end

  @doc """
  Whether a `location/2` is readable from another node.

  `false` for a store on one node's disk, `true` for an object store. Callers use
  it to decide whether a segment needs serving over HTTP or can be handed to a
  remote reader as-is.
  """
  @spec shared?(t()) :: boolean()
  def shared?(%__MODULE__{} = store), do: store.impl.shared?(store.config)

  @doc """
  A staged file's write time, in POSIX seconds — `:infinity` if it is
  already gone (a race with another sweep, or the write it staged for
  finished first).

  Shared by every implementation whose `put/3` stages through a local
  directory before committing elsewhere — `Store.Local` before its rename,
  `Store.S3` before its upload — since `sweep_staging/2`'s "is this old
  enough to be an abandoned write" question is the same filesystem check
  either way.
  """
  @spec staged_at(Path.t()) :: integer() | :infinity
  def staged_at(path) do
    case File.stat(path, time: :posix) do
      {:ok, %File.Stat{mtime: mtime}} -> mtime
      {:error, _reason} -> :infinity
    end
  end

  @doc """
  Whether a staged file is a Parquet file large enough to be one, or a
  truncated write.

  Checks the `PAR1` magic at the start and the end of the file — a Parquet
  reader's own definition of "this is a Parquet file" — and the structural
  size floor of #{@min_parquet_bytes} bytes: two magic markers plus the
  mandatory 4-byte footer length between them. This catches a truncated
  encode or a truncated crash-recovery retry before any store commits it
  (T-309); it is not a full footer parse, so it cannot catch corruption that
  leaves both magic markers intact.

  A failure to read the file at all — `:enoent`, `:eacces`, `:emfile` —
  returns that posix reason as-is, never `:truncated_parquet`: an
  environment fault must not be reported as data corruption, because the
  compactor quarantines on corruption verdicts (T-310).

  `put/3` runs this on every staged file for every implementation; it stays
  public for a caller that wants to check a file of its own.
  """
  @spec validate_parquet(Path.t()) :: :ok | {:error, :truncated_parquet | File.posix()}
  def validate_parquet(path) do
    case File.stat(path) do
      {:ok, %File.Stat{size: size}} when size >= @min_parquet_bytes -> check_magic(path, size)
      {:ok, %File.Stat{}} -> {:error, :truncated_parquet}
      {:error, reason} -> {:error, reason}
    end
  end

  defp check_magic(path, size) do
    case :file.open(path, [:read, :raw, :binary]) do
      {:ok, fd} ->
        reads = :file.pread(fd, [{0, @magic_bytes}, {size - @magic_bytes, @magic_bytes}])
        :file.close(fd)

        case reads do
          {:ok, [@parquet_magic, @parquet_magic]} -> :ok
          _missing_magic -> {:error, :truncated_parquet}
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc """
  The key prefix a table's segments live under.

  Both components are validated as identifiers before becoming key components,
  so a key can never carry a path traversal or a quote into a store.
  """
  @spec prefix(table_ref()) :: {:ok, String.t()} | {:error, term()}
  def prefix({dataset, table}) do
    with {:ok, dataset} <- Identifier.validate(dataset),
         {:ok, table} <- Identifier.validate(table) do
      {:ok, dataset <> "/" <> table}
    end
  end

  @doc """
  The key naming segment `id` under `prefix`.
  """
  @spec key(String.t(), String.t()) :: {:ok, key()} | {:error, term()}
  def key(prefix, id) do
    with {:ok, prefix} <- validate_prefix(prefix),
         {:ok, id} <- validate_id(id) do
      {:ok, join(prefix, id <> @extension)}
    end
  end

  @doc """
  The segment id a key names, if it names one.
  """
  @spec id(key()) :: {:ok, String.t()} | :error
  def id(key) do
    id = Path.basename(key, @extension)

    if Id.valid?(id), do: {:ok, id}, else: :error
  end

  defp validate_prefix(""), do: {:ok, ""}

  defp validate_prefix(prefix) when is_binary(prefix) do
    if valid_segments?(String.split(prefix, "/")) do
      {:ok, prefix}
    else
      {:error, {:invalid_prefix, prefix}}
    end
  end

  defp validate_prefix(prefix), do: {:error, {:invalid_prefix, prefix}}

  defp validate_key(key) when is_binary(key) and key != "" do
    if valid_segments?(String.split(key, "/")) do
      {:ok, key}
    else
      {:error, {:invalid_key, key}}
    end
  end

  defp validate_key(key), do: {:error, {:invalid_key, key}}

  defp valid_segments?([first | _rest] = segments) do
    not String.starts_with?(first, ".") and
      Enum.all?(segments, &(&1 != "" and &1 != "." and &1 != ".."))
  end

  defp validate_id(id) do
    if Id.valid?(id), do: {:ok, id}, else: {:error, {:invalid_segment_id, id}}
  end

  defp join("", name), do: name
  defp join(prefix, name), do: prefix <> "/" <> name
end
