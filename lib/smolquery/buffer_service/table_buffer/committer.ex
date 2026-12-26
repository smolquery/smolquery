defmodule Smolquery.BufferService.TableBuffer.Committer do
  @moduledoc """
  The durability half of a table's group commit (T-152, PL-20).

  `Smolquery.BufferService.TableBuffer` accumulates; this process makes
  batches durable — the DuckDB encode, the store put, the manifest append and
  fsync, and the replication round all run here, and the pending callers are
  answered from here once their rows are durable. That split is what
  pipelines the buffer: batch formation continues in the `TableBuffer` while
  a commit is in flight, instead of stopping for it.

  ## One writer per manifest log, still

  This process owns the table's manifest log for its lifetime. Everything
  else that appends — retires, drops, claims, replica entries — reaches the
  log through `with_log/3`, a call this process serializes with the commits
  it is running. Routing those appends here is also an ordering guarantee:
  a claim queued behind the commit that created its entries cannot ship to a
  follower before the entries themselves have replicated.
  A retire is the one mutation whose replication round runs *before* it
  takes the log: its ids belong to a claim that already shipped, so the
  round has nothing to order against a commit, and running it here would
  stall the table's group commit for a follower's answer (T-459).

  ## Encodes run concurrently; everything durable stays serial (T-169)

  The encode — merge, sort, Parquet, the store put — is the group commit's
  CPU, and it needs nothing from the log, so up to `encode_concurrency`
  commits encode in parallel as linked tasks. What each encode *becomes*
  durable through — the manifest append and fsync, the replication round,
  the callers' replies, the load accounting — runs in this process, one
  commit at a time, in encode-completion order. Completion order is not
  handoff order, and nothing here needs it to be: segments are independent
  entries, batch-id dedup is set-shaped on both ends, and a caller only
  ever waits on its own commit.

  The with_log ordering guarantee survives because a commit's manifest add
  and its replication round finish inside one serialized step: a claim
  reaching the log can only run between finishes, so every entry it can
  freeze has already replicated, exactly as when commits were fully serial.

  ## Commits queue; nothing re-runs

  Handoffs are casts; a burst of flushes becomes encode tasks up to the
  concurrency bound and a FIFO of waiting commits behind them. Before
  accepting a commit, the committer probes for its buffer's exit: a killed
  buffer's queued batches were never acked, so they are dropped rather than
  committed to callers who already saw the crash. With nothing queued, the
  buffer is this process's OTP parent, so gen_server handles the exit
  itself — `terminate/2` closes the log either way, and the encode tasks
  are linked, so they die with it. The registered name doubles as an
  exclusion lock — a restarted buffer cannot recover the table or reopen
  the log while the previous committer still holds it.

  `sync/2` is the barrier the buffer uses where it must not run ahead: a
  schema-change flush, a drain's force-seal, an in-flight duplicate, a
  graceful shutdown. It replies once every queued and encoding commit has
  finished.

  ## The heap goes back down (T-330)

  A commit arrives here as a copy, so this process's heap grows to hold every
  payload it accepts. The heap does not shrink on its own: the garbage lands
  on the old heap, and only a fullsweep collects an old heap. So this process
  starts under `Smolquery.BufferService.Runtime`'s `fullsweep_after` — `0` by
  default, which makes every collection a fullsweep — and hibernates whenever
  it settles idle, with an empty queue and no encode in flight. That is the
  moment it releases the commit map, and a hibernate fullsweeps the heap down
  to the live set.

  Without both, a buffer pod ratchets to its cgroup ceiling and is OOM-killed
  holding garbage. One measurement on a loaded pod: 1,892 MB of process heaps,
  a live set of 0.0 MB, and 2,394 MB freed by a single forced collection.

  ## Text encodes through DuckDB, packed columns do not (PL-57)

  An NDJSON passthrough chunk is spooled as the bytes the client sent. A rows
  chunk — `insert/4`, a batch load — is re-encoded to NDJSON first, so the two
  share a commit and take the same `COPY`. One writer, so a hot segment always
  carries the sealed table's types, `MAP(STRING, STRING)` and `VARIANT`
  included; the Explorer writer that once took rows directly could not write
  those (T-399 removed the frame path that fed it).

  A commit of packed columns is the exception. Its chunks are joined, sorted by
  the clustering key and written by `Smolquery.Segments.ColumnarWriter`, which
  takes only types whose packed form is what Parquet stores. There is nothing
  to spool, to probe or to salvage: a commit of columns lands whole or fails
  whole. The buffer never mixes the two kinds in one commit.

  ## Packed columns are answered from a log

  Where `Smolquery.BufferService.TableBuffer.CommitLog` is usable, a commit of
  packed columns is one record appended to it and one fsync. Then its callers
  are answered. The rows stay in this process as the *tail* until one
  micro-segment is written for all of them. That is due `flush_interval_ms`
  after the first one, or as soon as the tail reaches the flush thresholds, or
  when `sync/2` asks for it. A read of the manifest does ask
  (`Endpoint.settle/2`), so a row is queryable once it is acked, as before.

  A tail that is due waits for a free encoder, and takes commits meanwhile until
  it is full. Then they wait in the queue, and their callers with them. Two
  things do not wait: a commit with another schema and an append that failed both
  end the tail at once. While that holds one encode more than there are encoders,
  no commit is logged. So memory holds at most two tails more than there are
  encoders, also when no segment can be written.

  A tail that cannot be written is tried again every second. Its rows are on
  disk and acked, so there is no caller to refuse them to. While it waits it
  holds an encoder, so `sync/2` waits for it too: until it lands, a read of the
  table fails rather than answer without its rows. A file that an earlier
  attempt left under the segment's key is deleted first, since no manifest
  entry names it and a store refuses to write a key twice.

  An append that fails closes the log. The records before it are written as a
  segment at once, and the next commit opens a new log.

  A log that cannot be deleted is tried again every second, because its segment
  leaves the manifest some time after the seal, and a restart after that would
  write its rows a second time.

  Rows that a predecessor left in a log are taken over by `open/2` as tails
  still to be written, and not written there, because at boot the write pool
  starts later (`Smolquery.BufferService.Supervisor` says why). Until `open/2`
  has run, `sync/2` answers nobody.
  """

  use GenServer

  require Logger

  alias Smolquery.BufferService.HotManifest
  alias Smolquery.BufferService.Load
  alias Smolquery.BufferService.Replicator
  alias Smolquery.BufferService.Runtime
  alias Smolquery.BufferService.TableBuffer.CommitLog
  alias Smolquery.Segments.ColumnarWriter
  alias Smolquery.Segments.Id
  alias Smolquery.Segments.Segment
  alias Smolquery.Segments.Store
  alias Smolquery.Segments.Writer

  @retry_ms 1_000
  @first_try_ms 100

  defstruct [
    :buffer,
    :runtime,
    :table_ref,
    :prefix,
    :load,
    :log,
    :rows_log,
    :tail_timer,
    logs?: false,
    accepted: 0,
    queue: :queue.new(),
    encoding: %{},
    tail: [],
    tail_rows: 0,
    tail_bytes: 0,
    syncers: []
  ]

  @typedoc """
  A group commit handed over by the buffer.

  `opened_at` and `handed_off_at` are monotonic microseconds stamping when the
  accumulator took its first chunk and when it cast — the two spans of the ack
  that happen before this process sees the commit, and so the two no timer here
  could measure (T-181). Both are optional: a commit built by hand carries
  neither, and an unmeasured span is reported as 0.
  """
  @type commit :: %{
          :schema => Smolquery.Schema.t(),
          :chunks => [
            [Writer.row()]
            | {:ndjson, binary(), non_neg_integer()}
            | {:columns, ColumnarWriter.columns()}
            | {:whole, [Writer.row()] | {:ndjson, binary(), non_neg_integer()}, String.t() | nil}
          ],
          :pending => [{GenServer.from(), :new | {:duplicate, String.t()} | :flush}],
          :batch_ids => [String.t()],
          :row_count => non_neg_integer(),
          :byte_size => non_neg_integer(),
          optional(:opened_at) => integer() | nil,
          optional(:handed_off_at) => integer() | nil,
          optional(:number) => pos_integer(),
          optional(:segment_id) => String.t()
        }

  @typedoc "What the callers of a commit are answered. A logged one has no segment yet."
  @type ack :: %{segment_id: String.t() | nil, row_count: non_neg_integer()}

  @doc """
  Starts a committer linked to the calling `TableBuffer`.
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    GenServer.start_link(__MODULE__, {self(), opts},
      name: Keyword.fetch!(opts, :name),
      spawn_opt: Runtime.spawn_opt(Keyword.fetch!(opts, :runtime))
    )
  end

  @doc """
  Opens the table's manifest log, after the buffer has run recovery.

  Separate from `init/1` because recovery must run between acquiring the
  committer's name — the exclusion against a predecessor still draining —
  and opening the log it will write.

  Answers the acks of the batches that a predecessor left in the commit log, by
  batch id. `{:landed, batch_ids}` reports each once the manifest holds it.
  """
  @spec open(GenServer.server(), timeout()) :: {:ok, %{String.t() => ack()}} | {:error, term()}
  def open(committer, timeout \\ 15_000), do: GenServer.call(committer, :open, timeout)

  @doc """
  Enqueues a frozen batch. The committer replies to every pending caller
  once the batch is durable, then reports `{:commit_done, batch_ids,
  insert_count, result}` to the buffer — the count is the commit's `:new` and
  `:duplicate` callers, which the buffer's adaptive wait settles against
  its in-flight total. A commit that went to the log reports `{:logged, ack}`,
  and `{:landed, batch_ids}` follows when the manifest holds it.
  """
  @spec commit(GenServer.server(), commit()) :: :ok
  def commit(committer, commit), do: GenServer.cast(committer, {:commit, commit})

  @doc """
  Returns once the manifest holds every previously enqueued commit.
  """
  @spec sync(GenServer.server(), timeout()) :: :ok
  def sync(committer, timeout \\ :infinity), do: GenServer.call(committer, :sync, timeout)

  @doc """
  Runs `fun` with the manifest log, serialized against commits.
  """
  @spec with_log(GenServer.server(), (HotManifest.log() -> result), timeout()) :: result
        when result: var
  def with_log(committer, fun, timeout \\ :infinity),
    do: GenServer.call(committer, {:with_log, fun}, timeout)

  @doc """
  Compacts the table's manifest log, reopening the handle around the rewrite.

  This is where compaction has to happen. `HotManifest.compact/2` renames a
  fresh file over the log, so the descriptor this process holds is left
  addressing an unlinked inode — appends through it would land nowhere and be
  lost without an error. Running the rewrite here, as a call, serializes it
  against every commit and every `with_log/3` append the way the single-writer
  rule requires, and keeps the close and the reopen on either side of it.

  The handle is reopened whether or not the rewrite succeeded, because a
  committer without one cannot append at all — a failed compaction leaves the
  old log in place, and the next append must still find it.
  """
  @spec compact(GenServer.server(), timeout()) :: :ok | {:error, term()}
  def compact(committer, timeout \\ :infinity),
    do: GenServer.call(committer, :compact, timeout)

  @impl GenServer
  def init({buffer, opts}) do
    Process.flag(:trap_exit, true)

    {:ok,
     %__MODULE__{
       buffer: buffer,
       runtime: Keyword.fetch!(opts, :runtime),
       table_ref: Keyword.fetch!(opts, :table_ref),
       prefix: Keyword.fetch!(opts, :prefix),
       load: Keyword.fetch!(opts, :load),
       logs?: CommitLog.usable?(Keyword.fetch!(opts, :runtime))
     }}
  end

  @impl GenServer
  def handle_call(:open, _from, state) do
    case HotManifest.open_log(state.runtime.manifest, state.table_ref) do
      {:ok, log} ->
        {state, acks} = take_over(%{state | log: log})
        {:reply, {:ok, acks}, settle_syncers(state)}

      {:error, reason} ->
        {:reply, {:error, reason}, state}
    end
  end

  def handle_call(:sync, from, state) do
    {:noreply, settle_syncers(%{state | syncers: [{from, state.accepted} | state.syncers]})}
  end

  def handle_call({:with_log, fun}, _from, state), do: {:reply, fun.(state.log), state}

  def handle_call(:compact, _from, state) do
    HotManifest.close_log(state.log)

    compacted = HotManifest.compact(state.runtime.manifest, state.table_ref)

    case HotManifest.open_log(state.runtime.manifest, state.table_ref) do
      {:ok, log} ->
        {:reply, compacted, %{state | log: log}}

      {:error, reason} ->
        failure = {:log_reopen_failed, reason}

        {:stop, failure, {:error, failure}, %{state | log: nil}}
    end
  end

  @impl GenServer
  def handle_cast({:commit, commit}, state) do
    if buffer_exited?(state) do
      {:stop, :shutdown, state}
    else
      number = state.accepted + 1

      {:noreply, accept(%{state | accepted: number}, Map.put(commit, :number, number))}
    end
  end

  @impl GenServer
  def handle_info({ref, result}, state) when is_map_key(state.encoding, ref) do
    Process.demonitor(ref, [:flush])
    {{commit, started}, encoding} = Map.pop(state.encoding, ref)

    %{state | encoding: encoding}
    |> finish(commit, result, started)
    |> start_queued()
    |> settle_syncers()
    |> noreply()
  end

  def handle_info({:DOWN, ref, :process, _pid, reason}, state)
      when is_map_key(state.encoding, ref) do
    {{commit, started}, encoding} = Map.pop(state.encoding, ref)

    %{state | encoding: encoding}
    |> finish(commit, {:error, {:encode_crashed, reason}}, started)
    |> start_queued()
    |> settle_syncers()
    |> noreply()
  end

  def handle_info({:write_tail, id}, %__MODULE__{rows_log: %CommitLog{id: id}} = state),
    do: {:noreply, write_due_tail(%{state | tail_timer: nil})}

  def handle_info({:delete_log, id}, state) do
    delete_log(state, id)

    {:noreply, state}
  end

  def handle_info({:retry, ref}, state) when is_map_key(state.encoding, ref) do
    {{commit, _started}, encoding} = Map.pop(state.encoding, ref)

    {:noreply, retry(%{state | encoding: encoding}, commit)}
  end

  def handle_info(_message, state), do: {:noreply, state}

  @impl GenServer
  def terminate(_reason, %__MODULE__{log: nil}), do: :ok
  def terminate(_reason, state), do: HotManifest.close_log(state.log)

  defp buffer_exited?(%__MODULE__{buffer: buffer}) do
    receive do
      {:EXIT, ^buffer, _reason} -> true
    after
      0 -> false
    end
  end

  defp noreply(state) do
    if idle?(state) do
      {:noreply, state, :hibernate}
    else
      {:noreply, state}
    end
  end

  defp idle?(state), do: :queue.is_empty(state.queue) and map_size(state.encoding) == 0

  defp accept(state, commit) do
    if :queue.is_empty(state.queue) and room?(state, commit),
      do: start(state, commit),
      else: %{state | queue: :queue.in(commit, state.queue)}
  end

  defp start_queued(state) do
    state = write_due_tail(state)

    with {:value, commit} <- :queue.peek(state.queue),
         true <- room?(state, commit) do
      %{state | queue: :queue.drop(state.queue)} |> start(commit) |> start_queued()
    else
      _empty_or_no_room -> state
    end
  end

  @spec room?(%__MODULE__{}, commit()) :: boolean()
  defp room?(state, commit) do
    if logged?(state, commit),
      do: not tail_full?(state) and map_size(state.encoding) <= state.runtime.encode_concurrency,
      else: encoder_free?(state)
  end

  @spec encoder_free?(%__MODULE__{}) :: boolean()
  defp encoder_free?(state), do: map_size(state.encoding) < state.runtime.encode_concurrency

  @spec logged?(%__MODULE__{}, commit()) :: boolean()
  defp logged?(%__MODULE__{logs?: true}, %{chunks: [{:columns, _columns} | _rest]}), do: true
  defp logged?(_state, _commit), do: false

  @spec start(%__MODULE__{}, commit()) :: %__MODULE__{}
  defp start(state, commit) do
    if logged?(state, commit),
      do: state |> write_tail_of_other_schema(commit) |> log(commit) |> write_due_tail(),
      else: start_encode(state, commit)
  end

  @spec log(%__MODULE__{}, commit()) :: %__MODULE__{}
  defp log(state, commit) do
    case with_rows_log(state) do
      {:ok, state} -> append(state, commit)
      {:error, reason} -> refuse_logged(state, commit, reason)
    end
  end

  @spec append(%__MODULE__{}, commit()) :: %__MODULE__{}
  defp append(state, commit) do
    started = System.monotonic_time(:microsecond)

    case CommitLog.append(state.rows_log, commit) do
      {:ok, rows_log} ->
        %{state | rows_log: rows_log} |> into_tail(commit) |> answer_logged(commit, started)

      {:error, reason} ->
        refuse_logged(state, commit, reason)
    end
  end

  @spec with_rows_log(%__MODULE__{}) :: {:ok, %__MODULE__{}} | {:error, term()}
  defp with_rows_log(%__MODULE__{rows_log: nil} = state) do
    with {:ok, rows_log} <- CommitLog.open(state.runtime, state.table_ref) do
      timer =
        Process.send_after(self(), {:write_tail, rows_log.id}, state.runtime.flush_interval_ms)

      {:ok, %{state | rows_log: rows_log, tail_timer: timer}}
    end
  end

  defp with_rows_log(state), do: {:ok, state}

  @spec into_tail(%__MODULE__{}, commit()) :: %__MODULE__{}
  defp into_tail(state, commit) do
    Load.logged(state.load, commit.row_count)

    %{
      state
      | tail: [%{commit | pending: []} | state.tail],
        tail_rows: state.tail_rows + commit.row_count,
        tail_bytes: state.tail_bytes + commit.byte_size
    }
  end

  @spec answer_logged(%__MODULE__{}, commit(), integer()) :: %__MODULE__{}
  defp answer_logged(state, commit, started) do
    duration_us = System.monotonic_time(:microsecond) - started

    Load.drained(state.load, commit.row_count)
    Load.sample_rate(state.load, commit.row_count, duration_us)

    :telemetry.execute(
      [:smolquery, :buffer, :log_commit],
      %{rows: commit.row_count, bytes: commit.byte_size, duration_us: duration_us},
      %{result: :ok}
    )

    ack = logged_ack(commit)
    send(state.buffer, {:commit_done, commit.batch_ids, inserts(commit.pending), {:logged, ack}})
    reply_to_pending(commit.pending, {:ok, ack}, %{})

    state
  end

  @spec logged_ack(CommitLog.logged()) :: ack()
  defp logged_ack(%{row_count: count}), do: %{segment_id: nil, row_count: count}

  @spec refuse_logged(%__MODULE__{}, commit(), term()) :: %__MODULE__{}
  defp refuse_logged(state, commit, reason) do
    Load.drained(state.load, commit.row_count)

    :telemetry.execute(
      [:smolquery, :buffer, :log_commit],
      %{rows: commit.row_count, bytes: commit.byte_size, duration_us: 0},
      %{result: :error}
    )

    reply_to_pending(commit.pending, {:error, {:commit_log_failed, reason}}, %{})
    send(state.buffer, {:commit_done, commit.batch_ids, inserts(commit.pending), :error})

    write_tail(state)
  end

  @spec write_tail_of_other_schema(%__MODULE__{}, commit()) :: %__MODULE__{}
  defp write_tail_of_other_schema(%__MODULE__{tail: [%{schema: held} | _rest]} = state, commit)
       when held != commit.schema,
       do: write_tail(state)

  defp write_tail_of_other_schema(state, _commit), do: state

  @spec write_due_tail(%__MODULE__{}) :: %__MODULE__{}
  defp write_due_tail(state),
    do: if(tail_due?(state) and encoder_free?(state), do: write_tail(state), else: state)

  @spec tail_due?(%__MODULE__{}) :: boolean()
  defp tail_due?(%__MODULE__{rows_log: nil}), do: false
  defp tail_due?(%__MODULE__{tail_timer: nil}), do: true
  defp tail_due?(state), do: tail_full?(state) or tail_awaited?(state)

  @spec tail_full?(%__MODULE__{}) :: boolean()
  defp tail_full?(state) do
    state.tail_rows >= state.runtime.flush_max_rows or
      state.tail_bytes >= state.runtime.flush_max_bytes
  end

  @spec write_tail(%__MODULE__{}) :: %__MODULE__{}
  defp write_tail(%__MODULE__{rows_log: nil} = state), do: state

  defp write_tail(%__MODULE__{rows_log: rows_log, tail: tail} = state) do
    CommitLog.close(rows_log)
    if state.tail_timer, do: Process.cancel_timer(state.tail_timer)

    state = %{state | rows_log: nil, tail_timer: nil, tail: [], tail_rows: 0, tail_bytes: 0}

    case tail do
      [] ->
        delete_log(state, rows_log.id)
        state

      commits ->
        start_encode(state, commits |> Enum.reverse() |> merged(rows_log.id))
    end
  end

  @spec merged([CommitLog.logged(), ...], String.t()) :: commit()
  defp merged([first | _rest] = commits, segment_id) do
    %{
      schema: first.schema,
      chunks: Enum.flat_map(commits, & &1.chunks),
      pending: [],
      batch_ids: Enum.flat_map(commits, & &1.batch_ids),
      row_count: Enum.sum_by(commits, & &1.row_count),
      byte_size: Enum.sum_by(commits, & &1.byte_size),
      number: Map.get(first, :number, 0),
      segment_id: segment_id
    }
  end

  @spec take_over(%__MODULE__{}) :: {%__MODULE__{}, %{String.t() => ack()}}
  defp take_over(state) do
    {done, unwritten} =
      state.runtime
      |> CommitLog.leftover(state.table_ref)
      |> Enum.split_with(fn {_id, records} -> records == [] end)

    Enum.each(done, fn {id, []} -> delete_log(state, id) end)

    commits = Enum.map(unwritten, fn {segment_id, records} -> merged(records, segment_id) end)
    Enum.each(commits, &Load.logged(state.load, &1.row_count))

    acks =
      for {_id, records} <- unwritten,
          record <- records,
          batch_id <- record.batch_ids,
          into: %{},
          do: {batch_id, logged_ack(record)}

    {Enum.reduce(commits, state, &retry_in(&2, &1, @first_try_ms)), acks}
  end

  @spec delete_log(%__MODULE__{}, String.t()) :: :ok
  defp delete_log(state, id) do
    case CommitLog.delete(state.runtime, state.table_ref, id) do
      :ok ->
        :ok

      {:error, :enoent} ->
        :ok

      {:error, reason} ->
        Logger.error(
          "the commit log #{id} of #{inspect(state.table_ref)} is done and could not be " <>
            "deleted: #{inspect(reason)}. Next attempt in #{@retry_ms} ms"
        )

        _timer = Process.send_after(self(), {:delete_log, id}, @retry_ms)
        :ok
    end
  end

  # An attempt that no replica acknowledged owes them a drop of its id. This
  # attempt ships the same id again, so that drop would take the good copy.
  @spec retry(%__MODULE__{}, commit()) :: %__MODULE__{}
  defp retry(%__MODULE__{runtime: %{manifest: manifest}} = state, %{segment_id: id} = commit) do
    discard_unnamed(state, id)

    case HotManifest.settle_drop(manifest, state.table_ref, [id], state.log) do
      :ok -> start_encode(state, commit)
      {:error, _reason} -> retry_in(state, commit, @retry_ms)
    end
  end

  @spec discard_unnamed(%__MODULE__{}, String.t()) :: :ok | {:error, term()}
  defp discard_unnamed(state, segment_id) do
    with {:ok, key} <- Store.key(state.prefix, segment_id),
         do: Store.delete(state.runtime.store, key)
  end

  @spec retry_in(%__MODULE__{}, commit(), pos_integer()) :: %__MODULE__{}
  defp retry_in(state, commit, wait_ms) do
    ref = make_ref()
    Process.send_after(self(), {:retry, ref}, wait_ms)

    %{state | encoding: Map.put(state.encoding, ref, {commit, 0})}
  end

  defp start_encode(state, commit) do
    started = System.monotonic_time(:microsecond)
    runtime = state.runtime
    prefix = state.prefix

    task = Task.async(fn -> encode(runtime, prefix, commit) end)

    %{state | encoding: Map.put(state.encoding, task.ref, {commit, started})}
  end

  @spec encode(Runtime.t(), String.t(), commit()) :: {:ok, Segment.t()} | {:error, term()}
  defp encode(runtime, prefix, %{chunks: [{:columns, _columns} | _rest]} = commit),
    do: encode_columns(runtime, prefix, commit)

  defp encode(runtime, prefix, commit), do: encode_ndjson(runtime, prefix, commit)

  @spec encode_columns(Runtime.t(), String.t(), commit()) ::
          {:ok, Segment.t()} | {:error, term()}
  defp encode_columns(runtime, prefix, commit) do
    id = Map.get_lazy(commit, :segment_id, &Id.generate/0)

    commit.chunks
    |> Enum.map(fn {:columns, columns} -> columns end)
    |> ColumnarWriter.sorted(commit.schema)
    |> ColumnarWriter.write(commit.schema,
      store: runtime.store,
      prefix: prefix,
      id: id,
      engine: Runtime.engine_for(runtime, id)
    )
  end

  # The bytes reach disk here rather than at the API, because the API no longer
  # knows which node owns the table — #108's partitions send most batches to a
  # peer, and a path on the sender's disk means nothing to the owner. Spooling on
  # the owner is what makes the unparsed body survive the hop.
  #
  # The segment id is minted before the write so the pool can be selected on it,
  # spreading a table's concurrent encodes across DuckDB instances instead of
  # queueing them all on one ADBC connection.
  defp encode_ndjson(runtime, prefix, commit) do
    id = Id.generate()
    engine = Runtime.engine_for(runtime, id)

    case spool(runtime, id, commit.chunks) do
      {:ok, paths} -> write_spooled(runtime, prefix, commit, id, engine, paths)
      {:error, _reason} = error -> error
    end
  end

  defp write_spooled(runtime, prefix, commit, id, engine, paths) do
    with :ok <- whole_bodies_complete(engine, commit, paths),
         {:ok, segment} <- write_ndjson(runtime, prefix, commit, id, engine, paths) do
      {:ok, segment}
    else
      :incomplete ->
        salvage(runtime, prefix, commit, id, engine, paths)

      {:error, {:put_failed, _key, {:ndjson_copy_failed, _message}}} ->
        salvage(runtime, prefix, commit, id, engine, paths)

      {:error, _store_or_engine} = error ->
        error
    end
  after
    Enum.each(paths, &discard/1)
  end

  # A `COPY` writes a NULL into a column that must not hold one without
  # complaint, so a whole-request body missing a required value would land
  # whole. Its caller was promised all or nothing, by the schema as well as by
  # the flush (T-474), so such a body is probed before the write and sent
  # through the salvage, where the row validator names the rows. Only
  # whole-request NDJSON bodies pay for the probe.
  defp whole_bodies_complete(engine, commit, paths) do
    commit.chunks
    |> Enum.zip(paths)
    |> Enum.reduce_while(:ok, fn
      {{:whole, {:ndjson, _body, _count}, _batch_id}, path}, :ok ->
        case Writer.ndjson_problem(engine, path, commit.schema, required: true) do
          {:refused, _message} -> {:halt, :incomplete}
          _ok_or_engine_failure -> {:cont, :ok}
        end

      _other_chunk, :ok ->
        {:cont, :ok}
    end)
  end

  defp chunk_problem({:whole, {:ndjson, _body, _count}, _batch_id}, engine, path, schema),
    do: Writer.ndjson_problem(engine, path, schema, required: true)

  defp chunk_problem(_chunk, engine, path, schema),
    do: Writer.ndjson_problem(engine, path, schema)

  defp write_ndjson(runtime, prefix, commit, id, engine, paths) do
    Writer.write({:ndjson, paths}, commit.schema,
      store: runtime.store,
      prefix: prefix,
      id: id,
      engine: engine,
      compression: runtime.compression
    )
  end

  # A group commit merges several callers' bodies, so one unparseable value would
  # otherwise fail every caller that shared the commit — including the ones whose
  # rows were fine. Worse, the failure is deterministic, so a client retrying a bad
  # batch would keep poisoning its neighbours.
  #
  # Only reached when the whole-commit COPY already failed on the bytes — a store
  # that refused the file (`:enospc`) is the caller's answer as it is, since no
  # body caused it — so the cost is paid by the batch that caused it. Each body
  # is checked on its own, the good ones commit
  # together, and a bad one is decoded through the per-row validator so its caller
  # gets the same `insertErrors` the JSON route would have given it. Rows that are
  # valid inside a bad body are re-spooled and committed too — rejecting a whole
  # request for one row is what this path is fixing.
  defp salvage(runtime, prefix, commit, id, engine, paths) do
    problems =
      commit.chunks
      |> Enum.zip(paths)
      |> Enum.with_index()
      |> Enum.map(fn {{chunk, path}, index} ->
        {path, index, chunk_problem(chunk, engine, path, commit.schema)}
      end)

    with :ok <- engine_alive(problems),
         {good, bad} = Enum.split_with(problems, &match?({_path, _index, :ok}, &1)),
         false <- bad == [],
         {:ok, recovered} <- recover_all(runtime, commit, id, engine, bad) do
      salvaged =
        Enum.map(good, fn {path, _index, :ok} -> path end) ++
          Enum.flat_map(recovered, & &1.paths)

      rewrite(
        runtime,
        prefix,
        commit,
        id,
        engine,
        salvaged,
        Map.new(recovered, &{&1.index, &1.errors})
      )
    else
      true -> {:error, :ndjson_commit_failed}
      {:error, _reason} = error -> error
    end
  after
    Enum.each(Path.wildcard(Path.join(runtime.spool_dir, "#{id}-*-valid.ndjson")), &discard/1)
  end

  # Nothing left to write means every body in the commit was bad, so the callers
  # are answered from their errors alone and no segment is made durable.
  defp rewrite(_runtime, _prefix, _commit, _id, _engine, [], rejected), do: {:rejected, rejected}

  defp rewrite(runtime, prefix, commit, id, engine, keep, rejected) do
    case write_ndjson(runtime, prefix, commit, id, engine, keep) do
      {:ok, segment} -> {:ok, segment, rejected}
      {:error, _reason} -> {:rejected, rejected}
    end
  end

  # The bad body, split: which rows the schema rejects, and the ones it takes.
  #
  # The validator is injected rather than called by name. Row validation belongs
  # to the ingest edge, and `buffer_service -> ingest_service` is forbidden — the
  # buffer has to stay deployable without it. `:row_validator` is configured the
  # way `:seal_consumer` already is, so the errors a caller sees here are the
  # errors the JSON route would have given it, without the dependency.
  defp engine_alive(problems) do
    case Enum.find(problems, &match?({_path, _index, {:error, _reason}}, &1)) do
      nil -> :ok
      {_path, _index, {:error, reason}} -> {:error, {:salvage_failed, reason}}
    end
  end

  defp recover_all(runtime, commit, id, engine, bad) do
    Enum.reduce_while(bad, {:ok, []}, fn {path, index, _problem}, {:ok, acc} ->
      case recover(runtime, commit, id, engine, {path, index}) do
        {:ok, recovered} -> {:cont, {:ok, [recovered | acc]}}
        {:error, _reason} = error -> {:halt, error}
      end
    end)
  end

  defp recover(runtime, commit, id, engine, {path, index}) do
    {valid, errors} =
      path
      |> File.read!()
      |> String.split("\n", trim: true)
      |> Enum.map(fn line ->
        case JSON.decode(line) do
          {:ok, row} -> row
          {:error, _reason} -> line
        end
      end)
      |> then(&validate_rows(runtime, commit.schema, &1))

    probe = Path.join(runtime.spool_dir, "#{id}-#{index}-probe.ndjson")
    bisected = refused_by_duckdb(engine, commit.schema, probe, indexed_valid(valid, errors))
    discard(probe)

    with {:ok, kept, refused} <- bisected do
      refusals = Enum.sort_by(errors ++ refused, & &1.index)
      chunk = Enum.at(commit.chunks, index)

      {:ok,
       %{
         index: index,
         errors: refusal(chunk, refusals),
         paths: respool(runtime, id, index, kept(chunk, refusals, kept))
       }}
    end
  end

  defp kept({:whole, _payload, _batch_id}, [_refused | _rest], _kept), do: []
  defp kept(_chunk, _refusals, kept), do: kept

  defp refusal({:whole, _payload, batch_id}, [_refused | _rest] = refusals),
    do: {:whole, batch_id, refusals}

  defp refusal(_chunk, refusals), do: refusals

  # The validator is the fast pre-check; DuckDB is the authority. A row the
  # validator takes and DuckDB refuses — an INT64 past 2^63, a NUMERIC past its
  # precision (T-397) — would otherwise fail the rewrite too, and with it every
  # body that shares the commit. Bisecting through DuckDB names exactly the rows
  # it refuses, with its own message, in O(refused × log n) probes.
  defp refused_by_duckdb(_engine, _schema, _probe, []), do: {:ok, [], []}

  defp refused_by_duckdb(engine, schema, probe, indexed) do
    File.write!(probe, ndjson_iodata(Enum.map(indexed, &elem(&1, 1))), [:raw])

    case {Writer.ndjson_problem(engine, probe, schema), indexed} do
      {:ok, _rows} ->
        {:ok, Enum.map(indexed, &elem(&1, 1)), []}

      {{:refused, message}, [{index, _row}]} ->
        {:ok, [],
         [%{index: index, errors: [%{message: "the flush refused the row: " <> message}]}]}

      {{:refused, _message}, _rows} ->
        {left, right} = Enum.split(indexed, div(length(indexed), 2))

        with {:ok, left_kept, left_refused} <- refused_by_duckdb(engine, schema, probe, left),
             {:ok, right_kept, right_refused} <- refused_by_duckdb(engine, schema, probe, right) do
          {:ok, left_kept ++ right_kept, left_refused ++ right_refused}
        end

      {{:error, reason}, _rows} ->
        {:error, {:salvage_failed, reason}}
    end
  end

  defp indexed_valid(valid, errors) do
    rejected = MapSet.new(errors, & &1.index)

    0..(length(valid) + length(errors) - 1)//1
    |> Enum.reject(&MapSet.member?(rejected, &1))
    |> Enum.zip(valid)
  end

  # No validator configured means no way to attribute rows to a caller, so the
  # body is rejected whole rather than guessed at.
  defp validate_rows(%{row_validator: {module, function}}, schema, rows),
    do: apply(module, function, [schema, rows])

  defp validate_rows(_runtime, _schema, rows),
    do:
      {[],
       Enum.map(Enum.with_index(rows), fn {_row, index} ->
         %{index: index, errors: [%{message: "no row validator configured"}]}
       end)}

  defp respool(_runtime, _id, _index, []), do: []

  defp respool(runtime, id, index, rows) do
    path = Path.join(runtime.spool_dir, "#{id}-#{index}-valid.ndjson")

    File.write!(path, ndjson_iodata(rows), [:raw])

    [path]
  end

  defp ndjson_iodata(rows), do: Enum.map(rows, &[JSON.encode_to_iodata!(&1), "\n"])

  defp discard(path), do: :file.delete(path, [:raw])

  defp spool(runtime, id, chunks) do
    File.mkdir_p!(runtime.spool_dir)

    paths =
      chunks
      |> Enum.with_index()
      |> Enum.map(fn {chunk, index} ->
        path = Path.join(runtime.spool_dir, "#{id}-#{index}.ndjson")
        File.write!(path, chunk_bytes(chunk), [:raw])
        path
      end)

    {:ok, paths}
  rescue
    error in [ArgumentError, ErlangError, Protocol.UndefinedError] ->
      Enum.each(Path.wildcard(Path.join(runtime.spool_dir, "#{id}-*.ndjson")), &discard/1)
      {:error, {:invalid_rows, Exception.message(error)}}
  end

  defp chunk_bytes({:whole, payload, _batch_id}), do: chunk_bytes(payload)
  defp chunk_bytes({:ndjson, body, _count}), do: body
  defp chunk_bytes(rows) when is_list(rows), do: ndjson_iodata(rows)

  defp finish(state, commit, encoded, started) do
    encoded_at = System.monotonic_time(:microsecond)

    {encoded, rejected} = split_rejected(encoded)

    {result, added_at} =
      commit_durably(
        state,
        %{commit | batch_ids: spent(commit.batch_ids, rejected)},
        encoded,
        encoded_at
      )

    done_at = System.monotonic_time(:microsecond)
    duration_us = done_at - started

    :telemetry.execute(
      [:smolquery, :buffer, :commit],
      %{
        rows: commit.row_count,
        bytes: commit.byte_size,
        duration_us: duration_us,
        accumulate_us: span(commit[:opened_at], commit[:handed_off_at]),
        queue_us: span(commit[:handed_off_at], started),
        encode_us: encoded_at - started,
        manifest_us: added_at - encoded_at,
        replicate_us: done_at - added_at,
        scanned_columns: scanned_columns(encoded)
      },
      %{
        result: if(match?({:ok, _ack}, result), do: :ok, else: :error),
        table_ref: state.table_ref
      }
    )

    settle(state, commit, result, rejected, duration_us)
  end

  @spec settle(%__MODULE__{}, commit(), term(), map(), integer()) :: %__MODULE__{}
  defp settle(state, %{segment_id: id} = commit, {:ok, _ack}, _rejected, _duration_us) do
    delete_log(state, id)
    Load.landed(state.load, commit.row_count)
    send(state.buffer, {:landed, commit.batch_ids})

    state
  end

  defp settle(state, %{segment_id: _id} = commit, {:error, reason}, _rejected, _duration_us) do
    Logger.error(
      "writing logged rows of #{inspect(state.table_ref)} as a segment failed: " <>
        "#{inspect(reason)}. They stay in the commit log, next attempt in #{@retry_ms} ms"
    )

    retry_in(state, commit, @retry_ms)
  end

  defp settle(state, commit, result, rejected, duration_us) do
    committed? = match?({:ok, _ack}, result)

    Load.drained(state.load, commit.row_count)
    if committed?, do: Load.sample_rate(state.load, commit.row_count, duration_us)

    reply_to_pending(commit.pending, result, rejected)

    send(
      state.buffer,
      {:commit_done, commit.batch_ids, inserts(commit.pending),
       if(committed?, do: :ok, else: :error)}
    )

    state
  end

  defp scanned_columns({:ok, %Segment{scanned_columns: scanned}}), do: scanned
  defp scanned_columns(_encoded), do: 0

  defp inserts(pending), do: Enum.count(pending, fn {_from, kind} -> kind != :flush end)

  defp spent(batch_ids, rejected) do
    unspent = for {_index, {:whole, batch_id, _errors}} <- rejected, batch_id != nil, do: batch_id

    batch_ids -- unspent
  end

  # Split so the manifest append and the replication round can be timed apart:
  # they are the two serialized steps, and T-181 exists because the encode —
  # the one step that already runs in parallel — turned out to be 5% of the ack.
  defp commit_durably(state, commit, {:ok, segment}, _encoded_at) do
    case populated(state, segment) do
      {:ok, :rows} ->
        added = add(state, segment, commit.batch_ids)
        added_at = System.monotonic_time(:microsecond)

        result =
          with {:ok, entry} <- added,
               :ok <- replicate(state, segment, entry) do
            {:ok, %{segment_id: entry.id, row_count: entry.row_count}}
          end

        {result, added_at}

      {:ok, :empty} ->
        {{:ok, %{segment_id: nil, row_count: 0}}, System.monotonic_time(:microsecond)}
    end
  end

  defp commit_durably(_state, _commit, {:error, _reason} = error, encoded_at),
    do: {error, encoded_at}

  # Nothing survived the salvage, so there is no segment to make durable and the
  # rejected callers are answered from their own errors alone.
  defp commit_durably(_state, _commit, {:rejected, _rejected} = rejected, encoded_at),
    do: {rejected, encoded_at}

  # A body that carries no row still produces a valid Parquet file, and taking it
  # the rest of the way costs a manifest append, an fsync, a replication round,
  # and a permanent entry whose bounds are all `nil` — one the pruner can never
  # exclude, so every query over the table reads it forever. The spooled NDJSON
  # route makes this reachable from outside: a whitespace-only body counts as
  # lines at the edge, which is what admits it, and nothing before here parses
  # enough to know better. So the segment is dropped instead of recorded, and the
  # caller is told the truth: zero rows, no segment.
  defp populated(_state, %Segment{row_count: count}) when count > 0, do: {:ok, :rows}

  defp populated(state, %Segment{} = segment) do
    case Store.delete(state.runtime.store, segment.key) do
      :ok ->
        {:ok, :empty}

      {:error, reason} ->
        # The file is unreferenced either way — no manifest entry names it — so
        # `HotManifest.recover/2` deletes it as an orphan at the next recovery
        # of this table. Losing the disk until then is not worth failing a
        # request that asked for nothing.
        Logger.warning("could not delete an empty segment #{segment.key}: #{inspect(reason)}")

        {:ok, :empty}
    end
  end

  # A commit built before this instrumentation shipped, or one a test hands over
  # by hand, carries no stamps; an unmeasured span is 0 rather than a crash.
  defp span(nil, _to), do: 0
  defp span(_from, nil), do: 0
  defp span(from, to), do: to - from

  defp settle_syncers(%__MODULE__{log: nil} = state), do: state
  defp settle_syncers(%__MODULE__{syncers: []} = state), do: state

  defp settle_syncers(state) do
    state = write_due_tail(state)
    oldest = oldest_unsettled(state)

    {settled, waiting} = Enum.split_with(state.syncers, fn {_from, upto} -> upto < oldest end)
    Enum.each(settled, fn {from, _upto} -> GenServer.reply(from, :ok) end)

    %{state | syncers: waiting}
  end

  @spec tail_awaited?(%__MODULE__{}) :: boolean()
  defp tail_awaited?(%__MODULE__{tail: []}), do: false

  defp tail_awaited?(%__MODULE__{tail: tail, syncers: syncers}) do
    first = List.last(tail).number

    Enum.any?(syncers, fn {_from, upto} -> upto >= first end)
  end

  @spec oldest_unsettled(%__MODULE__{}) :: pos_integer()
  defp oldest_unsettled(state) do
    encoding = Enum.map(state.encoding, fn {_ref, {commit, _started}} -> commit.number end)
    tail = state.tail |> Enum.take(-1) |> Enum.map(& &1.number)

    queued =
      case :queue.peek(state.queue) do
        {:value, commit} -> [commit.number]
        :empty -> []
      end

    Enum.min(encoding ++ tail ++ queued, fn -> state.accepted + 1 end)
  end

  # The salvage path answers some callers differently from the rest of their
  # commit, so replies are indexed rather than broadcast. Only `:new` entries
  # carry a chunk — `:duplicate` and `:flush` join a commit without adding one —
  # so the index that identifies a rejected body counts `:new` entries alone,
  # which is the order the buffer spooled them in.
  defp reply_to_pending(pending, result, rejected) when map_size(rejected) == 0 do
    Enum.each(pending, fn {from, kind} -> GenServer.reply(from, reply_for(kind, result)) end)
  end

  defp reply_to_pending(pending, result, rejected) do
    pending
    |> Enum.reduce(0, fn {from, kind}, index ->
      case {kind, Map.fetch(rejected, index)} do
        {:new, {:ok, errors}} ->
          GenServer.reply(from, rejected_reply(result, errors))
          index + 1

        {:new, :error} ->
          GenServer.reply(from, reply_for(kind, result))
          index + 1

        _not_a_chunk ->
          GenServer.reply(from, joined_reply(kind, result, rejected))
          index
      end
    end)
    |> then(fn _index -> :ok end)
  end

  # A caller whose body held bad rows is answered the way the JSON route answers
  # one: partial failure is a result, not an error. Its valid rows are in the
  # segment that just committed, so the ack is real; `errors` names the rows the
  # schema refused, at their index in that caller's body.
  defp rejected_reply({:ok, _ack}, {:whole, _batch_id, errors}), do: {:invalid, errors}
  defp rejected_reply({:rejected, _rejected}, {:whole, _batch_id, errors}), do: {:invalid, errors}
  defp rejected_reply({:ok, ack}, errors), do: {:ok, ack, errors}
  defp rejected_reply({:rejected, _rejected}, errors), do: {:invalid, errors}
  defp rejected_reply(error, _errors), do: error

  defp joined_reply({:duplicate, batch_id} = kind, result, rejected) do
    case Enum.find_value(rejected, fn {_index, refusal} -> whole_errors(refusal, batch_id) end) do
      nil -> reply_for(kind, result)
      errors -> {:duplicate_invalid, errors}
    end
  end

  defp joined_reply(kind, result, _rejected), do: reply_for(kind, result)

  defp whole_errors({:whole, batch_id, errors}, batch_id), do: errors
  defp whole_errors(_refusal, _batch_id), do: nil

  defp split_rejected({:ok, segment, rejected}), do: {{:ok, segment}, rejected}
  defp split_rejected({:rejected, rejected}), do: {{:rejected, rejected}, rejected}
  defp split_rejected(encoded), do: {encoded, %{}}

  # `{:rejected, rejected}` is this module's internal shape for a salvage whose
  # rewrite made nothing durable. Callers named in the map get `{:invalid, errors}`
  # via `rejected_reply/2`; everyone else's rows were lost with the commit, and no
  # caller speaks the internal shape, so they are answered with the commit error.
  defp reply_for(kind, {:rejected, _rejected}),
    do: reply_for(kind, {:error, :ndjson_commit_failed})

  defp reply_for(:new, result), do: result
  defp reply_for({:duplicate, _batch_id}, {:ok, ack}), do: {:duplicate, ack}
  defp reply_for({:duplicate, _batch_id}, error), do: error
  defp reply_for(:flush, {:ok, _ack}), do: :ok
  defp reply_for(:flush, error), do: error

  defp add(state, segment, batch_ids) do
    case HotManifest.add(state.runtime.manifest, state.table_ref, segment, state.log, batch_ids) do
      {:ok, entry} ->
        {:ok, entry}

      {:error, reason} ->
        Store.delete(state.runtime.store, segment.key)

        {:error, reason}
    end
  end

  defp replicate(state, segment, entry) do
    commit = %{
      name: state.runtime.name,
      table_ref: state.table_ref,
      store: state.runtime.store,
      segment: segment,
      entry: entry
    }

    case Replicator.commit(state.runtime.replicator, commit) do
      :ok ->
        :ok

      {:error, reason} ->
        compensate(state, entry, reason)
    end
  end

  # The owed record lands before the local drop, so a crash between the two
  # leaves the entry intact everywhere (an unreplied write) rather than a
  # replica-only zombie the drop can no longer reach (F-2, tla/FINDINGS.md).
  defp compensate(state, entry, reason) do
    owe_replica_drop(state, entry)

    case HotManifest.drop(state.runtime.manifest, state.table_ref, [entry.id], state.log) do
      :ok ->
        :ok

      {:error, drop_reason} ->
        Logger.warning(
          "compensating drop for #{inspect(state.table_ref)} failed: #{inspect(drop_reason)}"
        )
    end

    {:error, reason}
  end

  defp owe_replica_drop(state, entry) do
    case HotManifest.owe_drop(state.runtime.manifest, state.table_ref, [entry.id], state.log) do
      :ok ->
        :ok

      {:error, owe_reason} ->
        Logger.warning(
          "recording the owed replica drop for #{inspect(state.table_ref)} failed: " <>
            "#{inspect(owe_reason)} — a replica copy of #{entry.id} may outlive this " <>
            "compensation"
        )
    end
  end
end
