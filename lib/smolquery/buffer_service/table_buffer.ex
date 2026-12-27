defmodule Smolquery.BufferService.TableBuffer do
  @moduledoc """
  One table's group commit — where an insert becomes durable.

  This process is the serialization point for a table's writes, and that is a
  feature rather than a bottleneck: group commit needs a single accumulator, and
  the buffer service's ownership ring exists to give each table exactly one.

  ## The ack is withheld until the rows are durable

  `write/4` is a `GenServer.call` whose reply is deliberately *not* sent from
  `handle_call`. Callers accumulate in a pending list while their rows sit in
  memory, and every one of them is answered together, after the segment is in the
  store, its entry is fsynced into the manifest, and the runtime's
  `Smolquery.BufferService.Replicator` reports the commit durable to its own
  standard — one replication round per flush, amortized exactly the way the
  fsync is. Nothing here can reply early, because the reply is not in the code
  path that accepts the batch. Packed columns are durable sooner, in a log on the
  disk of this node, and are answered then (see below).

  A flush that fails answers every waiting caller with the error and discards the
  rows. That is the honest outcome: those rows were never acked, so the client is
  entitled to retry, and keeping them would write them twice. A segment that made
  it to the store before the manifest append failed is deleted on the spot, and
  recovery would have deleted it anyway. A commit the replicator refused is
  compensated the same way — entry dropped, bytes deleted, batch ids forgotten —
  so a retry commits fresh instead of deduping into an ack the replicator never
  granted. A follower that durably applied the copy before the refusal may hold
  an orphan until the compensating drop reaches it (T-104's reaper family).

  ## Flushing is pipelined

  This process only accumulates; a flush freezes the accumulator and hands it
  to a linked `Smolquery.BufferService.TableBuffer.Committer`, which owns the
  encode, the manifest log, and the replication round, and answers the
  waiting callers itself. Accumulation continues while a commit is in
  flight, so a table's throughput is no longer one inline encode per cycle —
  `bench/results/otel_logs.md` is the benchmark that said otherwise (one
  table at 39k rows/s under a node that does 57k). Every flush trigger —
  the interval, the size thresholds, a schema change, a drain — hands off
  immediately, so under load the committer runs a FIFO of
  `flush_max_bytes`-sized commits back to back while the accumulator keeps
  filling. The admission bounds measure the accumulator, exactly as they
  did when flushing was inline; what used to wait uncounted in this
  process's mailbox now waits in the committer's queue, the same rows one
  hop later.

  ## The wait is adaptive

  An accumulation window that opens with fewer than `commit_siblings` inserts
  already in flight closes after `flush_idle_interval_ms` rather than
  `flush_interval_ms` — Postgres's `commit_delay`/`commit_siblings`, at the
  file level (T-202). The interval only buys batching when other writers are
  active: at one writer the wait is pure ack latency, and it was most of the
  benchmark's low-VU ack. In flight means handed off and not yet settled —
  callers whose rows are committing now, the writers who come back the moment
  they are acked. Callers are counted rather than commits, because one queued
  commit can hold a hundred of them.

  The idle window is a few milliseconds rather than zero so a burst's
  simultaneous first inserts still coalesce into one commit. The choice is
  made when the window's first chunk arms the timer, and re-made every time
  a commit settles: a window armed long re-arms with the idle interval the
  moment `in_flight_inserts` falls below the threshold (T-285). Without the
  re-arm, a mid-range load — enough writers to open every window long, too
  few to fill `flush_max_bytes` quickly — waited out the byte cap on every
  commit, and the ack floor became `flush_max_bytes` over the arrival rate.
  Shortening is one-directional: a window armed short stays short. Real
  concurrency keeps today's behavior — the window opens above the threshold,
  commits settle with the count still above it, and the interval and byte
  caps rule unchanged.

  ## Packed columns wait only for callers just answered

  For packed columns (`Smolquery.Segments.ColumnarWriter`) neither interval is
  waited out when everyone is already here. A writer that waits for its answer
  comes back after the commit that carried it, so when a commit settles, the
  callers to expect are the ones it answered and the ones that arrived meanwhile.
  Once that many are pending and nothing is in flight, the window closes at once:
  nobody is left to wait for. This needs no setting for the number of writers. A
  writer that leaves costs one idle window, after which one caller fewer is
  expected. `commit_siblings: 0` turns this off with the rest of the adaptive
  wait. Text keeps its window: among writers that pause between two inserts, as
  many callers can be here as were answered and yet be others, and closing for
  them made more and smaller commits.

  Where a commit log applies (`Smolquery.BufferService.TableBuffer.CommitLog`),
  a commit of packed columns is one write and one fsync. It starts as soon as
  the one before it is done and the callers to expect are back, as above, but
  the wait for them ends `flush_idle_interval_ms` after that commit. So a table
  that was quiet for longer commits an insert at once. Without the wait, the
  callers of a busy table split into two groups that take turns, and each pays
  for the fsync of the other. The rows reach a micro-segment later, many
  commits at a time, and `{:landed, batch_ids}` from the committer says when.
  Until then this process keeps the acks of their batches, so a batch sent again
  is answered at once, also while no segment can be written.

  The meter of `Smolquery.BufferService.Load` tells readers of the manifest to
  wait for logged rows, and they wait in the committer, so it is published once
  that runs. Until recovery is over it counts one row that `init/1` takes back,
  because the manifest may lack rows that a predecessor left in the log.

  The read of the catalog's schema version is most of what such a commit would
  cost. So for packed columns that go to the log one answer counts for a
  second, unless a schema change of the table is announced before
  (`Smolquery.Lifecycle`), as every change through this cluster is. Only a
  change made in the catalog behind the cluster's back can go unseen, and for
  no longer than that second. Text keeps the exact check on every commit.

  ## Backpressure is immediate

  A batch that would push the accumulator past `max_buffered_rows` or
  `max_buffered_bytes` is refused with `{:error, :buffer_full}` rather than
  queued, for the ingest edge to turn into a 429. The byte bound is measured on
  the in-memory term, not the encoded Parquet, because what it protects is this
  node's heap.

  ## Schema changes flush rather than fail

  A batch whose schema differs from the one accumulating forces a flush and starts
  a fresh accumulator. One segment always has one schema, and additive evolution
  therefore works at the file level for free — `read_parquet(union_by_name = true)`
  handles the read side. An NDJSON passthrough body and a rows batch share a
  commit: the committer re-encodes rows to NDJSON, so both take the same `COPY`.
  Packed columns take another writer, so they never share a commit with text:
  a batch of the other kind flushes the accumulator, as another schema does.

  ## Sealing is signalled against a frozen set

  Crossing a seal threshold does not signal the tail as it stands; it first freezes
  that tail into a claim in the manifest log, and signals the claim. Everything
  written afterwards accumulates for the *next* claim, and while a claim is
  outstanding the re-signal repeats it verbatim. A sealer therefore merges the same
  ids no matter how many times it is told, or which side of the handoff crashed —
  see `Smolquery.BufferService.HotManifest` for why that is what makes sealing
  exactly-once.

  The claim also names its output, derived from its inputs, so a table's sealed
  segment has a stable identity before any bytes exist. One key per claim, and
  the claim takes the oldest unsealed entries up to two valves: a byte valve
  of `claim_valve_factor` × `seal_max_bytes`, and a count valve of
  `claim_valve_factor` × `seal_max_files` (T-288). The byte valve bounds how large one sealed segment can get and how
  many bytes the merge stages in its temp table — engine memory and spill are
  finite, and a claim past them would fail the same way on every retry. The
  count valve bounds what the byte valve cannot see: per-input footer round
  trips are the merge's real cost over `httpfs`, so an outage's backlog of
  thousands of tiny micro-segments froze an hours-long merge into one claim
  the byte valve never noticed — and a frozen claim retries the same
  oversized merge forever. The pre-chunking claim cap (T-244) bounded this
  by construction; the count valve restores that bound at freeze time, where
  claim size is decided. A backlog past either valve retires in valve-sized
  claims, oldest first. The remainder still crosses `seal_max_bytes` or
  `seal_max_files`, so the next maintenance tick claims it as soon as this
  claim retires — a table under sustained ingest self-corrects (T-246).
  The valves also reach *backwards*, to a live claim frozen before they
  existed (T-294): a claim over the current valves is released whole,
  replicated like any mutation, and the ids return to pending, where the
  very next claim re-freezes the oldest valve-sized batch under a new key.
  A diverged follower answering `:claim_mismatch` heals inside the
  replication itself — see
  `Smolquery.BufferService.Replicator.SegmentShipping` (T-297). A release
  that still cannot replicate re-signals the oversized claim and retries
  the release once per `seal_retry_ms`, counting consecutive failures: the
  count feeds `[:smolquery, :buffer, :release_failure]` and the log
  escalates to error at five, because a release failing identically
  forever is a stalled seal pipeline, not a retry loop (T-293).
  An attempt already running for a released claim
  is refused at three gates on the storage side — see
  `Smolquery.StorageService.Handoff.Seal`.
  Within a claim, calls are bounded too: `Smolquery.StorageService.Merge`
  reads inputs in chunks of `merge_inputs_per_call`, so no call carries an
  unbounded `read_parquet` list.

  ## Recovery, and what a crash costs

  On start the buffer recovers its table's manifest, which re-adopts the segments
  it had acked and deletes any that were never acknowledged; the committer then
  opens the table's manifest log and holds it for its lifetime — reopening the
  file around every append costs more than the append itself. The committer's
  registered name is the exclusion that makes this safe across restarts: a new
  buffer waits for its predecessor's committer to release the log before
  recovering. A graceful shutdown flushes the accumulator and syncs the
  committer first, so a rolling restart loses nothing. A `:kill` loses only
  rows that had not yet been acked — which no caller was told about; the
  committer drops any batches still queued behind the crash rather than
  committing them to callers who already saw it fail.

  Logged rows are on disk, so neither a shutdown nor a crash has to write them.
  A shutdown waits for its callers' answers and no longer, since the write pool
  is already gone when a node stops, and the next start takes the rows over.

  A crash never re-runs the commit from `terminate/2`. The pre-crash state may
  already be half committed — the log record fsynced, the ETS insert not yet done
  — and committing it again would write the batch twice with no client retry
  involved. Only a shutdown-class exit flushes the tail.

  ## The heap goes back down (T-330)

  This process accumulates a payload per write and holds it until the handoff,
  so its heap grows to the largest batch it has ever taken. That heap does not
  shrink on its own. The garbage lands on the old heap, and only a fullsweep
  collects an old heap, so under OTP's default `fullsweep_after` of 65,535 a
  long-lived buffer never fullsweeps in practice. A loaded pod measured
  1,892 MB of process heaps against a live set of 0.0 MB, and the tier was
  OOM-killed holding that garbage rather than needing the memory.

  Two things keep the heap down. This process and its committer start under
  `Smolquery.BufferService.Runtime`'s `fullsweep_after`, `0` by default, so
  every collection is a fullsweep and no garbage survives one. And the
  maintenance tick hibernates the process when it is fully idle — no chunks,
  no pending callers, nothing in flight, no armed timer — because
  `fullsweep_after` decides what a collection does, not that one happens, and
  a buffer that takes a burst and then goes quiet would otherwise sit at its
  high-water mark. The tick is `maintenance_interval_ms`, so a table
  hibernates at most once per tick rather than once per message.
  """

  use GenServer

  require Logger

  alias Smolquery.BufferService.Drain
  alias Smolquery.BufferService.HotManifest
  alias Smolquery.BufferService.HotManifest.Entry
  alias Smolquery.BufferService.Load
  alias Smolquery.BufferService.Replicator
  alias Smolquery.BufferService.RingEpoch
  alias Smolquery.BufferService.Runtime
  alias Smolquery.BufferService.SealConsumer
  alias Smolquery.BufferService.TableBuffer.CommitLog
  alias Smolquery.BufferService.TableBuffer.Committer
  alias Smolquery.Catalog
  alias Smolquery.Lifecycle
  alias Smolquery.Partitions
  alias Smolquery.Schema
  alias Smolquery.Segments.ColumnarWriter
  alias Smolquery.Segments.Id
  alias Smolquery.Segments.Store
  alias Smolquery.Segments.Writer

  @release_stuck_after 5
  @claim_backoff_base_ms 250
  @claim_stuck_after 5
  @verified_ms 1_000

  defstruct [
    :runtime,
    :table_ref,
    :prefix,
    :committer,
    :schema,
    :timer,
    :signaled_at,
    :oversized,
    :load,
    :opened_at,
    :verified_at,
    :settled_at,
    logs?: false,
    chunks: [],
    pending: [],
    batch_ids: [],
    row_count: 0,
    byte_size: 0,
    in_flight: 0,
    in_flight_inserts: 0,
    expected_inserts: 0,
    in_flight_ids: MapSet.new(),
    logged_acks: %{},
    release_failures: 0,
    claim_backoff: nil,
    verified: nil
  ]

  # `segment_id` is `nil` for a commit that produced no rows: the flush deletes
  # that segment rather than naming it in the manifest, so there is no id to
  # report and a `row_count` of zero is the whole answer.
  @type ack :: %{segment_id: String.t() | nil, row_count: non_neg_integer()}

  @typedoc """
  Rows a flush refused, at their index in the caller's body.

  Structurally what `Smolquery.IngestService.Validator` produces, declared here
  because `buffer_service -> ingest_service` is forbidden and the buffer must
  stay deployable without the ingest edge.
  """
  @type row_errors :: %{index: non_neg_integer(), errors: [%{message: String.t()}]}

  @doc """
  A child spec identified by the table the buffer owns.
  """
  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) do
    %{
      id: {__MODULE__, Keyword.fetch!(opts, :table_ref)},
      start: {__MODULE__, :start_link, [opts]},
      restart: :transient
    }
  end

  @doc """
  Starts the buffer owning `:table_ref`.
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    runtime = Keyword.fetch!(opts, :runtime)
    table_ref = Keyword.fetch!(opts, :table_ref)

    GenServer.start_link(__MODULE__, {runtime, table_ref},
      name: Runtime.via(runtime, table_ref),
      spawn_opt: Runtime.spawn_opt(runtime)
    )
  end

  @doc """
  Accumulates `rows` and returns once they are durable.

  The reply arrives after the group commit this batch lands in, so its latency is
  the remaining flush interval plus the encode — not the cost of these rows alone.

  `batch_id` is the batch's idempotency key, or `nil` for at-least-once. A
  batch whose id already committed is answered `{:duplicate, ack}` with the
  original commit's ack and writes nothing; one whose id is still sitting in
  the accumulator joins that commit's pending list instead of accumulating
  its rows twice. The `{:duplicate, ack}` shape exists for the endpoint's
  load accounting — rows that were never accepted must not wait to be
  drained — and callers who do not care treat it as `{:ok, ack}`. A batch that
  joined a whole-request batch the flush refused (T-474) wrote nothing either,
  and is answered `{:duplicate_invalid, errors}` with that batch's refused rows.

  Mid-drain (Milestone 8 L4), a non-duplicate batch is refused with
  `{:error, :draining}` here as well as at the endpoint. The endpoint's gate
  runs in the caller's process, so a write that passed it just before the
  drain flag went up could otherwise accumulate, commit, and *ack* after the
  drain's point-in-time force-seal — rows durably acked on a node the
  operator was just told is safe to decommission. This process is the
  serialization point, so the check here is the one with a happens-before:
  the flag is set before the drain's force-seal call is enqueued, and every
  write processed after that call sees it.

  The ownership fence is re-checked here for the same reason (T-92,
  `Smolquery.BufferService.RingEpoch`): a write can sit in this mailbox for
  up to the write timeout, long past the lease the endpoint's check ran
  under, and this is the last gate before rows enter the accumulator.
  """
  @spec write(GenServer.server(), Schema.t(), [Writer.row()], timeout(), String.t() | nil) ::
          {:ok, ack()}
          | {:duplicate, ack()}
          | {:duplicate_invalid, [row_errors()]}
          | {:error, term()}
  def write(buffer, %Schema{} = schema, rows, timeout, batch_id \\ nil) when is_list(rows) do
    GenServer.call(buffer, {:write, schema, rows, batch_id, :erlang.external_size(rows)}, timeout)
  end

  @doc """
  Accumulates an unparsed NDJSON body and returns once it is durable.

  `row_count` is the sender's count of non-blank lines, not a parse: this node
  does not read the bytes, and the flush is what turns them into a segment.
  Otherwise identical to `write/5`, including the ack and the dedup
  semantics.
  """
  @spec write_ndjson(
          GenServer.server(),
          Schema.t(),
          binary(),
          non_neg_integer(),
          non_neg_integer(),
          timeout(),
          String.t() | nil
        ) ::
          {:ok, ack()}
          | {:ok, ack(), [row_errors()]}
          | {:invalid, [row_errors()]}
          | {:duplicate, ack()}
          | {:duplicate_invalid, [row_errors()]}
          | {:error, term()}
  def write_ndjson(
        buffer,
        %Schema{} = schema,
        body,
        row_count,
        byte_size,
        timeout,
        batch_id \\ nil
      )
      when is_binary(body) do
    GenServer.call(
      buffer,
      {:write, schema, {:ndjson, body, row_count}, batch_id, byte_size},
      timeout
    )
  end

  @doc """
  Accumulates a batch its caller wants written whole or not at all, and
  returns once it is durable or refused (T-474).

  `payload` is a row list, as `write/5` takes it, or `{:ndjson, body,
  row_count}`, as `write_ndjson/7` takes its parts. The difference is at the
  flush. When the commit finds rows in this batch the schema refuses, none of
  the batch's rows are written, its caller is answered `{:invalid, errors}`
  naming the refused rows, and `batch_id` is not recorded, so a corrected
  retry under the same id writes. The rest of the commit lands as it would
  have. Otherwise identical to `write/5`, including the ack and the dedup
  semantics.
  """
  @spec write_whole(
          GenServer.server(),
          Schema.t(),
          [Writer.row()] | {:ndjson, binary(), non_neg_integer()},
          non_neg_integer() | nil,
          timeout(),
          String.t() | nil
        ) ::
          {:ok, ack()}
          | {:invalid, [row_errors()]}
          | {:duplicate, ack()}
          | {:duplicate_invalid, [row_errors()]}
          | {:error, term()}
  def write_whole(buffer, %Schema{} = schema, payload, byte_size, timeout, batch_id \\ nil) do
    GenServer.call(
      buffer,
      {:write, schema, {:whole, payload, batch_id}, batch_id, whole_bytes(payload, byte_size)},
      timeout
    )
  end

  @doc """
  Accumulates packed columns and returns once they are durable.

  Nothing in them is left to parse, so a flush refuses no row of theirs: the
  answer is an ack or an error. Otherwise identical to `write/5`, including the
  dedup semantics.
  """
  @spec write_columns(
          GenServer.server(),
          Schema.t(),
          ColumnarWriter.columns(),
          non_neg_integer(),
          timeout(),
          String.t() | nil
        ) :: {:ok, ack()} | {:duplicate, ack()} | {:error, term()}
  def write_columns(buffer, %Schema{} = schema, columns, byte_size, timeout, batch_id \\ nil) do
    GenServer.call(buffer, {:write, schema, {:columns, columns}, batch_id, byte_size}, timeout)
  end

  defp whole_bytes(rows, _byte_size) when is_list(rows), do: :erlang.external_size(rows)
  defp whole_bytes({:ndjson, _body, _count}, byte_size), do: byte_size

  @doc """
  Records an entry another node's group commit shipped here (T-96).

  The follower half of `Smolquery.BufferService.Replicator.SegmentShipping`:
  store the bytes (`nil` when the store is shared and there is nothing to
  ship), then append the owner's entry verbatim. Runs in the table's own
  buffer process so this node keeps exactly one writer per manifest log,
  replica traffic included.
  """
  @spec accept_replica(GenServer.server(), Entry.t(), binary() | nil, timeout()) ::
          :ok | {:error, term()}
  def accept_replica(buffer, %Entry{} = entry, bytes, timeout) do
    GenServer.call(buffer, {:accept_replica, entry, bytes}, timeout)
  end

  @doc """
  Applies a claim, retire, drop, release, or reconciled the table's owner
  replicated here (T-96).
  """
  @spec apply_replica_mutation(
          GenServer.server(),
          :claim | :retire | :drop | :release | :reconciled,
          map(),
          timeout()
        ) :: :ok | {:error, term()}
  def apply_replica_mutation(buffer, op, args, timeout) do
    GenServer.call(buffer, {:apply_replica_mutation, op, args}, timeout)
  end

  @doc """
  Flushes the accumulator now, without waiting for the interval.

  Returns what the commit returned: a caller draining before shutdown must know
  whether the tail actually became durable. For packed columns that is the commit
  log, and the manifest may not hold the rows yet.
  """
  @spec flush(GenServer.server(), timeout()) :: :ok | {:error, term()}
  def flush(buffer, timeout \\ 5_000), do: GenServer.call(buffer, :flush, timeout)

  @doc """
  Stamps `ids` as sealed at a catalog snapshot.

  `keys` fences the retire against a released claim — see
  `Smolquery.BufferService.HotManifest.retire/6`. `nil` skips the fence.

  The call is answered once the retire is durable here and on the replicas.
  The maintenance it makes due — the grace reaper's drop and that drop's
  replication round, a log compaction, the next claim — runs on a message
  the buffer sends itself, behind every call already waiting, so it counts
  against no caller's timeout (T-459). The replication round runs before
  the retire takes the log: its ids belong to a claim that already shipped,
  so the table's group commit never waits on a follower's answer to it.
  """
  @spec retire(GenServer.server(), [String.t()], non_neg_integer(), [String.t()] | nil, timeout()) ::
          :ok | {:error, term()}
  def retire(buffer, ids, snapshot, keys \\ nil, timeout \\ 5_000),
    do: GenServer.call(buffer, {:retire, ids, snapshot, keys}, timeout)

  @doc """
  Clears a released claim's tombstone, on the storage side's confirmation that
  no segment under `keys` is registered (T-386).
  """
  @spec release_reconciled(GenServer.server(), [String.t()], timeout()) ::
          :ok | {:error, term()}
  def release_reconciled(buffer, keys, timeout \\ 5_000),
    do: GenServer.call(buffer, {:release_reconciled, keys}, timeout)

  @doc """
  Runs the seal check and the grace-period sweep now, without waiting for the tick.
  """
  @spec maintain(GenServer.server(), timeout()) :: :ok
  def maintain(buffer, timeout \\ 5_000), do: GenServer.call(buffer, :maintain, timeout)

  @doc """
  Flushes, then signals a seal for every unsealed micro-segment this table
  holds — regardless of `seal_max_bytes`/`seal_max_files`/`seal_max_age_ms`
  or how recently a claim last signalled (Milestone 8 L4's drain).

  A no-op, returning `:ok`, when there is nothing unsealed: draining a table
  that already has none is not an error.
  """
  @spec force_seal(GenServer.server(), timeout()) :: :ok
  def force_seal(buffer, timeout \\ 5_000), do: GenServer.call(buffer, :force_seal, timeout)

  @doc """
  The operator's forced seal (PL-84 D1), without the drain's licence.

  With `nil` it commits the accumulator once, under the `:flush` reason, and
  answers the watermark: the time read in this process after the commit
  settled, on the clock `Smolquery.Segments.Id.generate/0` stamps entries
  with. Every row held at the call is in an entry at or before it.

  With a watermark it commits nothing. It signals the live claims again and
  claims more of the entries at or before the watermark, past the seal
  thresholds but never past `max_live_claims` or a claim backoff. Rows
  written after the call stay in group commit and are not claimed. So the
  limits of a normal seal all hold; only the wait for a threshold is gone.

  Answers `{:error, :not_owner}` on a node that does not own the table.
  """
  @spec seal_held(GenServer.server(), non_neg_integer() | nil, timeout()) ::
          {:ok, non_neg_integer()} | {:error, :not_owner}
  def seal_held(buffer, watermark, timeout \\ 5_000),
    do: GenServer.call(buffer, {:seal_held, watermark}, timeout)

  @impl GenServer
  def init({runtime, table_ref}) do
    Process.flag(:trap_exit, true)
    load = Load.new()
    :ok = Load.logged(load, 1)

    with {:ok, prefix} <- Store.prefix(table_ref),
         {:ok, committer} <- start_committer(runtime, table_ref, prefix, load),
         :ok <- publish_load(runtime, table_ref, load),
         {:ok, _report} <- recover(runtime, table_ref),
         {:ok, logged_acks} <- Committer.open(committer) do
      :ok = Load.landed(load, 1)
      _subscribed = subscribe_schema()

      state = %__MODULE__{
        runtime: runtime,
        table_ref: table_ref,
        prefix: prefix,
        committer: committer,
        load: load,
        logs?: CommitLog.usable?(runtime),
        logged_acks: logged_acks
      }

      {:ok, schedule_maintenance(state)}
    end
  end

  defp start_committer(runtime, table_ref, prefix, load) do
    opts = [
      name: Runtime.committer_via(runtime, table_ref),
      runtime: runtime,
      table_ref: table_ref,
      prefix: prefix,
      load: load
    ]

    case Committer.start_link(opts) do
      {:ok, committer} -> {:ok, committer}
      {:error, {:already_started, previous}} -> await_release(previous, opts)
      {:error, reason} -> {:error, reason}
    end
  end

  defp await_release(previous, opts) do
    reference = Process.monitor(previous)

    receive do
      {:DOWN, ^reference, :process, _pid, _reason} ->
        case Committer.start_link(opts) do
          {:ok, committer} -> {:ok, committer}
          {:error, {:already_started, next}} -> await_release(next, opts)
          {:error, reason} -> {:error, reason}
        end
    after
      15_000 ->
        Process.demonitor(reference, [:flush])

        {:error, :committer_held}
    end
  end

  @spec publish_load(Runtime.t(), Store.table_ref(), Load.t()) :: :ok
  defp publish_load(runtime, table_ref, load) do
    Registry.update_value(Runtime.registry(runtime.name), table_ref, fn _value -> load end)

    :ok
  end

  @spec subscribe_schema() :: :ok | {:error, term()}
  defp subscribe_schema do
    Lifecycle.subscribe_schema()
  rescue
    ArgumentError -> {:error, :pubsub_unavailable}
  end

  defp recover(runtime, table_ref) do
    case HotManifest.recover(runtime.manifest, table_ref) do
      {:ok, report} -> {:ok, report}
      {:error, reason} -> {:error, {:recovery_failed, reason}}
    end
  end

  @impl GenServer
  def handle_call({:write, _schema, [], _batch_id, _bytes}, _from, state),
    do: {:reply, {:error, :no_rows}, state}

  def handle_call({:write, schema, rows, batch_id, bytes}, from, state) do
    case committed_ack(state, batch_id) do
      {:ok, ack} ->
        {:reply, {:duplicate, ack}, state}

      :error ->
        case write_gate(state) do
          :ok -> write_or_join(state, schema, rows, batch_id, bytes, from)
          {:error, _reason} = refusal -> {:reply, refusal, state}
        end
    end
  end

  def handle_call(:flush, _from, %__MODULE__{chunks: []} = state) do
    state = await_in_flight(state)

    {:reply, :ok, run_maintenance(state)}
  end

  def handle_call(:flush, from, state) do
    state =
      %{state | pending: [{from, :flush} | state.pending]}
      |> handoff(:flush)

    {:noreply, run_maintenance(state)}
  end

  def handle_call({:retire, ids, snapshot, keys}, _from, state) do
    result =
      with :ok <- append_replicas(state, :retire, %{ids: ids, snapshot: snapshot, keys: keys}) do
        Committer.with_log(state.committer, fn log ->
          HotManifest.retire(state.runtime.manifest, state.table_ref, ids, snapshot, keys, log)
        end)
      end

    case result do
      :ok ->
        send(self(), :maintain_now)
        {:reply, :ok, state}

      {:error, reason} ->
        {:reply, {:error, reason}, state}
    end
  end

  def handle_call({:release_reconciled, keys}, _from, state) do
    held = HotManifest.tombstones(state.runtime.manifest, state.table_ref)

    result =
      if Enum.any?(held, &(&1.keys == keys)) do
        with :ok <- append_replicas(state, :reconciled, %{keys: keys}) do
          apply_replica_mutation(state, :reconciled, %{keys: keys})
        end
      else
        :ok
      end

    {:reply, result, state}
  end

  def handle_call({:accept_replica, entry, bytes}, _from, state) do
    result =
      Committer.with_log(state.committer, fn log ->
        with :ok <- put_replica_bytes(state, entry, bytes),
             {:ok, _entry} <-
               HotManifest.put_entry(state.runtime.manifest, state.table_ref, entry, log) do
          :ok
        end
      end)

    {:reply, result, state}
  end

  def handle_call({:apply_replica_mutation, op, args}, _from, state) do
    {:reply, apply_replica_mutation(state, op, args), state}
  end

  def handle_call(:maintain, _from, state), do: {:reply, :ok, run_maintenance(state)}

  def handle_call({:seal_held, watermark}, _from, state) do
    if RingEpoch.owner?(state.runtime.name, state.table_ref) do
      {watermark, state} = held_watermark(state, watermark)

      {:reply, {:ok, watermark}, state |> reap() |> signal_held(watermark)}
    else
      {:reply, {:error, :not_owner}, state}
    end
  end

  def handle_call(:force_seal, _from, state) do
    state = state |> handoff(:drain) |> await_in_flight()

    {:reply, :ok, state |> reap() |> force_signal()}
  end

  @impl GenServer
  def handle_info({:flush, tag}, %__MODULE__{timer: {_timer, tag, interval}} = state) do
    {:noreply,
     %{state | timer: nil} |> handoff(timer_reason(state, interval)) |> run_maintenance()}
  end

  def handle_info({:flush, _stale}, state), do: {:noreply, state}

  def handle_info({:commit_done, batch_ids, inserts, {:logged, _ack} = result}, state),
    do: {:noreply, state |> settle(batch_ids, inserts, result) |> handoff_to_log()}

  def handle_info({:commit_done, batch_ids, inserts, result}, state) do
    {:noreply,
     state |> settle(batch_ids, inserts, result) |> handoff_to_log() |> run_maintenance()}
  end

  def handle_info({:landed, batch_ids}, state),
    do: {:noreply, state |> claim_settled() |> forget_logged(batch_ids) |> run_maintenance()}

  def handle_info({:lifecycle, %{kind: :schema_change, table_ref: changed}}, state) do
    if Partitions.parent(changed) == Partitions.parent(state.table_ref),
      do: {:noreply, %{state | verified_at: nil}},
      else: {:noreply, state}
  end

  def handle_info(:maintain, state) do
    state = state |> run_maintenance() |> schedule_maintenance()

    if idle?(state) do
      {:noreply, state, :hibernate}
    else
      {:noreply, state}
    end
  end

  def handle_info({:EXIT, committer, reason}, %__MODULE__{committer: committer} = state) do
    {:stop, reason, state}
  end

  def handle_info(:maintain_now, state), do: {:noreply, run_maintenance(state)}

  def handle_info(_message, state), do: {:noreply, state}

  @impl GenServer
  def terminate(:normal, state), do: shutdown_commit(state)
  def terminate(:shutdown, state), do: shutdown_commit(state)
  def terminate({:shutdown, _reason}, state), do: shutdown_commit(state)
  def terminate(_crash, state), do: state

  defp shutdown_commit(state) do
    state = state |> handoff(:shutdown) |> await_answers()

    GenServer.stop(state.committer, :normal, 5_000)

    state
  catch
    :exit, _reason -> state
  end

  defp idle?(%__MODULE__{} = state) do
    state.chunks == [] and state.pending == [] and state.in_flight == 0 and
      state.timer == nil
  end

  # A commit that landed reached every replica a claim would, so a claim
  # backoff grown while a follower was away is over (see `claim_failed/2`).
  defp settle(state, batch_ids, inserts, result) do
    state =
      case result do
        :ok -> claim_settled(state)
        {:logged, ack} -> remember_logged(state, batch_ids, ack)
        :error -> state
      end

    %{
      state
      | in_flight: state.in_flight - 1,
        in_flight_inserts: state.in_flight_inserts - inserts,
        expected_inserts: inserts + inserts(state.pending),
        settled_at: monotonic_ms()
    }
    |> forget_in_flight(batch_ids)
    |> shorten_window()
  end

  @spec forget_in_flight(%__MODULE__{}, [String.t()]) :: %__MODULE__{}
  defp forget_in_flight(state, batch_ids),
    do: %{
      state
      | in_flight_ids: Enum.reduce(batch_ids, state.in_flight_ids, &MapSet.delete(&2, &1))
    }

  @spec remember_logged(%__MODULE__{}, [String.t()], ack()) :: %__MODULE__{}
  defp remember_logged(state, batch_ids, ack),
    do: %{state | logged_acks: Enum.into(batch_ids, state.logged_acks, &{&1, ack})}

  @spec forget_logged(%__MODULE__{}, [String.t()]) :: %__MODULE__{}
  defp forget_logged(state, batch_ids),
    do: %{state | logged_acks: Map.drop(state.logged_acks, batch_ids)}

  defp shorten_window(%__MODULE__{timer: nil} = state), do: state

  defp shorten_window(%__MODULE__{timer: {_timer, _tag, interval}} = state) do
    idle = state.runtime.flush_idle_interval_ms

    if interval > idle and state.in_flight_inserts < state.runtime.commit_siblings do
      %{state | timer: cancel(state.timer)} |> arm(idle)
    else
      state
    end
  end

  defp await_in_flight(state) do
    if state.in_flight > 0 or Load.logged?(state.load) do
      :ok = Committer.sync(state.committer)

      drain_commit_done(state)
    else
      state
    end
  end

  @spec await_answers(%__MODULE__{}) :: %__MODULE__{}
  defp await_answers(%__MODULE__{in_flight: 0} = state), do: state

  defp await_answers(%__MODULE__{committer: committer} = state) do
    receive do
      {:commit_done, batch_ids, inserts, result} ->
        state |> settle(batch_ids, inserts, result) |> await_answers()

      {:EXIT, ^committer, reason} ->
        exit(reason)
    end
  end

  defp drain_commit_done(state) do
    receive do
      {:commit_done, batch_ids, inserts, result} ->
        drain_commit_done(settle(state, batch_ids, inserts, result))

      {:landed, batch_ids} ->
        drain_commit_done(forget_logged(state, batch_ids))
    after
      0 -> state
    end
  end

  defp run_maintenance(state) do
    state
    |> reap()
    |> expire_batches()
    |> compact_log()
    |> signal_when_ready()
  end

  @spec expire_batches(%__MODULE__{}) :: %__MODULE__{}
  defp expire_batches(state) do
    :ok =
      HotManifest.expire_batches(state.runtime.manifest, state.table_ref, state.in_flight_ids)

    state
  end

  defp compact_log(state) do
    due? =
      HotManifest.compaction_due?(
        state.runtime.manifest,
        state.table_ref,
        state.runtime.manifest_compact_min_bytes,
        state.runtime.manifest_compact_ratio
      )

    if due?, do: run_compaction(state), else: state
  end

  defp run_compaction(state) do
    case Committer.compact(state.committer) do
      :ok ->
        state

      {:error, reason} ->
        Logger.warning(
          "manifest log compaction for #{inspect(state.table_ref)} failed: #{inspect(reason)}"
        )

        state
    end
  end

  defp reap(state) do
    cutoff = now() - state.runtime.retire_grace_ms

    case HotManifest.retired_before(state.runtime.manifest, state.table_ref, cutoff) do
      [] -> state
      expired -> drop(state, Enum.map(expired, & &1.id))
    end
  end

  defp drop(state, ids) do
    result =
      Committer.with_log(state.committer, fn log ->
        with :ok <- append_replicas_as_owner(state, :drop, %{ids: ids}) do
          HotManifest.drop(state.runtime.manifest, state.table_ref, ids, log)
        end
      end)

    case result do
      :ok ->
        state

      {:error, reason} ->
        Logger.warning(
          "hot tier sweep for #{inspect(state.table_ref)} failed: #{inspect(reason)}"
        )

        state
    end
  end

  defp signal_when_ready(state) do
    if RingEpoch.owner?(state.runtime.name, state.table_ref) do
      due? = due?(state)

      state
      |> service_live_claims(due?)
      |> signal_reconcilable(due?)
      |> settle_owed_drops(due?)
      |> claim_up_to_max()
    else
      state
    end
  end

  # The re-ship can stall this process and the committer for a transport
  # timeout, but only while a replica is unreachable — a state in which every
  # flush of this table is already failing on the same target. It is shipped by
  # the committer because a commit that is tried again has the id of its failed
  # attempt: a drop that arrives after it would take the good copy.
  defp settle_owed_drops(state, false), do: state

  defp settle_owed_drops(state, true) do
    case HotManifest.owed_drops(state.runtime.manifest, state.table_ref) do
      [] ->
        state

      ids ->
        reship_owed_drops(state, Enum.sort(ids))

        %{state | signaled_at: now()}
    end
  end

  defp reship_owed_drops(state, ids) do
    settled =
      Committer.with_log(state.committer, fn log ->
        ids = still_owed(state, ids)

        with :ok <- append_replicas(state, :drop, %{ids: ids}),
             do: HotManifest.settle_drop(state.runtime.manifest, state.table_ref, ids, log)
      end)

    case settled do
      :ok ->
        Logger.info(fn ->
          "settled #{length(ids)} owed replica drop(s) on #{inspect(state.table_ref)}"
        end)

      {:error, reason} ->
        Logger.warning(
          "re-shipping #{length(ids)} owed replica drop(s) on #{inspect(state.table_ref)} " <>
            "failed: #{inspect(reason)} — retrying every seal_retry_ms"
        )
    end
  end

  @spec still_owed(%__MODULE__{}, [String.t()]) :: [String.t()]
  defp still_owed(state, ids) do
    owed = HotManifest.owed_drops(state.runtime.manifest, state.table_ref)
    Enum.filter(ids, &(&1 in owed))
  end

  defp signal_reconcilable(state, false), do: state

  defp signal_reconcilable(state, true) do
    reconcilable =
      state.runtime.manifest
      |> HotManifest.tombstones(state.table_ref)
      |> Enum.filter(&covered?(state, &1))

    Enum.each(
      reconcilable,
      &SealConsumer.reconcile_released(state.runtime.seal_consumer, state.table_ref, &1)
    )

    if reconcilable == [], do: state, else: %{state | signaled_at: now()}
  end

  defp covered?(state, %{ids: ids, keys: released_keys}) do
    Enum.all?(ids, fn id ->
      case HotManifest.entry(state.runtime.manifest, state.table_ref, id) do
        {:ok, entry} -> sealed_by_rederived?(entry, released_keys)
        :error -> true
      end
    end)
  end

  defp sealed_by_rederived?(%{sealed_at: nil}, _released_keys), do: false

  defp sealed_by_rederived?(%{claim_keys: claim_keys}, released_keys),
    do: claim_keys != [] and claim_keys != released_keys

  # Re-signals every live claim in one due-gated batch (T-339): `signaled_at`
  # is per ref, so the gate is evaluated once before the fold — stamping it
  # inside the loop would let the first claim's signal starve the rest of
  # theirs forever. An oversized claim releases instead of signalling; its ids
  # return to pending and the top-up re-freezes them under the current valves.
  defp service_live_claims(state, due?) do
    claims = HotManifest.live_claims(state.runtime.manifest, state.table_ref)

    state = Enum.reduce(claims, state, &service_claim(&2, &1, due?))

    if due? and claims != [], do: %{state | signaled_at: now()}, else: state
  end

  defp service_claim(state, claim, due?) do
    {state, oversized?} = claim_oversized?(state, claim)

    cond do
      not oversized? -> if due?, do: push_signal(state, claim), else: state
      not due? -> state
      true -> resize(state, claim, & &1)
    end
  end

  defp resize(state, claim, reclaim) do
    case release_oversized(state, claim) do
      {:released, state} -> reclaim.(state)
      {:failed, state} -> signal(state, claim)
    end
  end

  defp claim_oversized?(state, %{ids: []}), do: {state, false}

  # Memoized per claim, keyed by its frozen ids: the answer is a pure function
  # of the ids and the boot-static valves, so an entry never goes stale — the
  # map is pruned in `service_live_claims/2`'s fold only by claims retiring.
  defp claim_oversized?(%__MODULE__{oversized: memo} = state, claim) do
    memo = memo || %{}

    case Map.fetch(memo, claim.ids) do
      {:ok, answer} ->
        {state, answer}

      :error ->
        answer = derive_oversized(state, claim)

        {%{state | oversized: Map.put(memo, claim.ids, answer)}, answer}
    end
  end

  defp derive_oversized(state, claim) do
    case claim_entries(state, claim) do
      [] ->
        false

      entries ->
        batch =
          claim_batch(
            entries,
            claim_byte_valve(state),
            claim_count_valve(state)
          )

        length(batch) < length(entries)
    end
  end

  defp claim_entries(state, claim) do
    Enum.flat_map(claim.ids, fn id ->
      case HotManifest.entry(state.runtime.manifest, state.table_ref, id) do
        {:ok, entry} -> [entry]
        :error -> []
      end
    end)
  end

  defp release_oversized(state, claim) do
    result =
      Committer.with_log(state.committer, fn log ->
        with :ok <- append_replicas(state, :release, %{ids: claim.ids}) do
          HotManifest.release(state.runtime.manifest, state.table_ref, claim.ids, log)
        end
      end)

    case result do
      :ok ->
        Logger.warning(
          "released oversized claim on #{inspect(state.table_ref)}: " <>
            "#{length(claim.ids)} inputs return to pending and re-claim under the valves (T-294)"
        )

        {:released, %{state | release_failures: 0}}

      {:error, reason} ->
        {:failed, release_failed(state, reason)}
    end
  end

  defp release_failed(state, reason) do
    consecutive = state.release_failures + 1

    :telemetry.execute(
      [:smolquery, :buffer, :release_failure],
      %{consecutive: consecutive},
      %{table_ref: state.table_ref}
    )

    log_release_failure(state.table_ref, reason, consecutive)

    %{state | release_failures: consecutive}
  end

  defp log_release_failure(table_ref, reason, consecutive)
       when consecutive >= @release_stuck_after do
    Logger.error(
      "releasing oversized claim on #{inspect(table_ref)} failed: #{inspect(reason)} — " <>
        "#{consecutive} consecutive failures, sealing on this table is stalled (T-297)"
    )
  end

  defp log_release_failure(table_ref, reason, consecutive) do
    Logger.warning(
      "releasing oversized claim on #{inspect(table_ref)} failed: #{inspect(reason)} " <>
        "(#{consecutive} consecutive)"
    )
  end

  # Freezes additional claims from the unclaimed tail until `max_live_claims`
  # are outstanding or the tail stops being sealable (T-339). Each new claim
  # signals immediately, exactly as a first claim always has. The unclaimed
  # tail crossing the seal thresholds is what gates every extra claim, so a
  # quiet table still forms one claim at a time and `max_live_claims: 1` is
  # today's behavior unchanged.
  defp claim_up_to_max(state) do
    live = length(HotManifest.live_claims(state.runtime.manifest, state.table_ref))

    claim_up_to_max(state, live)
  end

  defp claim_up_to_max(state, live) when live >= state.runtime.max_live_claims, do: state

  defp claim_up_to_max(state, live) do
    unsealed = claimable(state)

    cond do
      unsealed == [] ->
        if live == 0, do: %{state | signaled_at: nil}, else: state

      not sealable?(state, unsealed) ->
        state

      claim_backing_off?(state) ->
        state

      true ->
        case try_claim_and_signal(state, unsealed) do
          {:ok, state} -> claim_up_to_max(state, live + 1)
          {:error, state} -> state
        end
    end
  end

  # The valve is what a claim can hold, so entries past it decide nothing here:
  # `claim_batch/3` stops at the same count, and `sealable?/2` reads a count
  # already over `seal_max_files`, a byte total already over `seal_max_bytes`,
  # or the oldest entry — which is the first one (T-317).
  defp claimable(state) do
    HotManifest.claimable(
      state.runtime.manifest,
      state.table_ref,
      claim_count_valve(state)
    )
  end

  defp force_signal(state) do
    if RingEpoch.owner?(state.runtime.name, state.table_ref) do
      state.runtime.manifest
      |> HotManifest.live_claims(state.table_ref)
      |> Enum.reduce(state, &force_signal_or_resize(&2, &1))
      |> force_claim()
    else
      state
    end
  end

  defp held_watermark(state, nil) do
    state = state |> handoff(:flush) |> await_in_flight()

    {System.system_time(:millisecond), state}
  end

  defp held_watermark(state, watermark), do: {watermark, state}

  defp signal_held(state, watermark) do
    claims = HotManifest.live_claims(state.runtime.manifest, state.table_ref)

    claims
    |> Enum.reduce(state, &force_signal_or_resize(&2, &1))
    |> claim_held(watermark, length(claims))
  end

  defp claim_held(state, _watermark, live) when live >= state.runtime.max_live_claims,
    do: state

  defp claim_held(state, watermark, live) do
    held = Enum.take_while(claimable(state), &stamped_by?(&1.id, watermark))

    cond do
      held == [] ->
        state

      claim_backing_off?(state) ->
        state

      true ->
        case try_claim_and_signal(state, held) do
          {:ok, state} -> claim_held(state, watermark, live + 1)
          {:error, state} -> state
        end
    end
  end

  defp stamped_by?(id, watermark) do
    case Id.timestamp(id) do
      {:ok, timestamp} -> timestamp <= watermark
      :error -> false
    end
  end

  defp force_signal_or_resize(state, claim) do
    case claim_oversized?(state, claim) do
      {state, true} -> resize(state, claim, & &1)
      {state, false} -> signal(state, claim)
    end
  end

  # The drain claims everything unsealed, in valve-sized claims, however many
  # that takes — a drain's point-in-time force-seal must leave nothing
  # unclaimed, so `max_live_claims` does not apply here.
  defp force_claim(state) do
    case claimable(state) do
      [] ->
        state

      unsealed ->
        case try_claim_and_signal(state, unsealed) do
          {:ok, state} -> force_claim(state)
          {:error, state} -> state
        end
    end
  end

  defp try_claim_and_signal(state, unsealed) do
    ids =
      unsealed
      |> claim_batch(claim_byte_valve(state), claim_count_valve(state))
      |> Enum.map(& &1.id)

    result =
      with {:ok, keys} <- sealed_keys(state, ids) do
        Committer.with_log(state.committer, &claim_with_log(state, ids, keys, &1))
      end

    case result do
      {:ok, claim} ->
        {:ok, signal(claim_settled(state), claim)}

      {:error, {:replication_failed, node, {:heal_in_progress, remaining}}} ->
        {:error, heal_in_progress(state, node, remaining)}

      {:error, reason} ->
        {:error, claim_failed(state, reason)}
    end
  end

  # A partial-claim heal re-ships at most one batch per attempt and asks for
  # the next tick (T-289); that is progress, not a failure — under the
  # backoff a 3,000-entry divergence would take twenty minutes of doubling
  # waits to converge. The counter resets, the next tick tries again.
  defp heal_in_progress(state, node, remaining) do
    Logger.info(fn ->
      "claim heal on #{inspect(state.table_ref)} in progress: #{remaining} entries remain " <>
        "to re-ship to #{node}; retrying on the next tick"
    end)

    claim_settled(state)
  end

  # A claim that fails is retried on the next maintenance tick — and every
  # flush runs one, so under ingest a failure the replicas keep answering
  # identically came back three to six times a second for as long as it
  # lasted (T-450: a diverged follower claim, for over ten minutes). Each
  # consecutive failure doubles the wait before the next attempt, from
  # `@claim_backoff_base_ms` up to `seal_retry_ms`, so a shape nobody
  # anticipated costs one log line per interval, not per flush. The count
  # feeds `[:smolquery, :buffer, :claim_failure]` and the log escalates to
  # error at `@claim_stuck_after`, as a release that cannot replicate does
  # (T-293): a claim failing identically forever is a stalled seal pipeline.
  #
  # A successful claim settles it, and so does a successful commit: a commit
  # reaches the same replicas a claim does, so a follower that was down for
  # a rolling restart is known to be back the moment a flush lands, without
  # waiting out a backoff that grew while it was gone. The drain's
  # force-claim does not consult the wait: a handoff's point-in-time seal
  # must try.
  #
  # The deadline is monotonic time, not `now/0`'s wall clock: it is the one
  # comparison here that gates whether the table does any work at all, and a
  # clock stepped backwards must not extend the wait by the size of the step.
  defp claim_failed(state, reason) do
    consecutive = (state.claim_backoff[:consecutive] || 0) + 1

    wait =
      Smolquery.Backoff.exponential(
        consecutive,
        @claim_backoff_base_ms,
        state.runtime.seal_retry_ms
      )

    :telemetry.execute(
      [:smolquery, :buffer, :claim_failure],
      %{consecutive: consecutive},
      %{table_ref: state.table_ref}
    )

    log_claim_failure(state.table_ref, reason, consecutive, wait)

    %{state | claim_backoff: %{consecutive: consecutive, retry_at: monotonic_ms() + wait}}
  end

  defp log_claim_failure(table_ref, reason, consecutive, wait)
       when consecutive >= @claim_stuck_after do
    Logger.error(
      "claiming #{inspect(table_ref)} failed (#{consecutive} consecutive, next attempt in " <>
        "#{wait} ms): #{inspect(reason)} — sealing on this table is stalled (T-450)"
    )
  end

  defp log_claim_failure(table_ref, reason, consecutive, wait) do
    Logger.warning(
      "claiming #{inspect(table_ref)} failed (#{consecutive} consecutive, next attempt " <>
        "in #{wait} ms): #{inspect(reason)}"
    )
  end

  defp claim_settled(state), do: %{state | claim_backoff: nil}

  defp claim_backing_off?(%__MODULE__{claim_backoff: nil}), do: false
  defp claim_backing_off?(state), do: monotonic_ms() < state.claim_backoff.retry_at

  defp monotonic_ms, do: System.monotonic_time(:millisecond)

  defp claim_byte_valve(state),
    do: max(state.runtime.seal_max_bytes * state.runtime.claim_valve_factor, 1)

  defp claim_count_valve(state),
    do: max(state.runtime.seal_max_files * state.runtime.claim_valve_factor, 1)

  defp claim_batch([first | rest], byte_valve, count_valve) do
    {batch, _total, _count} =
      Enum.reduce_while(rest, {[first], first.byte_size, 1}, fn entry, {batch, total, count} ->
        cond do
          count >= count_valve ->
            {:halt, {batch, total, count}}

          total + entry.byte_size > byte_valve ->
            {:halt, {batch, total, count}}

          true ->
            {:cont, {[entry | batch], total + entry.byte_size, count + 1}}
        end
      end)

    Enum.reverse(batch)
  end

  defp claim_with_log(state, ids, keys, log) do
    with :ok <- append_replicas(state, :claim, %{ids: ids, keys: keys}) do
      HotManifest.claim(state.runtime.manifest, state.table_ref, ids, keys, log)
    end
  end

  defp sealed_keys(state, ids) do
    with {:ok, key} <- Store.key(state.prefix, sealed_id(state.table_ref, ids)) do
      {:ok, [key]}
    end
  end

  defp sealed_id({dataset, table}, ids) do
    sorted = Enum.sort(ids)
    {:ok, timestamp} = sorted |> List.last() |> Id.timestamp()

    Id.derive(timestamp, [dataset, 0, table, 0, Enum.intersperse(sorted, 0)])
  end

  defp sealable?(state, unsealed) do
    bytes = Enum.sum_by(unsealed, & &1.byte_size)
    oldest = unsealed |> Enum.min_by(& &1.added_at) |> Map.fetch!(:added_at)

    bytes >= state.runtime.seal_max_bytes or
      length(unsealed) >= state.runtime.seal_max_files or
      now() - oldest >= state.runtime.seal_max_age_ms
  end

  defp due?(%__MODULE__{signaled_at: nil}), do: true

  defp due?(state), do: now() - state.signaled_at >= state.runtime.seal_retry_ms

  defp signal(state, claim) do
    state
    |> push_signal(claim)
    |> Map.put(:signaled_at, now())
  end

  defp push_signal(state, claim) do
    SealConsumer.seal_ready(state.runtime.seal_consumer, state.table_ref, claim)

    state
  end

  defp schedule_maintenance(state) do
    Process.send_after(self(), :maintain, state.runtime.maintenance_interval_ms)

    state
  end

  defp now, do: System.os_time(:millisecond)

  defp committed_ack(_state, nil), do: :error

  defp committed_ack(state, batch_id) do
    with :error <- HotManifest.batch_ack(state.runtime.manifest, state.table_ref, batch_id),
         do: Map.fetch(state.logged_acks, batch_id)
  end

  # A batch is written under the ids its schema carries, and every reader
  # projects by id (PL-62), so a schema read before a DROP and ADD of the same
  # name would store the row under the old column — NULL under the new one,
  # projected away at the seal — behind a 200 (T-439). The check is exact and
  # cheap: every micro-segment costs one `schema_version` read, the smallest
  # read the catalog has and one that moves only when a table's columns
  # change, and the table's schema is read again only when that version has
  # moved since the ids were last confirmed or the group carries other ids —
  # a schema change, never a seal or a steady stream of writes. A memo of the ids alone
  # would be one more cache to go stale, which is the hole this closes. A
  # stale writer after a re-add is refused with the names that moved, so the
  # ingest node drops its cache and retries. A buffer without a catalog trusts
  # the writer; a batch without ids has nothing to check. A catalog that
  # cannot answer — its engine restarting, or not yet up — refuses the batch
  # as unavailable, so the ingest edge answers a retryable 503 rather than
  # the table's buffer dying on the call.
  defp verified(%__MODULE__{runtime: %{catalog: nil}} = state, _schema), do: {:ok, state}

  defp verified(state, schema) do
    case Schema.field_ids(schema) do
      nil -> {:ok, state}
      ids -> verified_at_snapshot(state, schema, ids)
    end
  end

  defp verified_at_snapshot(%__MODULE__{verified: {ids, _version}} = state, schema, ids) do
    if to_log?(state) and is_integer(state.verified_at) and
         monotonic_ms() - state.verified_at < @verified_ms,
       do: {:ok, state},
       else: verified_by_version(state, schema, ids)
  end

  defp verified_at_snapshot(state, schema, ids), do: verified_by_version(state, schema, ids)

  @spec verified_by_version(%__MODULE__{}, Schema.t(), term()) ::
          {:ok, %__MODULE__{}} | {:error, term()}
  defp verified_by_version(state, schema, ids) do
    state = %{state | verified_at: monotonic_ms()}

    case catalog_answer(fn -> Catalog.schema_version(table_catalog(state)) end) do
      {:ok, version} when {ids, version} == state.verified -> {:ok, state}
      {:ok, version} -> verified_against_catalog(state, schema, ids, version)
      {:error, reason} -> {:error, {:catalog_unavailable, reason}}
    end
  end

  defp verified_against_catalog(state, schema, ids, version) do
    parent = Partitions.parent(state.table_ref)

    case catalog_answer(fn -> Catalog.table_schema(table_catalog(state), parent) end) do
      {:ok, current} ->
        case Schema.stale_ids(schema, current) do
          [] -> {:ok, %{state | verified: {ids, version}}}
          stale -> {:error, {:stale_schema, state.table_ref, stale}}
        end

      {:error, reason} ->
        {:error, {:catalog_unavailable, reason}}
    end
  end

  # Each table takes the catalog connection its ref hashes to, so a node's
  # tables do not queue their flushes behind one another's checks.
  defp table_catalog(%__MODULE__{runtime: runtime, table_ref: table_ref}) do
    slot = :erlang.phash2(table_ref, runtime.catalog_connections) + 1

    Catalog.on_connection(runtime.catalog, slot)
  end

  defp catalog_answer(read) do
    read.()
  catch
    :exit, reason -> {:error, {:exit, reason}}
  end

  defp write_gate(state) do
    if Drain.draining?(state.runtime.name) do
      {:error, :draining}
    else
      RingEpoch.check_write(state.runtime.name, state.table_ref)
    end
  end

  defp append_replicas(state, op, args) do
    Replicator.append(state.runtime.replicator, %{
      name: state.runtime.name,
      table_ref: state.table_ref,
      op: op,
      args: args,
      manifest: state.runtime.manifest,
      store: state.runtime.store
    })
  end

  defp append_replicas_as_owner(state, op, args) do
    if RingEpoch.owner?(state.runtime.name, state.table_ref) do
      append_replicas(state, op, args)
    else
      :ok
    end
  end

  defp put_replica_bytes(_state, _entry, nil), do: :ok

  defp put_replica_bytes(state, entry, bytes) do
    with {:ok, key} <- Store.key(state.prefix, entry.id),
         {:ok, _put} <-
           Store.put(state.runtime.store, key, fn path -> File.write(path, bytes) end) do
      :ok
    end
  end

  defp apply_replica_mutation(state, :claim, %{ids: ids, keys: keys}) do
    result =
      Committer.with_log(state.committer, fn log ->
        HotManifest.claim(state.runtime.manifest, state.table_ref, ids, keys, log)
      end)

    case result do
      {:ok, _claim} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  defp apply_replica_mutation(state, :release, %{ids: ids}) do
    Committer.with_log(state.committer, fn log ->
      HotManifest.release(state.runtime.manifest, state.table_ref, ids, log)
    end)
  end

  defp apply_replica_mutation(state, :retire, %{ids: ids, snapshot: snapshot} = args) do
    Committer.with_log(state.committer, fn log ->
      HotManifest.retire(
        state.runtime.manifest,
        state.table_ref,
        ids,
        snapshot,
        Map.get(args, :keys),
        log
      )
    end)
  end

  defp apply_replica_mutation(state, :drop, %{ids: ids}) do
    Committer.with_log(state.committer, fn log ->
      HotManifest.drop(state.runtime.manifest, state.table_ref, ids, log)
    end)
  end

  defp apply_replica_mutation(state, :reconciled, %{keys: keys}) do
    Committer.with_log(state.committer, fn log ->
      HotManifest.reconcile_released(state.runtime.manifest, state.table_ref, keys, log)
    end)
  end

  defp write_or_join(state, schema, rows, batch_id, bytes, from) do
    cond do
      not is_nil(batch_id) and batch_id in state.batch_ids ->
        {:noreply, %{state | pending: [{from, {:duplicate, batch_id}} | state.pending]}}

      not is_nil(batch_id) and MapSet.member?(state.in_flight_ids, batch_id) ->
        settle_in_flight_duplicate(state, schema, rows, batch_id, bytes, from)

      true ->
        write_new(state, schema, rows, batch_id, bytes, from)
    end
  end

  defp settle_in_flight_duplicate(state, schema, rows, batch_id, bytes, from) do
    state = state |> await_answers() |> handoff_to_log()

    case committed_ack(state, batch_id) do
      {:ok, ack} -> {:reply, {:duplicate, ack}, state}
      :error -> write_new(state, schema, rows, batch_id, bytes, from)
    end
  end

  defp write_new(state, schema, rows, batch_id, bytes, from) do
    count = chunk_count(rows)

    state = flush_on_change(state, schema, rows)

    if full?(state, count, bytes) do
      {:reply, {:error, :buffer_full}, state}
    else
      {:noreply, accept(state, schema, rows, count, bytes, batch_id, from)}
    end
  end

  defp accept(state, schema, rows, count, bytes, batch_id, from) do
    state
    |> accumulate(schema, rows, count, bytes, batch_id, from)
    |> handoff_when_full()
  end

  @spec flush_on_change(%__MODULE__{}, Schema.t(), [Writer.row()] | tuple()) :: %__MODULE__{}
  defp flush_on_change(%__MODULE__{chunks: []} = state, _schema, _rows), do: state

  defp flush_on_change(%__MODULE__{schema: schema, chunks: [held | _]} = state, schema, rows) do
    if packed?(held) == packed?(rows), do: state, else: handoff(state, :schema)
  end

  defp flush_on_change(state, _schema, _rows), do: handoff(state, :schema)

  @spec packed?([Writer.row()] | tuple()) :: boolean()
  defp packed?({:columns, _columns}), do: true
  defp packed?(_text), do: false

  defp accumulate(state, schema, rows, count, bytes, batch_id, from) do
    %{
      state
      | schema: schema,
        opened_at: state.opened_at || System.monotonic_time(:microsecond),
        chunks: [rows | state.chunks],
        pending: [{from, :new} | state.pending],
        batch_ids: track_batch(state.batch_ids, batch_id),
        row_count: state.row_count + count,
        byte_size: state.byte_size + bytes
    }
    |> schedule()
  end

  defp track_batch(batch_ids, nil), do: batch_ids
  defp track_batch(batch_ids, batch_id), do: [batch_id | batch_ids]

  # `rows` wins a tie, matching the `or` this replaced: both thresholds can be
  # over at once, and the metric has to name one. A tie means either knob is
  # binding, so which one it names does not change the tuning answer.
  defp handoff_when_full(state) do
    cond do
      state.row_count >= state.runtime.flush_max_rows -> handoff(state, :rows)
      state.byte_size >= state.runtime.flush_max_bytes -> handoff(state, :bytes)
      to_log?(state) -> handoff_to_log(state)
      everyone_returned?(state) -> handoff(state, :returned)
      true -> state
    end
  end

  @spec handoff_to_log(%__MODULE__{}) :: %__MODULE__{}
  defp handoff_to_log(%__MODULE__{in_flight: 0} = state) do
    cond do
      not to_log?(state) -> state
      everyone_returned?(state) -> handoff(state, :returned)
      true -> handoff_unless_awaiting(state, awaiting_ms(state))
    end
  end

  defp handoff_to_log(state), do: state

  @spec handoff_unless_awaiting(%__MODULE__{}, non_neg_integer()) :: %__MODULE__{}
  defp handoff_unless_awaiting(state, 0), do: handoff(state, :ready)
  defp handoff_unless_awaiting(%__MODULE__{timer: nil} = state, wait_ms), do: arm(state, wait_ms)
  defp handoff_unless_awaiting(state, _wait_ms), do: state

  @spec awaiting_ms(%__MODULE__{}) :: non_neg_integer()
  defp awaiting_ms(%__MODULE__{expected_inserts: 0}), do: 0
  defp awaiting_ms(%__MODULE__{runtime: %{commit_siblings: 0}}), do: 0

  defp awaiting_ms(state),
    do: max(state.settled_at + state.runtime.flush_idle_interval_ms - monotonic_ms(), 0)

  @spec to_log?(%__MODULE__{}) :: boolean()
  defp to_log?(%__MODULE__{logs?: true, chunks: [chunk | _rest]}), do: packed?(chunk)
  defp to_log?(_state), do: false

  @spec everyone_returned?(%__MODULE__{}) :: boolean()
  defp everyone_returned?(
         %__MODULE__{in_flight: 0, expected_inserts: expected, chunks: [chunk | _rest]} = state
       )
       when expected > 0 do
    packed?(chunk) and state.runtime.commit_siblings > 0 and
      inserts(state.pending) >= expected
  end

  defp everyone_returned?(_state), do: false

  @spec inserts([{GenServer.from(), term()}]) :: non_neg_integer()
  defp inserts(pending), do: Enum.count(pending, fn {_from, kind} -> kind != :flush end)

  # The armed interval says which window this was: `flush_after/1` picks the
  # idle one when fewer than `commit_siblings` inserts are in flight, and the
  # two are equal only when an operator configured them that way — in which
  # case there is no adaptive window to attribute and `interval` is the honest
  # name for both.
  defp timer_reason(state, interval) do
    if interval <= state.runtime.flush_idle_interval_ms and
         interval != state.runtime.flush_interval_ms,
       do: :idle,
       else: :interval
  end

  defp chunk_count(rows) when is_list(rows), do: length(rows)

  # Counted by the sender, because counting lines again here would be a second
  # pass over bytes this node is deliberately not reading.
  defp chunk_count({:ndjson, _body, count}), do: count
  defp chunk_count({:columns, %{count: count}}), do: count
  defp chunk_count({:whole, payload, _batch_id}), do: chunk_count(payload)

  defp handoff(%__MODULE__{chunks: []} = state, _reason), do: state

  # One schema per group — a differing schema already forced a flush — so the
  # column-id check (T-439) runs once per micro-segment, here, and covers
  # every batch in it: a stale group is refused whole, to callers who all
  # sent the same stale schema, and nothing is spooled or committed for it.
  defp handoff(state, reason) do
    case verified(state, state.schema) do
      {:ok, state} -> commit_handoff(state, reason)
      {:error, refusal} -> refuse_handoff(state, refusal)
    end
  end

  defp refuse_handoff(state, refusal) do
    Enum.each(state.pending, fn
      {from, :flush} -> GenServer.reply(from, :ok)
      {from, _kind} -> GenServer.reply(from, {:error, refusal})
    end)

    %{
      state
      | chunks: [],
        pending: [],
        batch_ids: [],
        row_count: 0,
        byte_size: 0,
        opened_at: nil,
        timer: cancel(state.timer)
    }
  end

  defp commit_handoff(state, reason) do
    :telemetry.execute(
      [:smolquery, :buffer, :flush_trigger],
      %{rows: state.row_count, bytes: state.byte_size},
      %{reason: reason, table_ref: state.table_ref}
    )

    batch_ids = Enum.reverse(state.batch_ids)
    inserts = inserts(state.pending)

    # `opened_at` is when this accumulator took its first chunk, so the span it
    # closes is how long the *oldest* caller in the group has been waiting before
    # any commit work starts. That is a real term of the ack and the only one no
    # commit-side timer can see (T-181).
    Committer.commit(state.committer, %{
      schema: state.schema,
      chunks: Enum.reverse(state.chunks),
      pending: Enum.reverse(state.pending),
      batch_ids: batch_ids,
      row_count: state.row_count,
      byte_size: state.byte_size,
      opened_at: state.opened_at,
      handed_off_at: System.monotonic_time(:microsecond)
    })

    %{
      state
      | chunks: [],
        pending: [],
        batch_ids: [],
        row_count: 0,
        byte_size: 0,
        opened_at: nil,
        timer: cancel(state.timer),
        in_flight: state.in_flight + 1,
        in_flight_inserts: state.in_flight_inserts + inserts,
        in_flight_ids: Enum.into(batch_ids, state.in_flight_ids)
    }
  end

  defp full?(state, count, bytes) do
    state.row_count + count > state.runtime.max_buffered_rows or
      state.byte_size + bytes > state.runtime.max_buffered_bytes
  end

  defp schedule(%__MODULE__{timer: nil} = state),
    do: if(to_log?(state), do: state, else: arm(state, flush_after(state)))

  defp schedule(state), do: state

  defp arm(state, interval) do
    tag = make_ref()
    timer = Process.send_after(self(), {:flush, tag}, interval)

    %{state | timer: {timer, tag, interval}}
  end

  defp flush_after(state) do
    if state.in_flight_inserts < state.runtime.commit_siblings do
      state.runtime.flush_idle_interval_ms
    else
      state.runtime.flush_interval_ms
    end
  end

  defp cancel(nil), do: nil

  defp cancel({timer, _tag, _interval}) do
    Process.cancel_timer(timer)

    nil
  end
end
