defmodule Smolquery.BufferService.Endpoint do
  @moduledoc """
  What a buffer node does when a call arrives for a table it owns.

  Every transport lands here, so this is the buffer service's server side: the
  functions are identical whether the caller was in the same BEAM or across the
  cluster, and neither the caller nor this module has to know which.

  It is also the *only* module a remote peer may invoke — `:gen_rpc`'s allowlist
  names it and nothing else, so the exported surface here is the whole remote
  attack surface. Keep it to operations that are safe to expose, and keep them
  returning tagged tuples: gen_rpc passes a remote `throw` back as a bare value,
  indistinguishable from success, so nothing here may throw.

  A node that does not run the `:buffer` role has no runtime published and
  answers `{:error, :buffer_service_unavailable}` — which is the truth, and lets
  a caller try the next owner rather than crash.
  """

  alias Smolquery.BufferService.Backlog
  alias Smolquery.BufferService.Drain
  alias Smolquery.BufferService.ForceSeal
  alias Smolquery.BufferService.HotManifest
  alias Smolquery.BufferService.HotManifest.Entry
  alias Smolquery.BufferService.Load
  alias Smolquery.BufferService.RingEpoch
  alias Smolquery.BufferService.Runtime
  alias Smolquery.BufferService.TableBuffer
  alias Smolquery.BufferService.TableBuffer.CommitLog
  alias Smolquery.BufferService.TableBuffer.Committer
  alias Smolquery.Schema
  alias Smolquery.Segments.ColumnarWriter
  alias Smolquery.Segments.Store
  alias Smolquery.Segments.Writer

  @typedoc """
  A forward-batch: rows as a term list, already validated, or `:ndjson` — the
  bytes the client sent, forwarded unparsed, with `:row_count` the sender's
  count of non-blank lines and `:byte_size` what the body costs the owner's
  accumulator (a rows batch is measured on arrival). The flush parses NDJSON,
  so a value the schema cannot take is
  reported per row after the fact (the committer's salvage), not before.

  `:whole_request` carries `:rows`, or `:ndjson` and `:row_count`, in place of
  the top-level keys, for a caller that wants the batch written whole or not
  at all (T-474, `TableBuffer.write_whole/6`). The payload keys move rather
  than a flag being added, so a buffer node on a release that predates it
  answers `{:error, :invalid_batch}` instead of committing part of the batch.

  `:columns` carries the rows as packed columns, which the flush writes without
  parsing anything, so no row of it can be refused
  (`TableBuffer.write_columns/6`).
  """
  @type batch :: %{
          required(:schema) => Schema.t(),
          optional(:rows) => [Writer.row()],
          optional(:columns) => ColumnarWriter.columns(),
          optional(:ndjson) => binary(),
          optional(:row_count) => non_neg_integer(),
          optional(:byte_size) => non_neg_integer(),
          optional(:batch_id) => String.t(),
          optional(:whole_request) => %{
            optional(:rows) => [Writer.row()],
            optional(:ndjson) => binary(),
            optional(:row_count) => non_neg_integer()
          }
        }

  @retries 5
  @retry_interval_ms 10

  @doc """
  Accumulates a forward-batch, returning once its rows are durable and queryable.

  Admission runs here, before the buffer's mailbox (PL-9): a batch whose
  Little's-law wait estimate exceeds the runtime's `ack_budget_ms` is refused
  with `{:error, {:overloaded, predicted_ms}}` instead of queueing toward a
  timeout. The prediction rides along so a caller knows how far behind the
  buffer is — the API turns it into a `retry-after`.

  A batch carrying a `:batch_id` is idempotent: one whose id already
  committed is answered with the original ack before admission even runs, so
  a client retrying into an overloaded buffer is not refused for work that is
  already done.

  Ownership is fenced before admission (`Smolquery.BufferService.RingEpoch`,
  T-92): a clustered node refuses a write for a table the epoch-stamped
  configuration does not give it, so two nodes with divergent `:pg` views
  cannot both accept the same table's writes. The dedup answer above is
  deliberately not fenced — repeating an ack for a batch this node already
  committed is safe from any node.
  """
  @spec write_batch(atom(), Store.table_ref(), batch()) ::
          {:ok, TableBuffer.ack()}
          | {:ok, TableBuffer.ack(), [TableBuffer.row_errors()]}
          | {:invalid, [TableBuffer.row_errors()]}
          | {:error, term()}
  def write_batch(name, table_ref, %{schema: %Schema{} = schema} = batch) do
    with {:ok, runtime} <- runtime(name),
         {:ok, payload} <- payload(runtime, batch) do
      batch_id = Map.get(batch, :batch_id)

      case committed_ack(runtime, table_ref, batch_id) do
        {:ok, ack} ->
          deduped(payload_count(payload))

          {:ok, ack}

        :error ->
          admit(runtime, table_ref, schema, payload, Map.get(batch, :byte_size), batch_id)
      end
    end
  end

  defp payload(runtime, %{whole_request: inner} = batch)
       when is_map(inner) and not is_map_key(inner, :whole_request) do
    with {:ok, payload} <- payload(runtime, Map.merge(Map.take(batch, [:byte_size]), inner)),
         do: {:ok, {:whole, payload}}
  end

  defp payload(_runtime, %{rows: rows}) when is_list(rows), do: {:ok, rows}

  # NDJSON crosses the wire as the bytes the client sent, so there is nothing to
  # decode here and nothing to validate yet — the flush parses it. `row_count` is
  # the sender's line count, and the ack is built from it, so it is carried
  # rather than recomputed.
  defp payload(_runtime, %{ndjson: body, row_count: count, byte_size: bytes})
       when is_binary(body) and is_integer(count) and is_integer(bytes),
       do: {:ok, {:ndjson, body, count}}

  defp payload(_runtime, %{columns: %{count: count, columns: %{}} = columns, byte_size: bytes})
       when is_integer(count) and count > 0 and is_integer(bytes),
       do: {:ok, {:columns, columns}}

  defp payload(_runtime, _batch), do: {:error, :invalid_batch}

  defp payload_count(rows) when is_list(rows), do: length(rows)
  defp payload_count({:ndjson, _body, count}), do: count
  defp payload_count({:columns, %{count: count}}), do: count
  defp payload_count({:whole, payload}), do: payload_count(payload)

  # The backlog valve (T-457) runs here, beside the drain check and before
  # `deliver/7` resolves — and, for a table this node has not seen, starts
  # and recovers — the table's buffer: a node too full to take a commit
  # should not pay a buffer start and a manifest recovery to refuse it.
  defp admit(runtime, table_ref, schema, payload, byte_size, batch_id) do
    with :ok <- RingEpoch.check_write(runtime.name, table_ref),
         :ok <- not_draining(runtime),
         :ok <- backlog(runtime, table_ref, payload) do
      deliver(runtime, table_ref, schema, payload, byte_size, batch_id, @retries)
    end
  end

  defp not_draining(runtime),
    do: if(Drain.draining?(runtime.name), do: {:error, :draining}, else: :ok)

  defp backlog(runtime, table_ref, payload) do
    with {:error, reason} <- Backlog.admit(runtime, table_ref) do
      :telemetry.execute(
        [:smolquery, :buffer, :admission],
        %{rows: payload_count(payload)},
        %{outcome: :backlog}
      )

      {:error, reason}
    end
  end

  defp committed_ack(_runtime, _table_ref, nil), do: :error

  defp committed_ack(runtime, table_ref, batch_id),
    do: HotManifest.batch_ack(runtime.manifest, table_ref, batch_id)

  @doc """
  Accepts a replicated group commit from a table's owner (T-96).

  The follower half of segment shipping: `bytes` land in this node's store
  and `entry` is appended verbatim to this node's manifest log, inside the
  table's own buffer process. A shipment stamped with an epoch older than
  this node's own configuration is refused — fencing applies to every write
  path, replica traffic included (PL-13).
  """
  @spec accept_replica(atom(), Store.table_ref(), Entry.t(), binary() | nil, term()) ::
          :ok | {:error, term()}
  def accept_replica(name, table_ref, %Entry{} = entry, bytes, epoch) do
    with {:ok, runtime} <- runtime(name),
         :ok <- replica_epoch_check(name, epoch),
         {:ok, buffer} <- buffer(runtime, table_ref) do
      TableBuffer.accept_replica(buffer, entry, bytes, runtime.write_timeout_ms)
    end
  catch
    :exit, {:noproc, _call} -> {:error, :buffer_unavailable}
  end

  @doc """
  Applies a claim, retire, or drop a table's owner replicated here (T-96).

  A node holding nothing for the table answers `:ok` without starting a
  buffer: owners fan mutations out past their followers to *every* node that
  might hold stale copies (T-104), and on the nodes that hold none the no-op
  must stay cheap — a manifest read, a registry lookup, a file stat — not a
  buffer start and a manifest recovery. Holding nothing is all three checks:
  no manifest entries, no running buffer (an `accept_replica` queued in the
  buffer's mailbox may be about to create entries, and the mutation that
  compensates it must stay ordered behind it), and no manifest log on disk
  (a restarting node's entries live there until recovery replays them, and
  fast-pathing a gating claim in that window would falsely ack it).
  """
  @spec apply_replica_mutation(
          atom(),
          Store.table_ref(),
          :claim | :retire | :drop | :release | :reconciled,
          map(),
          term()
        ) :: :ok | {:error, term()}
  def apply_replica_mutation(name, table_ref, op, args, epoch)
      when op in [:claim, :retire, :drop, :release, :reconciled] do
    with {:ok, runtime} <- runtime(name),
         :ok <- replica_epoch_check(name, epoch) do
      if holds_nothing?(runtime, table_ref) do
        :ok
      else
        apply_held_mutation(runtime, table_ref, op, args)
      end
    end
  catch
    :exit, {:noproc, _call} -> {:error, :buffer_unavailable}
  end

  defp holds_nothing?(runtime, table_ref) do
    HotManifest.empty?(runtime.manifest, table_ref) and
      running_buffer(runtime, table_ref) == {:error, :noproc} and
      not log_on_disk?(runtime, table_ref)
  end

  defp log_on_disk?(runtime, table_ref) do
    case HotManifest.log_path(runtime.manifest, table_ref) do
      {:ok, path} -> File.exists?(path)
      {:error, _reason} -> false
    end
  end

  defp apply_held_mutation(runtime, table_ref, op, args) do
    with {:ok, buffer} <- buffer(runtime, table_ref) do
      TableBuffer.apply_replica_mutation(buffer, op, args, runtime.control_timeout_ms)
    end
  end

  defp replica_epoch_check(name, epoch) do
    local = RingEpoch.current_epoch(name)

    if is_integer(local) and is_integer(epoch) and epoch < local do
      {:error, {:stale_epoch, local}}
    else
      :ok
    end
  end

  @doc """
  Every micro-segment this node holds for a table.
  """
  @spec hot_manifest(atom(), Store.table_ref()) :: {:ok, [Entry.t()]} | {:error, term()}
  def hot_manifest(name, table_ref) do
    with {:ok, runtime} <- runtime(name),
         :ok <- settle(runtime, table_ref) do
      {:ok, HotManifest.entries(runtime.manifest, table_ref)}
    end
  end

  @doc """
  Returns once the manifest shows every row that was acked before the call.

  A commit of packed columns is acked from the table's commit log, before a
  micro-segment holds its rows
  (`Smolquery.BufferService.TableBuffer.CommitLog`). Every read of a whole
  manifest starts here, so a row stays queryable once it is acked. A read of
  named segments does not need it: a read of the whole named them. For a table
  without such rows it is one registry lookup and one atomic read. A table
  whose buffer is gone may have left a log behind, so its directory is listed,
  and a log found there starts the buffer, which recovers it.

  A buffer that dies is in the registry for a moment longer, and one can die
  while this waits for it. The table is then looked up again, as often as a
  write looks for its buffer. A buffer that is there and does not answer within
  the runtime's `control_timeout_ms` is not asked twice.
  """
  @spec settle(Runtime.t(), Store.table_ref()) :: :ok | {:error, term()}
  def settle(%Runtime{} = runtime, table_ref), do: settle(runtime, table_ref, @retries)

  @spec settle(Runtime.t(), Store.table_ref(), non_neg_integer()) :: :ok | {:error, term()}
  defp settle(runtime, table_ref, retries) do
    case load(runtime, table_ref) do
      nil ->
        if CommitLog.any?(runtime, table_ref), do: recover_logged(runtime, table_ref), else: :ok

      load ->
        if Load.logged?(load), do: land_logged(runtime, table_ref), else: :ok
    end
  catch
    :exit, {:timeout, _call} ->
      {:error, :buffer_unavailable}

    :exit, _reason when retries == 0 ->
      {:error, :buffer_unavailable}

    :exit, _reason ->
      Process.sleep(@retry_interval_ms)

      settle(runtime, table_ref, retries - 1)
  end

  # The supervisor starts one child at a time, so its answer comes after the
  # recovery of a buffer that somebody else is starting, and the committer is there.
  @spec recover_logged(Runtime.t(), Store.table_ref()) :: :ok | {:error, term()}
  defp recover_logged(runtime, table_ref) do
    with {:ok, _buffer} <- start_buffer(runtime, table_ref), do: land_logged(runtime, table_ref)
  end

  @spec land_logged(Runtime.t(), Store.table_ref()) :: :ok
  defp land_logged(runtime, table_ref) do
    runtime |> Runtime.committer_via(table_ref) |> Committer.sync(runtime.control_timeout_ms)
  end

  @doc """
  The sealed-segment keys of the table's release tombstones (T-386).

  What the compactor asks before it merges: a registered segment under a
  tombstoned key is a released claim's orphan awaiting reconciliation, and
  folding it into a merged segment would bake its rows in past the
  reconciler's reach.
  """
  @spec tombstones(atom(), Store.table_ref()) :: {:ok, [String.t()]} | {:error, term()}
  def tombstones(name, table_ref) do
    with {:ok, runtime} <- runtime(name) do
      {:ok,
       runtime.manifest
       |> HotManifest.tombstones(table_ref)
       |> Enum.flat_map(& &1.keys)}
    end
  end

  @doc """
  Stamps segments as sealed at the catalog snapshot a sealer committed them in.

  A buffer dying between the lookup and the call comes back as
  `{:error, :buffer_unavailable}` rather than an exit — retire is idempotent, so
  the sealer just retries. The call waits the runtime's `control_timeout_ms`,
  the budget the caller's transport waits, and a retire that outlasts it is
  `{:error, {:retire_timed_out, ms}}` rather than an exit (T-459); the buffer
  may still commit that retire once it gets to it, which a retry finds as
  `:ok`.
  """
  @spec retire(atom(), Store.table_ref(), [String.t()], non_neg_integer(), [String.t()] | nil) ::
          :ok | {:error, term()}
  def retire(name, table_ref, ids, snapshot, keys \\ nil) do
    with {:ok, runtime} <- runtime(name),
         {:ok, buffer} <- buffer(runtime, table_ref) do
      TableBuffer.retire(buffer, ids, snapshot, keys, runtime.control_timeout_ms)
    end
  catch
    :exit, {:noproc, _call} ->
      {:error, :buffer_unavailable}

    :exit, {:timeout, {GenServer, :call, [_buffer, {:retire, _ids, _snapshot, _keys}, ms]}} ->
      {:error, {:retire_timed_out, ms}}
  end

  @doc """
  Clears a released claim's tombstone, on the storage side's confirmation that
  no segment under `keys` stays registered (T-386).
  """
  @spec release_reconciled(atom(), Store.table_ref(), [String.t()]) :: :ok | {:error, term()}
  def release_reconciled(name, table_ref, keys) do
    with {:ok, runtime} <- runtime(name),
         {:ok, buffer} <- buffer(runtime, table_ref) do
      TableBuffer.release_reconciled(buffer, keys, runtime.control_timeout_ms)
    end
  catch
    :exit, {:noproc, _call} -> {:error, :buffer_unavailable}
  end

  @doc """
  Flushes a table's accumulator without waiting out the interval.

  A table with no buffer running has nothing accumulated, so this never starts
  one — starting a buffer means a full manifest recovery, all to flush an empty
  accumulator.
  """
  @spec flush(atom(), Store.table_ref()) :: :ok | {:error, term()}
  def flush(name, table_ref) do
    with {:ok, runtime} <- runtime(name),
         {:ok, buffer} <- running_buffer(runtime, table_ref) do
      TableBuffer.flush(buffer)
    else
      {:error, :noproc} -> :ok
      {:error, reason} -> {:error, reason}
    end
  catch
    :exit, {:noproc, _call} -> :ok
  end

  @doc """
  The unsealed depth of `table_refs` on this node, summed, split by whether
  this node owns each ref: `owned`, and `held`, what it holds for refs it
  does not own (a follower's copies, or a tail adopted after a ring
  change). One counter lookup per ref (`HotManifest.depth/2`).
  """
  @spec depths(atom(), [Store.table_ref()]) ::
          {:ok, %{owned: HotManifest.depth(), held: HotManifest.depth()}} | {:error, term()}
  def depths(name, table_refs) do
    with {:ok, runtime} <- runtime(name) do
      {owned, held} = Enum.split_with(table_refs, &RingEpoch.owner?(name, &1))

      {:ok, %{owned: summed_depth(runtime, owned), held: summed_depth(runtime, held)}}
    end
  end

  defp summed_depth(runtime, table_refs) do
    Enum.reduce(table_refs, %{entries: 0, bytes: 0}, fn table_ref, acc ->
      depth = HotManifest.depth(runtime.manifest, table_ref)
      %{entries: acc.entries + depth.entries, bytes: acc.bytes + depth.bytes}
    end)
  end

  @doc """
  Force-seals `table_ref` on this node, its ring owner, and waits until every
  row it held at the call is sealed (`Smolquery.BufferService.ForceSeal.table/3`).
  """
  @spec force_seal(atom(), Store.table_ref(), keyword()) ::
          {:ok, ForceSeal.report()} | {:error, term()}
  def force_seal(name, table_ref, opts) do
    with {:ok, runtime} <- runtime(name), do: ForceSeal.table(runtime, table_ref, opts)
  end

  @doc """
  Force-seals every table this node owns, and waits for each
  (`Smolquery.BufferService.ForceSeal.owned/2`).
  """
  @spec force_seal_owned(atom(), keyword()) ::
          {:ok, %{sealed: [ForceSeal.report()], timed_out: [ForceSeal.report()]}}
          | {:error, term()}
  def force_seal_owned(name, opts) do
    with {:ok, runtime} <- runtime(name), do: {:ok, ForceSeal.owned(runtime, opts)}
  end

  defp deliver(runtime, table_ref, schema, payload, byte_size, batch_id, retries) do
    case buffer(runtime, table_ref) do
      {:ok, buffer} ->
        admit_and_write(runtime, table_ref, buffer, schema, payload, byte_size, batch_id)

      {:error, :noproc} ->
        retry(runtime, table_ref, schema, payload, byte_size, batch_id, retries)

      {:error, reason} ->
        {:error, reason}
    end
  catch
    :exit, {:noproc, _call} ->
      retry(runtime, table_ref, schema, payload, byte_size, batch_id, retries)
  end

  defp admit_and_write(runtime, table_ref, buffer, schema, payload, byte_size, batch_id) do
    load = load(runtime, table_ref)
    count = payload_count(payload)

    case Load.admit(load, count, runtime.ack_budget_ms) do
      :ok ->
        Load.enter(load, count)

        case buffer_write(buffer, runtime, schema, payload, byte_size, batch_id) do
          {:ok, ack} ->
            {:ok, ack}

          # The flush found rows this body's schema refuses. Its valid rows are in
          # the segment that committed, so this is a partial success, exactly as
          # the JSON route reports one.
          {:ok, ack, errors} ->
            {:ok, ack, errors}

          # Nothing in this body survived, so nothing was made durable for it.
          # No `Load.leave/2` here: the rows were accumulated, so the commit's
          # own `Load.drained/2` already removed them — leaving too would drive
          # the meter negative, the one drift direction admission cannot absorb.
          {:invalid, errors} ->
            {:invalid, errors}

          {:duplicate, ack} ->
            Load.leave(load, count)
            deduped(count)

            {:ok, ack}

          # It joined a whole-request batch the flush refused, so nothing was
          # accumulated for it and nothing drained it (T-474).
          {:duplicate_invalid, errors} ->
            Load.leave(load, count)

            {:invalid, errors}

          {:error, reason} ->
            Load.leave(load, count)

            {:error, reason}
        end

      {:error, reason} ->
        :telemetry.execute(
          [:smolquery, :buffer, :admission],
          %{rows: count},
          %{outcome: :refused}
        )

        {:error, reason}
    end
  end

  defp buffer_write(buffer, runtime, schema, {:whole, payload}, byte_size, batch_id) do
    TableBuffer.write_whole(
      buffer,
      schema,
      payload,
      byte_size,
      runtime.write_timeout_ms,
      batch_id
    )
  end

  defp buffer_write(buffer, runtime, schema, rows, _byte_size, batch_id) when is_list(rows) do
    TableBuffer.write(buffer, schema, rows, runtime.write_timeout_ms, batch_id)
  end

  defp buffer_write(buffer, runtime, schema, {:ndjson, body, count}, byte_size, batch_id) do
    TableBuffer.write_ndjson(
      buffer,
      schema,
      body,
      count,
      byte_size,
      runtime.write_timeout_ms,
      batch_id
    )
  end

  defp buffer_write(buffer, runtime, schema, {:columns, columns}, byte_size, batch_id) do
    TableBuffer.write_columns(
      buffer,
      schema,
      columns,
      byte_size,
      runtime.write_timeout_ms,
      batch_id
    )
  end

  defp deduped(count) do
    :telemetry.execute([:smolquery, :buffer, :dedup], %{rows: count}, %{})
  end

  @spec load(Runtime.t(), Store.table_ref()) :: Load.t() | nil
  defp load(runtime, table_ref) do
    case Registry.lookup(Runtime.registry(runtime.name), table_ref) do
      [{_pid, load_or_unpublished}] -> load_or_unpublished
      [] -> nil
    end
  end

  defp retry(_runtime, _table_ref, _schema, _payload, _byte_size, _batch_id, 0),
    do: {:error, :buffer_unavailable}

  defp retry(runtime, table_ref, schema, payload, byte_size, batch_id, retries) do
    Process.sleep(@retry_interval_ms)

    deliver(runtime, table_ref, schema, payload, byte_size, batch_id, retries - 1)
  end

  defp runtime(name) do
    with {:ok, runtime} <- Runtime.fetch(name),
         true <- is_pid(Process.whereis(Runtime.manifest(runtime.name))) do
      {:ok, runtime}
    else
      _unavailable -> {:error, :buffer_service_unavailable}
    end
  end

  defp buffer(runtime, table_ref) do
    case running_buffer(runtime, table_ref) do
      {:ok, pid} -> {:ok, pid}
      {:error, :noproc} -> start_buffer(runtime, table_ref)
    end
  end

  defp running_buffer(runtime, table_ref) do
    case Registry.lookup(Runtime.registry(runtime.name), table_ref) do
      [{pid, _value}] -> if Process.alive?(pid), do: {:ok, pid}, else: {:error, :noproc}
      [] -> {:error, :noproc}
    end
  end

  defp start_buffer(runtime, table_ref) do
    supervisor = {:via, PartitionSupervisor, {Runtime.buffers(runtime.name), table_ref}}
    spec = {TableBuffer, runtime: runtime, table_ref: table_ref}

    case DynamicSupervisor.start_child(supervisor, spec) do
      {:ok, pid} -> {:ok, pid}
      {:error, {:already_started, pid}} -> {:ok, pid}
      {:error, reason} -> {:error, reason}
    end
  end
end
