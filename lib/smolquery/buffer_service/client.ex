defmodule Smolquery.BufferService.Client do
  @moduledoc """
  The only way in or out of the buffer service.

  Every other service reaches the hot tier through these functions and nothing
  else — no `GenServer.call` into a `TableBuffer`, no `Registry` lookup, no ETS
  read. That rule is what makes splitting the buffer service into its own
  deployment a config change rather than a rewrite.

  This module does one thing: resolve which node owns a table and hand the call to
  a transport. It holds no hot-tier logic — that is
  `Smolquery.BufferService.Endpoint`, which runs on the owning node. A caller
  cannot tell from the return value whether the work happened in this BEAM or
  across the cluster, which is the point.

  ## Ownership routes, it does not refuse

  A table belongs to exactly one buffer node, and a call for a table this node
  does not own is *forwarded* rather than rejected. Callers should not have to
  know the ring exists; `Smolquery.BufferService.Routing` answers ownership even
  on a node that runs no buffer at all, which is what lets a query node ask a
  buffer node for a hot manifest.

  ## Bulk and control travel separately

  Forward-batches go on a `{:bulk, table_ref}` channel and metadata on
  `:control`, so a manifest read a planner is waiting on does not queue behind
  a stream of writes, and one table's writes do not queue behind another's.
  See `Smolquery.BufferService.Transport` for why that split has to be explicit.

  ## The batch carries its schema

  The buffer service never reads the catalog, so it cannot look a table's schema
  up; the ingest edge validated against the catalog before forwarding and passes
  what it validated.

  ## Usage

      batch = %{schema: schema, rows: [%{"id" => 1}]}

      {:ok, ack} = Smolquery.BufferService.Client.write_batch(Smolquery.BufferService, table, batch)
      #=> {:ok, %{segment_id: "01K...", row_count: 1}}

  """

  alias Smolquery.BufferService.Endpoint
  alias Smolquery.BufferService.ForceSeal
  alias Smolquery.BufferService.HotManifest
  alias Smolquery.BufferService.HotManifest.Entry
  alias Smolquery.BufferService.Routing
  alias Smolquery.BufferService.TableBuffer
  alias Smolquery.BufferService.Transport
  alias Smolquery.Segments.Store

  @type batch :: Endpoint.batch()

  @default_force_timeout_ms 60_000
  @force_margin_ms 5_000

  @doc """
  Writes a forward-batch, returning once its rows are durable and queryable.

  The instance name is always explicit — a defaulted leading argument here would
  make `write_batch(table, batch)` and `write_batch(name, table)` impossible to
  tell apart, which has already cost this codebase a bug once in
  `Smolquery.Engine`.

  Errors a caller must expect:

    * `{:error, :buffer_full}` — shed load; the ingest edge turns this into a 429
    * `{:error, {:backlog_full, refusal}}` — the node's unsealed hot tier is at
      its ceiling (`Smolquery.BufferService.Backlog`, T-457); the refusal
      names the table and the depth, and the ingest edge turns it into a 429
    * `{:error, :buffer_service_unavailable}` — the owner does not run the
      `:buffer` role
    * `{:error, :draining}` — the owner is mid-drain (Milestone 8 L4); the
      ring has not moved yet, but this node has already stopped taking new
      writes for tables it owns, so a retry should expect the owner to
      change
    * `{:error, :not_owner | :ownership_settling | :ring_config_stale}` —
      the epoch fence refused the write (T-92,
      `Smolquery.BufferService.RingEpoch`): the node this call routed to is
      not the owner at the current ring epoch, just became the owner and is
      waiting out the previous owner's lease, or cannot verify its own lease.
      All three are retryable the way `:draining` is; routing catches up
      within an `epoch_refresh_ms`
    * `{:error, {:badrpc | :badtcp, reason}}` — the owner could not be reached

  `{:badrpc, :timeout}` is ambiguous: the call may have reached the owner and
  committed after the deadline. A batch carrying a `:batch_id` idempotency
  key makes the retry safe — the owner answers a committed id with the
  original ack instead of writing again (T-41), and the dedup record is
  fsynced in the manifest entry, so it survives a restart. What it survives
  *across an owner move* depends on the replicator (T-96) and on the kind of
  move: under `Smolquery.BufferService.Replicator.SegmentShipping` the entry
  — batch ids included — is on every follower before the ack, and an owner
  *loss* promotes a follower, so a retry against the promoted owner is
  answered with the original ack; this also covers a flush the caller saw
  *fail* after a follower had already applied it (the compensating drop can
  be lost with the owner), where the retry is answered from the surviving
  copy and the rows exist once. A node *joining* the ring is the move dedup
  does not survive: the joiner takes over its key range holding neither
  entries nor batch ids (nothing backfills), so a retry that routes to it
  commits again. Single-copy (`Replicator.None`), the record lives only on
  the owner, and across any owner move a `:batch_id` batch is at-least-once
  like any other.
  """
  @spec write_batch(atom(), Store.table_ref(), batch()) ::
          {:ok, TableBuffer.ack()}
          | {:ok, TableBuffer.ack(), [TableBuffer.row_errors()]}
          | {:invalid, [TableBuffer.row_errors()]}
          | {:error, term()}
  def write_batch(name, table_ref, batch) do
    routing = Routing.resolve(name)
    owner = Routing.owner(routing, table_ref)
    transport = Routing.transport(routing, owner)

    Transport.invoke(
      transport,
      owner,
      {:bulk, table_ref},
      :write_batch,
      [name, table_ref, batch],
      timeout(routing, :write)
    )
  end

  @doc """
  The table's hot manifest — every micro-segment its owner holds for it.

  Entries carry the flush-time min-max stats a planner prunes on, and the
  `claim_keys` that make the seal handoff exactly-once. Applying that rule is the
  planner's job: at catalog snapshot `S`, include an entry only if it has no claim,
  or its claim's keys are not all registered by `S`.
  """
  @spec hot_manifest(atom(), Store.table_ref()) :: {:ok, [Entry.t()]} | {:error, term()}
  def hot_manifest(name, table_ref) do
    route(name, :control, :hot_manifest, [name, table_ref], table_ref, :control)
  end

  @doc """
  The sealed-segment keys of the table's release tombstones (T-386), from the
  ring's current owner.
  """
  @spec tombstones(atom(), Store.table_ref()) :: {:ok, [String.t()]} | {:error, term()}
  def tombstones(name, table_ref) do
    route(name, :control, :tombstones, [name, table_ref], table_ref, :control)
  end

  @doc """
  Stamps `ids` as sealed at the catalog snapshot a sealer committed them in.

  Idempotent in every direction a crashed sealer can retry from: ids already
  sealed, and ids the grace-period sweep has since deleted, are both `:ok`. The
  segments stay readable until the grace period expires, because a query planned
  at an older snapshot is still entitled to them.
  """
  @spec retire(atom(), Store.table_ref(), [String.t()], non_neg_integer(), [String.t()] | nil) ::
          :ok | {:error, term()}
  def retire(name, table_ref, ids, snapshot, keys \\ nil) do
    route(name, :control, :retire, [name, table_ref, ids, snapshot, keys], table_ref, :control)
  end

  @doc """
  `retire/4`, pinned to the node holding the entries rather than routed to the
  ring's current owner.

  The sealer's path (Milestone 8 L6): a claim's `:origin` names where its
  micro-segments physically live, and a ring change between signal and seal
  means the ring owner and the holder are different nodes. `nil` falls back to
  ring routing, for claims that carry no origin.
  """
  @spec retire_at(
          node() | nil,
          atom(),
          Store.table_ref(),
          [String.t()],
          non_neg_integer(),
          [String.t()] | nil
        ) :: :ok | {:error, term()}
  def retire_at(node, name, table_ref, ids, snapshot, keys \\ nil)

  def retire_at(nil, name, table_ref, ids, snapshot, keys),
    do: retire(name, table_ref, ids, snapshot, keys)

  def retire_at(node, name, table_ref, ids, snapshot, keys),
    do: invoke_at(node, name, :retire, [name, table_ref, ids, snapshot, keys])

  @doc """
  Confirms a released claim's reconciliation, clearing its tombstone (T-386).

  The storage side calls this after verifying no segment under `keys` stays
  registered in the catalog — any orphan was dropped first. Routed to the
  ring's current owner.
  """
  @spec release_reconciled(atom(), Store.table_ref(), [String.t()]) :: :ok | {:error, term()}
  def release_reconciled(name, table_ref, keys) do
    route(name, :control, :release_reconciled, [name, table_ref, keys], table_ref, :control)
  end

  @doc """
  `release_reconciled/3`, pinned to the node holding the tombstone rather than
  routed to the ring's current owner — the same origin-pinning `retire_at/6`
  applies, for the same reason.
  """
  @spec release_reconciled_at(node() | nil, atom(), Store.table_ref(), [String.t()]) ::
          :ok | {:error, term()}
  def release_reconciled_at(nil, name, table_ref, keys),
    do: release_reconciled(name, table_ref, keys)

  def release_reconciled_at(node, name, table_ref, keys),
    do: invoke_at(node, name, :release_reconciled, [name, table_ref, keys])

  @doc """
  Flushes a table's accumulator now.

  For a caller that needs the tail durable without waiting out the interval — a
  test, or a drain before shutdown. Ordinary writes should let group commit do its
  job. A table with no buffer running has nothing accumulated, so flushing it is
  `:ok` rather than an error.
  """
  @spec flush(atom(), Store.table_ref()) :: :ok | {:error, term()}
  def flush(name, table_ref) do
    route(name, :control, :flush, [name, table_ref], table_ref, :control)
  end

  @doc """
  The unsealed depth of `table_refs` on every buffer node at once, each
  summed and split into what the node owns and what it holds for others
  (`Smolquery.BufferService.Endpoint.depths/2`, PL-84 D3). A table's rows
  are unsealed until every node says zero of both: an owner's tail, and a
  former owner's tail after a ring change.
  """
  @spec depths(atom(), [Store.table_ref()]) ::
          %{
            node() =>
              {:ok, %{owned: HotManifest.depth(), held: HotManifest.depth()}} | {:error, term()}
          }
  def depths(name, table_refs) do
    routing = Routing.resolve(name)

    routing
    |> Routing.nodes()
    |> Task.async_stream(
      &{&1, invoke(routing, &1, :control, :depths, [name, table_refs], :control)},
      ordered: false,
      timeout: :infinity
    )
    |> Map.new(fn {:ok, answer} -> answer end)
  end

  @doc """
  Seals everything the buffer holds for `table_ref` now, and answers once it
  is sealed and registered in the catalog (PL-84 D1).

  The call runs on the table's ring owner
  (`Smolquery.BufferService.ForceSeal.table/3`). `:timeout_ms` bounds the
  wait (default #{@default_force_timeout_ms}); past it the answer is
  `{:error, {:seal_timeout, report}}` and the seals go on in the background.
  A ring change during the call answers `{:error, :not_owner}`: call again.
  """
  @spec force_seal(atom(), Store.table_ref(), keyword()) ::
          {:ok, ForceSeal.report()} | {:error, term()}
  def force_seal(name, table_ref, opts \\ []) do
    routing = Routing.resolve(name)
    opts = Keyword.put_new(opts, :timeout_ms, @default_force_timeout_ms)

    owner = Routing.owner(routing, table_ref)

    measured_force(:table, fn ->
      invoke_force(routing, owner, :force_seal, [name, table_ref], opts)
    end)
  end

  @doc """
  Seals everything every buffer node holds for the tables it owns, on all
  nodes at once, and answers each node's result: its tables sealed and timed
  out, or the error that kept it from answering.

  A node that fails does not stop the others.
  """
  @spec force_seal_all(atom(), keyword()) :: %{node() => {:ok, map()} | {:error, term()}}
  def force_seal_all(name, opts \\ []) do
    routing = Routing.resolve(name)
    opts = Keyword.put_new(opts, :timeout_ms, @default_force_timeout_ms)

    measured_force(:all, fn ->
      routing
      |> Routing.nodes()
      |> Task.async_stream(
        &{&1, invoke_force(routing, &1, :force_seal_owned, [name], opts)},
        ordered: false,
        timeout: :infinity
      )
      |> Map.new(fn {:ok, answer} -> answer end)
    end)
  end

  @doc """
  The node owning `table_ref`.
  """
  @spec owner(atom(), Store.table_ref()) :: node()
  def owner(name, table_ref), do: name |> Routing.resolve() |> Routing.owner(table_ref)

  @doc """
  Every node the ring currently names.

  What the query planner fans hot-manifest fetches out over (Milestone 8 L5):
  asking every member rather than only a table's current owner is what keeps
  acked rows visible while a ring change moves ownership away from the node
  still holding them.
  """
  @spec nodes(atom()) :: [node()]
  def nodes(name), do: name |> Routing.resolve() |> Routing.nodes()

  @doc """
  Every node a hot-manifest fetch must reach — `nodes/1` plus the nodes the
  deployment expects in the ring.

  What the planner fans out over, and deliberately not what writes route on. See
  `Smolquery.BufferService.Routing.manifest_nodes/1`: a crashed node leaves `:pg`
  exactly the way a drained one does, so a reader that asks only the live ring
  counts a crashed owner's tables short instead of failing (T-94).
  """
  @spec manifest_nodes(atom()) :: [node()]
  def manifest_nodes(name), do: Routing.manifest_nodes(name)

  @doc """
  How many of `manifest_nodes/1` a reader may fail to reach and still answer
  completely — `replication_factor - 1` under segment shipping, zero
  single-copy. See `Smolquery.BufferService.Routing.absence_tolerance/1`.
  """
  @spec absence_tolerance(atom()) :: non_neg_integer()
  def absence_tolerance(name), do: Routing.absence_tolerance(name)

  defp invoke_at(node, name, function, args),
    do: name |> Routing.resolve() |> invoke(node, :control, function, args, :control)

  defp route(name, channel, function, args, table_ref, timeout_kind) do
    routing = Routing.resolve(name)

    invoke(routing, Routing.owner(routing, table_ref), channel, function, args, timeout_kind)
  end

  defp invoke(routing, node, channel, function, args, timeout_kind) do
    transport = Routing.transport(routing, node)

    Transport.invoke(transport, node, channel, function, args, timeout(routing, timeout_kind))
  end

  defp invoke_force(routing, node, function, args, opts) do
    timeout = Keyword.fetch!(opts, :timeout_ms) + routing.write_timeout_ms + @force_margin_ms

    invoke(routing, node, :control, function, args ++ [opts], timeout)
  end

  defp measured_force(scope, call) do
    started = System.monotonic_time(:microsecond)
    answer = call.()

    :telemetry.execute(
      [:smolquery, :force, :flush],
      %{duration_us: System.monotonic_time(:microsecond) - started},
      %{scope: scope, result: force_result(answer)}
    )

    answer
  end

  defp force_result({:ok, _report}), do: :ok
  defp force_result({:error, {:seal_timeout, _report}}), do: :timeout
  defp force_result({:error, _reason}), do: :error

  defp force_result(%{} = by_node) do
    cond do
      Enum.any?(by_node, &match?({_node, {:error, _reason}}, &1)) -> :error
      Enum.any?(by_node, &match?({_node, {:ok, %{timed_out: [_ | _]}}}, &1)) -> :timeout
      true -> :ok
    end
  end

  defp timeout(routing, :write), do: routing.write_timeout_ms
  defp timeout(routing, :control), do: routing.control_timeout_ms
  defp timeout(_routing, ms) when is_integer(ms), do: ms
end
