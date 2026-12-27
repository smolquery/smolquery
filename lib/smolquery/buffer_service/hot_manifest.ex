defmodule Smolquery.BufferService.HotManifest do
  @moduledoc """
  What the hot tier holds, and the record that survives a crash.

  The manifest is the authority on which micro-segments a buffer node has acked.
  Not the store's contents — a segment can exist in the store and never have been
  acknowledged to anyone — and not a process's memory, which a restart loses. The
  authority is a per-table append-only log, fsynced before any caller is told
  their rows are durable.

  ## The commit point

  `add/3` appends the entry to the table's log and fsyncs it *before* the entry
  becomes visible in ETS. That ordering is the whole durability contract:
  everything a caller can observe — a manifest read, a query, an ack — happens
  strictly after the record is on disk. A crash anywhere earlier leaves a segment
  in the store that nobody was promised.

  ## Which is why an unlogged segment is deleted, not adopted

  Recovery replays the log and then reconciles against `Store.list/2`, in both
  directions:

    * a segment in the store with no log record was never acked, so the client
      saw a failure and is entitled to retry — **adopting it would double-count
      the batch**, so it is deleted
    * a log record whose segment is gone from the store is unreadable, so it is
      dropped from the manifest and the log reconciled

  The second case is how a crash between `drop/3`'s store delete and its log
  append heals itself. Neither rule mentions a filesystem, which is why they
  survive the hot tier moving to an object store.

  ## Claims: the log is also what makes sealing exactly-once

  Before a sealer is told a table is ready, the set it is being told about is
  frozen into the log as a `claim` — the micro-segment ids, and the key(s) of the
  sealed segment they will become. Two properties follow, and the seal handoff
  needs both:

    * **the input set never moves.** A sealer answering a repeated signal, or
      retrying after either side crashed, merges exactly the ids the claim names.
      Rows that landed since wait for the next claim.
    * **the output is named before it is written**, deterministically from the
      inputs (`Smolquery.Segments.Id.derive/2`). So "did this merge already
      commit" is a question about catalog membership of a known key, not about
      timing — which is what lets a query planner exclude a micro-segment at the
      instant its rows appear in the sealed tier, with no window in between.

  A claim is live until every entry in it is sealed, which is what limits a table
  to one outstanding claim and makes recovery free: replaying the log restores it,
  so a restarted buffer re-signals the same set rather than inventing a new one.

  ## One writer per table, many readers

  Entries live in one ETS table per node, keyed `{table_ref, segment_id}`. Only
  the `TableBuffer` owning a table may call `add/4`, `retire/5`, `drop/4`,
  `recover/2`, or `compact/2` for it — that single-writer rule is what makes the
  log and ETS agree without a lock, and what keeps a compaction's rename from
  discarding a concurrent append. Reads (`entries/2`, `entry/3`) are free for
  anyone, which is what keeps `HotServer` and the query path off the flush path.
  ETS does not enforce this; the call graph does.

  The single writer is also why appends can go through a held file descriptor:
  `open_log/2` opens a table's log once, and every mutation takes the handle as
  an optional last argument. Reopening the file around each append costs more
  than the write and the fsync together (measured ~1.0 ms against ~0.3 ms), and
  every group commit pays exactly one append. The handle is bound to the log's
  current file, so a caller that runs `compact/2` — which renames a fresh file
  into place — must close and reopen; appending through the old handle would
  write to the unlinked inode and silently lose records.

  A torn final log line is expected rather than exceptional: a crash mid-append
  leaves a partial write, and fsync makes everything before it good. A record
  missing its newline was never fully synced, so no caller was acked on it.
  Recovery therefore truncates the log back to its last complete line — merely
  tolerating the torn tail would let the next append concatenate onto it and
  garble a line mid-log — and refuses an unparseable line anywhere *else*, which
  would mean real corruption.

  The fsync covers the log file's contents, not its directory entry, the same
  accepted window `Smolquery.Segments.Store.Local` documents for segments. A table's very first
  record can in principle vanish with its file on a hard power cut; from the
  second append on, the directory entry is old metadata.

  Recovery also never empties a table's index on the way to rebuilding it. It
  inserts the recovered entries first and only then removes what is no longer
  live, so a reader mid-recovery sees the right set or briefly a superset of it —
  never nothing. Clearing first would let a query plan against an empty hot tier
  while a buffer restarted and quietly return incomplete results.

  ## What a scanning read costs, and how to see it

  Four reads walk a table's index rather than resolving one key: `entries/2`
  serving the whole manifest over HTTP, `newest/4` serving one newest-first
  page of it, `pending/3` deciding what to claim, and `retired_before/3` on
  every reap. Each emits `[:smolquery, :hot_manifest, :read]` with its
  duration and the entries it answered with, labelled by `op`, and so does
  the O(1) `live_claim/2` (T-318).

  That is the seam because it is caller-agnostic. The same index backs the
  sealer, the query planner and the buffer's own write path, and "which read is
  spending the node" is not answerable from any one of them.
  `read_entries_total{op="entries"}` over that op's read count is the mean
  unsealed backlog depth; the same ratio at `op="live_claim"` is the mean claim
  size.

  `entry/3`, `batch_ack/3` and `live_claim/2` look up full keys and are not
  instrumented — they run per segment request or per maintenance tick, and a
  counter per lookup would cost more than the lookup.

  ## The reaper reads its own index

  `retired_before/3` answers from a second `:ordered_set` keyed
  `{table_ref, retired_at, id}`, walked from the front and stopped at the first
  key at or past the cutoff. Because the key *is* what the query filters on, the
  matching entries are a prefix by construction — there is no invariant about
  entry ordering to hold or break.

  An earlier version walked the entries table instead and stopped at the first
  entry that was not reapable, on the argument that entries retire oldest-first.
  That argument only holds on the node that claims. A follower or ex-owner that
  missed a best-effort `claim` fan-out keeps an entry unsealed forever, and the
  walk stopped there permanently, leaking the index, the segments and the batch
  index behind it (T-318 review).

  ## How the index shrinks, and how to tell whether it is

  In steady state an entry leaves through `drop/4`, whose only routine caller is
  the buffer's reaper — it drops entries whose `retired_at` is older than
  `retire_grace_ms`. So the lifecycle is

      add -> claim -> sealer retires -> wait retire_grace_ms -> reap -> deleted

  Two other paths remove entries, and neither is steady state: `drop/4` is also
  called by a replica mirroring its owner and by the committer compensating a
  failed replication, and `replace/3` drops what recovery no longer finds in the
  log. All of them are counted.

  Two things follow, and `[:smolquery, :hot_manifest, :change]` is how an
  operator sees both (T-320). It carries the entries added, retired, reaped and
  recovered, so:

    * `added + recovered - reaped` is the resident entry count — the index's real
      size. `recovered` counts only what a recovery actually restored, because
      the index outlives the `TableBuffer` and a restart re-runs `recover/2` over
      a table that is usually still populated
    * `retired` falling behind `added` means sealing is not keeping up, which is
      the one condition under which nothing is ever reaped and the index grows
      without bound
    * `reaped` falling behind `retired` means the reaper is, which the grace
      window makes normal for `retire_grace_ms` and abnormal after

  Even when sealing keeps up there is a resident floor of roughly
  `flush_rate x retire_grace_ms / 1000` entries — the flush rate times the
  grace window in seconds, because the grace window holds them.
  `max_buffered_rows` and `max_buffered_bytes` bound the accumulator, not
  this. What bounds the index is the ingest valve (T-457): `depth/2` keeps
  the unsealed entries and bytes per table and per node as O(1) counters,
  and `Smolquery.BufferService.Backlog` refuses a commit once the node's
  count reaches `backlog_max_entries`, which is derived from the container's
  memory limit so a node can always adopt what it holds after a restart.

  ## What the ids of the batches cost

  Every batch with an id adds a row to the batch index, `{key, segment}` with
  two 128-bit integers, which is 112 bytes, and its id to the packed
  `batch_ids` of the entry, which is 35 bytes for 64 hex characters
  (`Smolquery.BufferService.HotManifest.BatchIds`). Both stay until the entry is
  reaped, so a node holds about `batches a second x (seconds until the seal +
  retire_grace_ms / 1000) x 150` bytes, or `batches a second x batch_id_keep_ms /
  1000 x 150` once `expire_batches/3` forgets them earlier.

  The row does not name the table or the text of the id, so it can only be found
  through its entry. That is why an entry leaves the entries table after its rows
  have left the batch index, never before, and why an entry that replaces one
  with other ids first forgets those. A row is deleted only if it names the same
  segment: a batch that failed to replicate and was sent again has its id in two
  entries, and the drop of the first must not forget the second.

  ## How the *log* shrinks, which is a different question (T-319)

  The index above shrinks. The log behind it did not: every mutation appends a
  line and nothing ever removed one, so a table's `manifest.log` grew with the
  node's lifetime write count rather than with the tail it describes. `drop/4`
  is itself an appended record, not a rewrite.

  That costs nothing on the commit path — an append through `held_fd/1` lands
  at the end of the file in O(1) whatever its length — and everything on
  recovery, which is the durability path: `recover/2` reads the whole file and
  replays every record. Measured on the sandbox, a buffer node held 814 MB of
  logs across 106 tables, **105 of them describing nothing at all**; the
  adopter replays all of it in `init/1` before the hot server listens, so a
  buffer pod took ~30 s to become Ready against ~3 s for storage.

  So the size of a table's log is tracked as it is appended to, and `compact/2`
  runs when the log has outgrown what a rewrite would cost:

    * `log_size/2` is an O(1) counter read, kept by `append/4` on every write
      and re-derived — never patched — whenever `compact/2` or `recover/2`
      establishes a new ground truth
    * `compaction_due?/4` compares the live size against the `baseline` the
      last compaction left behind. A table whose entries all sealed has a
      baseline near zero, so it compacts as soon as it passes the floor; a busy
      table carrying a real backlog has a large baseline and must grow by the
      whole ratio again, which is what stops a compaction storm at depth

  Both numbers live in one `{table_ref, bytes, baseline}` tuple in a table
  keyed by table ref alone, so the ceiling is a three-word tuple per table this
  node has ever written for — the same bound, and the same shape, as the
  live-claim cache below. Nothing in it grows with a table's traffic or its
  backlog.

  The trigger is deliberately not a timer: a time-based tick compacts idle
  tables for nothing and starves busy ones. It is measured against bytes
  actually appended, and it is checked on the maintenance tick, immediately
  after the reap that is the routine reason a log's live set shrinks.

  Because `compact/2` renames a fresh file into place, the caller holding the
  log open must close and reopen around it — see the single-writer rule below.
  `Smolquery.BufferService.TableBuffer.Committer.compact/2` is the one place
  that sequence lives.

  ## The live claim is cached, because the maintenance tick asks every commit

  `live_claim/2` used to derive its answer by scanning the table. It runs on
  every maintenance tick, which runs on every commit, so its cost grew with the
  unsealed backlog — and a deeper backlog is exactly when a buffer can least
  afford it (T-318). The answer now lives in a second ETS table, read by key.

  The cache follows two rules. A mutation that changes what a claim *is* —
  `freeze/5`, `release_live/5`, and recovery's `replace/3` — re-derives it
  from the entries table in full, so the stored value is the value a scan
  would produce. A mutation that only takes members *out* of a claim —
  `seal_all/5` on a retire, `delete_and_forget/4` on a drop — removes those
  ids from the claim's row by name and drops the row once empty
  (`unclaim/3`, T-459); the two agree because a claim's row holds exactly
  its unsealed members. The retire path also reads the cache: retiring one
  member of a claim retires the claim, and the other members come from the
  claim's row, one lookup per claim and one per id, never from a scan of the
  table's entries — on a partition holding 140,000 entries that scan copied
  every entry's stats out of ETS per retire, and the retire timed out.

  ## Usage

      manifest =
        Smolquery.BufferService.HotManifest.new(
          log_dir: "/var/lib/smolquery/buffer",
          store: Smolquery.Segments.Store.Local.new(dir: "/var/lib/smolquery/buffer")
        )

      {:ok, entry} = Smolquery.BufferService.HotManifest.add(manifest, {"analytics", "events"}, segment)
      Smolquery.BufferService.HotManifest.entries(manifest, {"analytics", "events"})

  """

  use GenServer

  alias Smolquery.BufferService.HotManifest.BatchIds
  alias Smolquery.BufferService.HotManifest.Entry
  alias Smolquery.Segments.Id
  alias Smolquery.Segments.Segment
  alias Smolquery.Segments.Store
  alias Smolquery.Telemetry

  @enforce_keys [:table, :log_dir, :store]
  defstruct [:table, :log_dir, :store, :batch_id_keep_ms]

  @type t :: %__MODULE__{
          table: atom(),
          log_dir: String.t(),
          store: Store.t(),
          batch_id_keep_ms: pos_integer() | nil
        }

  @type option ::
          {:name, atom()}
          | {:log_dir, String.t()}
          | {:store, Store.t()}
          | {:batch_id_keep_ms, pos_integer() | nil}

  @typedoc """
  A frozen set of micro-segment ids, and the sealed segment key(s) they become.
  """
  @type claim :: %{ids: [String.t()], keys: [String.t()]}

  @typedoc "Unsealed entries and their bytes, as `depth/2` counts them."
  @type depth :: %{entries: non_neg_integer(), bytes: non_neg_integer()}

  @typedoc """
  What a plan pinned at or after an entry's seal needs of it (`entries_at/4`):
  who it is, and the claim keys the membership rule rejects it by.
  """
  @type settled :: %{
          id: String.t(),
          sealed_at: non_neg_integer(),
          claim_keys: [String.t(), ...]
        }

  @typedoc """
  A released claim's output key(s) and the ids it covered, held until the
  release is reconciled against the catalog (T-386).
  """
  @type tombstone :: %{keys: [String.t()], ids: [String.t()]}

  @opaque log :: {:hot_log, :file.fd()}

  @log "manifest.log"
  @staged "manifest.log.staged"
  @records_a_write 500

  # `write_concurrency` is not optional here, it is the difference between a
  # node that keeps up and one that does not: every commit inserts, and a node
  # owns many table refs at once. Measured on an `ordered_set` holding 16,384
  # 32-column entries, 8 processes inserting under distinct table refs — 73,705
  # inserts/s without it against 909,556 with it, 12.3x (T-318). A single-writer
  # microbenchmark shows nothing, which is why one is not the evidence here.
  #
  # `:compressed` is deliberately absent. It is a real lever — the same table
  # measures 112.3 MiB plain against 45.3 MiB compressed — but it costs about
  # 1.8x on reads (a 1,024-entry claim read goes 2.9 ms to 5.3 ms), and the read
  # path is what the sealer and the query planner both sit on.
  @index_options [:public, read_concurrency: true, write_concurrency: true]

  @doc """
  A child spec identified by the manifest's name rather than the module.

  A node runs one manifest, but the name is what distinguishes it — so a
  supervisor can hold more than one without the ids colliding.
  """
  @spec child_spec([option()]) :: Supervisor.child_spec()
  def child_spec(opts) do
    %{id: Keyword.get(opts, :name, __MODULE__), start: {__MODULE__, :start_link, [opts]}}
  end

  @doc """
  Starts the process owning the node's manifest table.

  The table outlives any `TableBuffer`, so a buffer crash does not take the index
  with it. Recovery rebuilds a table's entries from its log regardless, which is
  what makes that merely an optimization rather than a correctness argument.
  """
  @spec start_link([option()]) :: GenServer.on_start()
  def start_link(opts \\ []) do
    name = Keyword.get(opts, :name, __MODULE__)

    GenServer.start_link(__MODULE__, name, name: name)
  end

  @impl GenServer
  def init(name) do
    :ets.new(name, @index_options ++ [:ordered_set, :named_table])
    :ets.new(batches(name), @index_options ++ [:set, :named_table])
    :ets.new(claims(name), @index_options ++ [:set, :named_table])
    :ets.new(retired(name), @index_options ++ [:ordered_set, :named_table])
    :ets.new(expiring(name), @index_options ++ [:ordered_set, :named_table])
    :ets.new(tombstones(name), @index_options ++ [:set, :named_table])
    :ets.new(owed(name), @index_options ++ [:set, :named_table])
    :ets.new(sizes(name), @index_options ++ [:set, :named_table])
    :ets.new(depths(name), @index_options ++ [:set, :named_table])

    {:ok, name}
  end

  @doc """
  A handle onto a started manifest.

  ## Options

    * `:name` — the name given to `start_link/1`
    * `:log_dir` (required) — directory the per-table logs live in. Local even
      when segments are not: the log is what makes an ack durable, so it stays on
      the node that gave the ack.
    * `:store` (required) — the store holding the segments the entries describe
    * `:batch_id_keep_ms` — how old an entry may get before its batch ids are
      forgotten (`expire_batches/3`). `nil`, the default, keeps them as long as
      the entry

  """
  @spec new([option()]) :: t()
  def new(opts) do
    %__MODULE__{
      table: Keyword.get(opts, :name, __MODULE__),
      log_dir: Keyword.fetch!(opts, :log_dir),
      store: Keyword.fetch!(opts, :store),
      batch_id_keep_ms: Keyword.get(opts, :batch_id_keep_ms)
    }
  end

  @doc """
  Opens a table's log for the appends its owner will make.

  For the process making every append — reopening the file around each one
  costs more than the append itself. See the moduledoc for the invalidation
  rule around `compact/2`.
  """
  @spec open_log(t(), Store.table_ref()) :: {:ok, log()} | {:error, term()}
  def open_log(%__MODULE__{} = manifest, table_ref) do
    with {:ok, path} <- log_path(manifest, table_ref) do
      case held_fd(path) do
        {:ok, fd} -> {:ok, {:hot_log, fd}}
        {:error, reason} -> {:error, {:log_open_failed, reason}}
      end
    end
  end

  @doc """
  Closes a held log.
  """
  @spec close_log(log()) :: :ok
  def close_log({:hot_log, fd}) do
    _closed = :file.close(fd)

    :ok
  end

  @doc """
  Records `segment` as part of the table's hot tier.

  Returns once the entry is durable. Until this returns, no caller may be told
  their rows were accepted.

  `batch_ids` are the idempotency keys of the client batches this commit
  covers; they are fsynced in the entry's record, which is what keeps the
  dedup window closed across a restart (`batch_ack/3`).
  """
  @spec add(t(), Store.table_ref(), Segment.t(), log() | nil, [String.t()]) ::
          {:ok, Entry.t()} | {:error, term()}
  def add(%__MODULE__{} = manifest, table_ref, %Segment{} = segment, log \\ nil, batch_ids \\ []) do
    put_entry(manifest, table_ref, Entry.from_segment(segment, now(), batch_ids), log)
  end

  @doc """
  Records an entry another node committed, verbatim (T-96).

  The replication path's half of `add/5`: the owner minted the entry, and the
  follower must hold the *same* record — same `added_at`, same batch ids —
  because a follower's disk has to be indistinguishable from a crashed
  owner's for `Smolquery.BufferService.Adopter` replay to be the promotion
  path. Re-applying an entry already held is harmless: the ETS insert
  overwrites with identical state, exactly as a log replay would.
  """
  @spec put_entry(t(), Store.table_ref(), Entry.t(), log() | nil) ::
          {:ok, Entry.t()} | {:error, term()}
  def put_entry(%__MODULE__{} = manifest, table_ref, %Entry{} = entry, log \\ nil) do
    entry = Entry.packed(entry)

    with :ok <- append(manifest, table_ref, Entry.to_record(entry), log) do
      held = entry(manifest, table_ref, entry.id)

      unindex_retired(manifest, table_ref, held)
      forget_replaced(manifest, table_ref, held, entry)
      insert(manifest, table_ref, entry)
      index_retired(manifest, table_ref, entry)
      index_batches(manifest, table_ref, entry)
      refresh_claim_for(manifest, table_ref, entry, held)
      track_depth(manifest, table_ref, weight(entry), weight(held))
      count(:added, if(held == :error, do: 1, else: 0))

      {:ok, entry}
    end
  end

  @doc """
  How much of the table's hot tier — or, with `:node`, of every table's on
  this node — is still unsealed: the entries and their bytes (T-457).

  Two O(1) counter reads, kept the way `log_size/2` is: every `put_entry/4`,
  `retire/6` and drop moves them by what it changed, and `recover/2`
  re-derives a table's row from the index it just rebuilt. The `:node` row
  is the sum over tables, so the ingest valve
  (`Smolquery.BufferService.Backlog`) costs a commit one lookup, not a scan
  of an index that reached 331,000 entries the day this was measured.
  Retired entries waiting out `retire_grace_ms` are not in it: the reaper
  drains those on its own, and refusing commits cannot hurry it.
  """
  @spec depth(t(), Store.table_ref() | :node) :: depth()
  def depth(%__MODULE__{table: table}, key) do
    case :ets.lookup(depths(table), key) do
      [{_key, entries, bytes}] -> %{entries: entries, bytes: bytes}
      [] -> %{entries: 0, bytes: 0}
    end
  end

  @doc """
  The ack a committed batch was (or would have been) answered with.

  The T-41 dedup read: a caller retrying a batch — after a lost ack, a
  transport timeout, or a buffer crash-before-reply — asks with the batch's
  idempotency key and gets the original commit's ack instead of a second
  write. The index is rebuilt from the manifest log on recovery and an id
  lives as long as its entry, or for `batch_id_keep_ms` if that is set and
  shorter (`expire_batches/3`), so the window stays closed across a
  restart and the index is bounded by the grace-period reaper. The index names
  the segment, and the `row_count` comes from its entry.
  """
  @spec batch_ack(t(), Store.table_ref(), String.t()) ::
          {:ok, %{segment_id: String.t(), row_count: non_neg_integer()}} | :error
  def batch_ack(%__MODULE__{table: table}, table_ref, batch_id) do
    with [{_key, segment}] <- :ets.lookup(batches(table), BatchIds.key(table_ref, batch_id)),
         segment_id = Id.from_integer(segment),
         [row_count] <- :ets.select(table, row_count_spec(table_ref, segment_id)) do
      {:ok, %{segment_id: segment_id, row_count: row_count}}
    else
      [] -> :error
    end
  end

  @doc """
  Forgets the batch ids of the entries older than `batch_id_keep_ms`. The
  entries stay.

  Without `batch_id_keep_ms` it does nothing. With it, an index ordered by
  `added_at` names the entries whose ids are still held. The walk starts at the
  oldest and stops at the first that is too young, so a call costs what it
  forgets, however many entries the table holds.

  `in_flight` are the ids of the batches whose callers have no answer yet. An
  entry is added before it is replicated, which can take longer than the ids are
  kept, and a repeat that arrives meanwhile must still find the first one. So
  the walk ends at an entry that holds such an id.

  For the `TableBuffer` of the table, and for no other process: the entry is
  written back as it was read, and only that process seals and claims entries,
  so nothing can be sealed in between. It appends nothing to the log: recovery
  compares the age of what it reads with the same limit, and `compact/2` writes
  the entries as they are held. The committer can drop an entry at the same time,
  so the ids are taken out of the entry in place, which does nothing to an entry
  that is gone.
  """
  @spec expire_batches(t(), Store.table_ref(), MapSet.t(String.t())) :: :ok
  def expire_batches(%__MODULE__{batch_id_keep_ms: nil}, _table_ref, _in_flight), do: :ok

  def expire_batches(%__MODULE__{table: table} = manifest, table_ref, in_flight) do
    table
    |> expiring()
    |> older_than(table_ref, oldest_kept(manifest))
    |> Enum.flat_map(&lookup(manifest, table_ref, &1))
    |> Enum.take_while(&answered?(&1, in_flight))
    |> Enum.each(fn entry ->
      forget_batches(manifest, table_ref, entry)
      :ets.update_element(table, {table_ref, entry.id}, {2, Entry.without_batch_ids(entry)})
    end)
  end

  @spec answered?(Entry.t(), MapSet.t(String.t())) :: boolean()
  defp answered?(%Entry{batch_ids: batch_ids}, in_flight),
    do: batch_ids |> BatchIds.to_list() |> Enum.all?(&(not MapSet.member?(in_flight, &1)))

  @spec oldest_kept(t()) :: integer()
  defp oldest_kept(%__MODULE__{batch_id_keep_ms: keep_ms}), do: now() - keep_ms

  @doc """
  The table's entries, oldest first.

  ULIDs sort lexicographically by creation time, so ordering by id is ordering by
  when the segment was written.

  `ids` narrows the read to a known set, and that is the difference between a
  read that costs the same every time and one that grows with the unsealed
  backlog. `:all` scans the table and copies every entry out of ETS; a list of
  ids resolves each one through the `:ordered_set`'s index instead. A sealer
  holds its claim's ids and wants nothing else, so it asks for them by name
  (T-316).

  An id the table no longer holds is absent from the result rather than an
  error. The caller's set is a claim, and an entry can retire between the claim
  and the read — the same answer a full read gives.
  `stats: false` on a full read projects the entries *in* ETS, so the stats
  block — most of an entry's bytes (T-318: 73× the rest) — is never copied
  out for a caller that will not read it, such as a manifest GET with
  `?stats=false` (T-449). Those entries come back with `stats: %{}`.
  """
  @spec entries(t(), Store.table_ref(), [String.t()] | :all, stats: boolean()) :: [Entry.t()]
  def entries(manifest, table_ref, ids \\ :all, opts \\ [])

  def entries(%__MODULE__{table: table}, table_ref, :all, opts) do
    spec = entry_spec(table_ref, Keyword.get(opts, :stats, true))

    measured(:entries, table, fn -> :ets.select(table, spec) end)
  end

  def entries(%__MODULE__{} = manifest, table_ref, ids, _opts) when is_list(ids) do
    ids
    |> Enum.uniq()
    |> Enum.flat_map(&lookup(manifest, table_ref, &1))
    |> Enum.sort_by(& &1.id)
  end

  @doc """
  Every entry of the table, as a plan pinned at catalog version `snapshot`
  needs it (T-328).

  An entry with a claim and a `sealed_at` at or before `snapshot` comes back
  as `t:settled/0`: only what the planner needs to know it holds no rows
  there. Every other entry comes back as `entries/4` answers it, by the same
  `:stats` option. The match head binds the three fields directly, because a
  body that reads `{:map_get, field, :"$1"}` copies the whole entry first:
  measured at 105 columns, 12 us a row that way against 0.4 us this way.

  A settled entry is reduced, not left out. A replica can lag its owner by one
  step of the seal handoff, and the planner picks the copy furthest along: with
  the owner's copy gone, a laggard's unclaimed copy would win and its rows would
  count twice. An entry with a `sealed_at` and no claim is never settled, since
  the membership rule has no keys to reject it by.
  """
  @spec entries_at(t(), Store.table_ref(), non_neg_integer(), stats: boolean()) ::
          [Entry.t() | settled()]
  def entries_at(%__MODULE__{table: table}, table_ref, snapshot, opts \\ []) do
    spec =
      settled_spec(table_ref, snapshot) ++ entry_spec(table_ref, Keyword.get(opts, :stats, true))

    measured(:entries_at, table, fn -> :ets.select(table, spec) end)
  end

  @doc """
  Up to `limit` of the table's entries, newest first: one page of a
  newest-first read of the manifest (T-449).

  `entries/4` costs the node its whole unsealed backlog on every call, and a
  reader that wants the newest few entries — the query planner covering an
  unordered `LIMIT n` from the newest micro-segments — paid that to keep a
  handful. This read costs what it returns instead: `:ets.select_reverse/3`
  walks the `:ordered_set` from the table's last key, which is its newest id,
  and stops at `limit`.

  `before:` continues a read from the previous page's last id, with only the
  entries older than it. The entries newer than it are still traversed — the
  guard skips them in C without copying them out — so reading k pages costs
  the k-th page k times over. The preview reads one or two.

  `stats: false` projects the stats away in the match spec, as `entries/4`
  does.
  """
  @spec newest(t(), Store.table_ref(), pos_integer(), before: String.t() | nil, stats: boolean()) ::
          [Entry.t()]
  def newest(%__MODULE__{table: table}, table_ref, limit, opts \\ [])
      when is_integer(limit) and limit > 0 do
    spec = newest_spec(table_ref, Keyword.get(opts, :before), Keyword.get(opts, :stats, true))

    measured(:newest, table, fn -> select_limited(table, spec, limit, :newest) end)
  end

  @doc """
  Up to `limit` unsealed entries, oldest first.

  The read the owning `TableBuffer` makes on every commit, so it is bounded
  twice over (T-317).

  It filters *inside* ETS rather than in the caller. An entry carries a
  flush-time stats map — kilobytes on a wide table — and `entries/2` copies
  every one of them out to the calling process so the caller can throw most
  away. That copy is what made commit cost grow with the unsealed backlog: a
  deeper backlog made every commit's maintenance tick more expensive, which
  deepened the backlog.

  And it stops at `limit`. A claim never holds more than the count valve allows,
  so a caller deciding whether to claim, and what to claim, learns nothing from
  the entries past it. `:infinity` reads them all.

  Ordering is the `:ordered_set`'s own. Keys are `{table_ref, id}` and ULIDs
  sort lexicographically by creation time, so key order is age order and nothing
  needs sorting.
  """
  @spec pending(t(), Store.table_ref(), pos_integer() | :infinity) :: [Entry.t()]
  def pending(manifest, table_ref, limit \\ :infinity)

  def pending(%__MODULE__{table: table}, table_ref, :infinity),
    do: measured(:pending, table, fn -> :ets.select(table, pending_spec(table_ref)) end)

  def pending(%__MODULE__{table: table}, table_ref, limit)
      when is_integer(limit) and limit > 0,
      do:
        measured(:pending, table, fn -> select_limited(table, pending_spec(table_ref), limit) end)

  @doc """
  Up to `limit` unsealed entries as the claim path sees them: id, size, and age.

  The three fields `Smolquery.BufferService.TableBuffer` actually reads to decide
  whether and what to claim. Returning whole entries makes the read copy every
  entry's flush-time stats block out of ETS for nothing — measured at 7,151,616
  bytes against 98,304 for the same 1,024 entries, 73x (T-318). The garbage that
  is not created is the point; the traversal costs the same either way.
  """
  @spec claimable(t(), Store.table_ref(), pos_integer()) :: [
          %{id: String.t(), byte_size: non_neg_integer(), added_at: integer()}
        ]
  def claimable(%__MODULE__{table: table}, table_ref, limit)
      when is_integer(limit) and limit > 0 do
    spec = [
      {{{table_ref, :_}, :"$1"},
       [
         {:andalso, {:==, {:map_get, :sealed_at, :"$1"}, nil},
          {:==, {:map_get, :claim_keys, :"$1"}, {:const, []}}}
       ],
       [
         {{{:map_get, :id, :"$1"}, {:map_get, :byte_size, :"$1"}, {:map_get, :added_at, :"$1"}}}
       ]}
    ]

    measured(:claimable, table, fn ->
      table
      |> select_limited(spec, limit)
      |> Enum.map(fn {id, byte_size, added_at} ->
        %{id: id, byte_size: byte_size, added_at: added_at}
      end)
    end)
  end

  @doc """
  Whether the table's hot tier holds nothing at all.

  A bounded existence check: it stops at the first entry rather than copying
  every one out to compare a list against `[]`.
  """
  @spec empty?(t(), Store.table_ref()) :: boolean()
  def empty?(%__MODULE__{table: table}, table_ref) do
    :ets.select(table, [{{{table_ref, :_}, :_}, [], [true]}], 1) == :"$end_of_table"
  end

  @doc """
  One entry, if the table's hot tier holds it.

  This is how a segment id from an HTTP request becomes a key — resolved through
  the manifest rather than joined into a path.
  """
  @spec entry(t(), Store.table_ref(), String.t()) :: {:ok, Entry.t()} | :error
  def entry(%__MODULE__{table: table}, table_ref, id) do
    case :ets.lookup(table, {table_ref, id}) do
      [{_key, entry}] -> {:ok, entry}
      [] -> :error
    end
  end

  @doc """
  Freezes `ids` as a claim, to be sealed into the segment(s) `keys` name.

  A claim is what makes the seal handoff exactly-once. The set is frozen *before*
  anyone is told to seal it, and durably: the sealer that answers a signal — or
  retries one after either side crashed — always sees the same input set, so the
  sealed segment it produces is always the same segment. Rows that arrive after
  the claim wait for the next one.

  One live claim per table, enforced here: a claim while a *different* one is
  outstanding is `{:error, :claim_outstanding}`, because two live claims would
  leave `live_claim/2` with no honest answer. Re-claiming exactly the live claim
  (same ids, same keys) is absorbed as `{:ok, claim}` without touching the log —
  a replicated claim whose ack was lost is re-shipped verbatim, and refusing the
  retry would wedge the owner's seal pipeline forever. And the set is frozen whole
  or not at all — an id that cannot be frozen (already sealed, or never held)
  makes the claim `{:error, {:partial_claim, %{missing: ids, sealed: ids}}}`,
  because `keys` were derived from the full requested set and stamping a subset
  with them would break the output's input-derived identity. The error names the
  divergence (T-289): a replica answering an owner's claim is describing a set it
  does not hold, and without the ids the owner can neither repair the replica nor
  say more than "failed" in its log. `missing` ids this manifest never heard of
  are repairable by re-shipping; `sealed` ids it already retired are the owner
  being behind, which re-shipping must not paper over. The split is what this
  manifest can still see: an id that was sealed and then reaped reports as
  `missing`, because the drop erased the record — `missing` means "no entry
  now", not "never held" (T-291). A set this manifest can freeze *none* of is
  the same `:partial_claim`, with every id in one of the two lists (T-344):
  a replica that holds nothing for the table still owes the owner the split,
  because an all-missing set is the one re-shipping repairs outright, and a
  bare refusal would leave the owner retrying it forever. Only an empty
  request is `{:error, :nothing_to_claim}`. `keys` are recorded rather
  than recomputed at seal time, which is what keeps the output name stable even
  if one of the inputs later goes missing from the store.
  """
  @spec claim(t(), Store.table_ref(), [String.t()], [String.t()], log() | nil) ::
          {:ok, claim()} | {:error, term()}
  def claim(%__MODULE__{} = manifest, table_ref, ids, keys, log \\ nil) do
    case find_identical_claim(manifest, table_ref, ids, keys) do
      {:ok, live} ->
        {:ok, live}

      :error ->
        with {:ok, entries} <- freezable(manifest, table_ref, ids, keys) do
          freeze(manifest, table_ref, entries, keys, log)
        end
    end
  end

  defp find_identical_claim(manifest, table_ref, ids, keys) do
    sorted = ids |> Enum.uniq() |> Enum.sort()

    manifest
    |> live_claims(table_ref)
    |> Enum.find_value(:error, fn live ->
      if live.keys == keys and Enum.sort(live.ids) == sorted, do: {:ok, live}
    end)
  end

  @doc """
  Releases the table's live claim, returning its ids to pending.

  The way out of a claim frozen larger than the current valves allow (T-294):
  the input-set-never-moves rule holds for as long as a claim is live, so a
  claim is never shrunk in place — it is released whole, and the next claim
  re-derives from the pending tail under the valves, with a key the new
  subset names. `ids` must match the live claim's, the same whole-or-nothing
  rule `claim/5` freezes under; a different live set is
  `{:error, {:claim_mismatch, %{live_ids: ids}}}`, naming the live claim this
  manifest actually holds — the same reason `:partial_claim` names its diff
  (T-289): a replica refusing an owner's release is describing a claim the
  owner does not hold, and without the ids the owner can neither reconcile
  the divergence nor say more than "failed" in its log (T-297). No live claim
  absorbs as `:ok` — a replica re-applying a release it already holds, or one
  whose claim never froze, has nothing to release and nothing wrong.
  """
  @spec release(t(), Store.table_ref(), [String.t()], log() | nil) :: :ok | {:error, term()}
  def release(%__MODULE__{} = manifest, table_ref, ids, log \\ nil) do
    case live_claims(manifest, table_ref) do
      [] -> :ok
      live -> release_matching(manifest, table_ref, live, ids, log)
    end
  end

  defp release_matching(manifest, table_ref, live, ids, log) do
    sorted = ids |> Enum.uniq() |> Enum.sort()

    case Enum.find(live, &(Enum.sort(&1.ids) == sorted)) do
      nil ->
        # `live_claims` names each live claim's ids on its own: a release is
        # matched against exactly one claim, so an owner healing a follower
        # that holds several must release them one by one, not their union
        # (T-450 review). `live_ids`, the union, stays for the T-297 readers.
        {:error,
         {:claim_mismatch,
          %{
            live_ids: live |> Enum.flat_map(& &1.ids) |> Enum.sort(),
            live_claims: Enum.map(live, &Enum.sort(&1.ids))
          }}}

      claim ->
        record = %{"op" => "release", "ids" => claim.ids}

        with :ok <- append(manifest, table_ref, record, log) do
          claim.ids
          |> Enum.flat_map(&lookup(manifest, table_ref, &1))
          |> Enum.each(&insert(manifest, table_ref, Entry.claim(&1, [])))

          record_tombstone(manifest, table_ref, %{keys: claim.keys, ids: claim.ids})
          refresh_claim(manifest, table_ref)
        end
    end
  end

  @doc """
  The table's release tombstones: claims released but not yet reconciled.

  Each names the released claim's output key(s) and the ids it covered. A
  tombstone is recorded by `release/4` and cleared by `reconcile_released/4`
  once the storage side has confirmed no segment under those keys is
  registered (T-386). It is the durable record that lets a reconciler drop a
  released claim's orphan segment even after the in-flight attempt crashed or
  the reaper deleted the entries — the two windows the T-294 gates cannot
  close (F-1 residuals, `tla/FINDINGS.md`).
  """
  @spec tombstones(t(), Store.table_ref()) :: [tombstone()]
  def tombstones(%__MODULE__{table: table}, table_ref) do
    :ets.select(tombstones(table), [{{{table_ref, :_}, :"$1"}, [], [:"$1"]}])
  end

  @doc """
  Clears a release tombstone, once its released keys are reconciled.

  Called on the storage side's confirmation that no segment under `keys` is
  registered in the catalog (any orphan was dropped first). Idempotent: a
  tombstone already cleared — or never recorded, as with a release logged
  before tombstones existed — is `:ok` without an append.
  """
  @spec reconcile_released(t(), Store.table_ref(), [String.t()], log() | nil) ::
          :ok | {:error, term()}
  def reconcile_released(%__MODULE__{table: table} = manifest, table_ref, keys, log \\ nil) do
    case :ets.lookup(tombstones(table), {table_ref, keys}) do
      [] ->
        :ok

      [_tombstone] ->
        record = %{"op" => "reconciled", "keys" => keys}

        with :ok <- append(manifest, table_ref, record, log) do
          :ets.delete(tombstones(table), {table_ref, keys})

          :ok
        end
    end
  end

  defp record_tombstone(_manifest, _table_ref, %{keys: []}), do: true

  defp record_tombstone(%__MODULE__{table: table}, table_ref, tombstone),
    do: :ets.insert(tombstones(table), {{table_ref, tombstone.keys}, tombstone})

  @doc """
  The table's oldest outstanding claim, if a sealer still owes one.

  A claim is live until every entry in it is sealed. With `max_live_claims`
  above one there can be several at once (T-339); this returns the oldest by
  claim key so single-claim callers keep an honest answer, and
  `live_claims/2` returns them all.
  """
  @spec live_claim(t(), Store.table_ref()) :: {:ok, claim()} | :error
  def live_claim(%__MODULE__{} = manifest, table_ref) do
    case live_claims(manifest, table_ref) do
      [] -> :error
      [oldest | _rest] -> {:ok, oldest}
    end
  end

  @doc """
  Every live claim of the table, oldest first by claim key.

  The read is the claims cache, not a scan: one row per live claim, keyed
  `{table_ref, first_key}`, rebuilt in full when a claim is frozen, released
  or recovered and shrunk by name when a member is retired or dropped
  (T-459), so the cost is bounded by the live-claim count, never the
  manifest.
  """
  @spec live_claims(t(), Store.table_ref()) :: [claim()]
  def live_claims(%__MODULE__{table: table}, table_ref) do
    claims(table)
    |> :ets.select([{{{table_ref, :"$1"}, :"$2"}, [], [{{:"$1", :"$2"}}]}])
    |> Enum.sort_by(&elem(&1, 0))
    |> Enum.map(&elem(&1, 1))
  end

  @doc """
  Stamps `ids` as sealed at a catalog snapshot.

  Idempotent in every direction a crashed sealer can retry from: ids already
  sealed, and ids the reaper has since deleted, are both `:ok`. The segments stay
  readable — retirement is a stamp, not a delete.

  Retiring any member of a claim retires all of them. The claim's sealed segment
  holds every input's rows, so once it is in the catalog every input is sealed —
  and stamping only some would leave the rest claimed but unsealed, so the next
  re-signal would ask a sealer to rebuild that claim's segment from a subset and
  overwrite the committed one with fewer rows.

  `keys` fences the retire against a released claim (T-294): a sealer names
  the claim keys its segment was written under, and an entry whose
  `claim_keys` no longer match refuses the whole retire as
  `{:error, {:stale_claim, ...}}` — the claim was released and re-derived
  while that attempt ran, and stamping its ids sealed would let the
  re-derived claims' segments double-commit the rows.

  The fence looks at *every* still-present entry the retire names, sealed or
  not — not only the unsealed ones. A released claim's inputs are re-derived
  under new keys and can be fully sealed by those valve-sized claims before
  the original oversized attempt reaches this call; short-circuiting to `:ok`
  the moment nothing is unsealed would then miss that the claim moved, let
  the original's retire succeed, and strand its orphan segment
  double-counting the rows forever (F-1, `tla/FINDINGS.md`). An entry sealed
  under *this* claim's own keys is still the ordinary reconciliation case a
  crashed sealer retries from, and stays `:ok`.

  `nil` skips the fence, for callers retiring outside any claim — which
  includes, for exactly one rolling deploy, sealers from the release that
  predates the fence; that window keeps the pre-fence exposure and closes
  when the last old sealer drains (`docs/deployment.md` says how to order the
  rollout). The idempotent retry contract is unchanged either way: ids
  already sealed under this claim, and ids the reaper has deleted, stay
  `:ok`.
  """
  @spec retire(
          t(),
          Store.table_ref(),
          [String.t()],
          non_neg_integer(),
          [String.t()] | nil,
          log() | nil
        ) :: :ok | {:error, term()}
  def retire(%__MODULE__{} = manifest, table_ref, ids, snapshot, keys \\ nil, log \\ nil) do
    present =
      ids
      |> Enum.uniq()
      |> Enum.flat_map(&lookup(manifest, table_ref, &1))

    case stale_for(present, keys) do
      [] ->
        case Enum.reject(present, &Entry.sealed?/1) do
          [] ->
            :ok

          pending ->
            seal_all(manifest, table_ref, with_claim(manifest, table_ref, pending), snapshot, log)
        end

      stale ->
        {:error, {:stale_claim, %{keys: keys, ids: Enum.map(stale, & &1.id)}}}
    end
  end

  defp stale_for(_present, nil), do: []

  defp stale_for(present, keys), do: Enum.reject(present, &(&1.claim_keys == keys))

  @doc """
  Deletes `ids` from the store and the manifest.

  The store goes first: a crash between the two leaves a log record pointing at a
  segment that no longer exists, which recovery reconciles. The reverse order
  would leak the object with nothing left to name it.
  """
  @spec drop(t(), Store.table_ref(), [String.t()], log() | nil) :: :ok | {:error, term()}
  def drop(%__MODULE__{} = manifest, table_ref, ids, log \\ nil) do
    case Enum.uniq(ids) do
      [] -> :ok
      ids -> delete_and_forget(manifest, table_ref, ids, log)
    end
  end

  @doc """
  Records that a drop of `ids` is still owed to the table's replicas (F-2,
  `tla/FINDINGS.md`).

  A compensated flush drops its entry locally, but the follower may hold a
  copy whose ack was lost — and the compensating drop shipped alongside the
  error is fire-and-forget. The owed record is the durable difference: the
  owner re-ships the drop every maintenance tick until the replicas ack, then
  settles it with `settle_drop/4`. Without it, the follower's zombie copy is
  served by every query's manifest merge, and a retried batch double-counts
  the rows forever.
  """
  @spec owe_drop(t(), Store.table_ref(), [String.t()], log() | nil) :: :ok | {:error, term()}
  def owe_drop(%__MODULE__{table: table} = manifest, table_ref, ids, log \\ nil) do
    case Enum.uniq(ids) do
      [] ->
        :ok

      ids ->
        with :ok <- append(manifest, table_ref, owed_record(ids), log) do
          Enum.each(ids, &:ets.insert(owed(table), {{table_ref, &1}, &1}))

          :ok
        end
    end
  end

  @doc """
  The ids whose replica drops are still owed, oldest-inserted order not
  guaranteed.
  """
  @spec owed_drops(t(), Store.table_ref()) :: [String.t()]
  def owed_drops(%__MODULE__{table: table}, table_ref) do
    :ets.select(owed(table), [{{{table_ref, :_}, :"$1"}, [], [:"$1"]}])
  end

  @doc """
  Settles owed replica drops, once the replicas acked the re-shipped drop.

  Idempotent: an id never owed — or already settled — is `:ok`, and only the
  ids actually owed are logged as settled.
  """
  @spec settle_drop(t(), Store.table_ref(), [String.t()], log() | nil) :: :ok | {:error, term()}
  def settle_drop(%__MODULE__{table: table} = manifest, table_ref, ids, log \\ nil) do
    case Enum.uniq(ids) |> Enum.filter(&(:ets.lookup(owed(table), {table_ref, &1}) != [])) do
      [] ->
        :ok

      owed_ids ->
        record = %{"op" => "drop_settled", "ids" => owed_ids}

        with :ok <- append(manifest, table_ref, record, log) do
          Enum.each(owed_ids, &:ets.delete(owed(table), {table_ref, &1}))

          :ok
        end
    end
  end

  @doc """
  Entries retired before `cutoff`, as unix milliseconds.

  The grace-period reaper's input: an entry is safe to delete once no query that
  could still be reading it remains in flight.
  """
  @spec retired_before(t(), Store.table_ref(), integer()) :: [Entry.t()]
  def retired_before(%__MODULE__{} = manifest, table_ref, cutoff) do
    measured(:retired_before, manifest.table, fn ->
      manifest.table
      |> retired()
      |> older_than(table_ref, cutoff)
      |> Enum.flat_map(&lookup(manifest, table_ref, &1))
    end)
  end

  @spec older_than(atom(), Store.table_ref(), integer()) :: [String.t()]
  defp older_than(index, table_ref, cutoff),
    do: older_than(index, table_ref, {table_ref, 0, ""}, cutoff, [])

  @spec older_than(atom(), Store.table_ref(), tuple(), integer(), [String.t()]) :: [String.t()]
  defp older_than(index, table_ref, key, cutoff, acc) do
    case :ets.next(index, key) do
      {^table_ref, at, id} when at < cutoff ->
        older_than(index, table_ref, {table_ref, at, id}, cutoff, [id | acc])

      _past_the_cutoff_or_table ->
        Enum.reverse(acc)
    end
  end

  @doc """
  Rebuilds a table's entries from its log, reconciling against the store.

  Returns what it found: how many entries are live, which store objects were
  deleted for having no record, and which records were dropped for having no
  object.

  It also re-establishes the log's tracked size from the file itself, with a
  baseline of zero. Zero is the honest baseline: recovery has just read the
  whole log and knows its length, but not what a rewrite of it would cost, and
  claiming the current length would tell `compaction_due?/4` that a log full of
  dead history is already as small as it gets. Starting at zero leaves the floor
  as the only gate, so a log the node just paid to replay is rewritten on the
  first maintenance tick — which is the boot cost this exists to remove.
  """
  @spec recover(t(), Store.table_ref()) :: {:ok, map()} | {:error, term()}
  def recover(%__MODULE__{} = manifest, table_ref) do
    with {:ok, records} <- read_log(manifest, table_ref),
         {:ok, logged, tombstones, owed_ids} <- replay(records),
         {:ok, prefix} <- Store.prefix(table_ref),
         {:ok, keys} <- Store.list(manifest.store, prefix),
         {:ok, report} <-
           reconcile_recovered(manifest, table_ref, logged, keys, tombstones, owed_ids) do
      seed_size(manifest, table_ref)

      {:ok, report}
    end
  end

  defp reconcile_recovered(manifest, table_ref, logged, keys, tombstones, owed_ids) do
    replace_tombstones(manifest, table_ref, tombstones)
    replace_owed(manifest, table_ref, owed_ids)
    reconcile(manifest, table_ref, logged, keys)
  end

  defp seed_size(%__MODULE__{table: table} = manifest, table_ref) do
    bytes =
      with {:ok, path} <- log_path(manifest, table_ref),
           {:ok, %File.Stat{size: size}} <- File.stat(path) do
        size
      else
        _absent -> 0
      end

    :ets.insert(sizes(table), {table_ref, bytes, 0})
  end

  @doc """
  Every table this node holds a log for.

  Boot recovery's starting point: the logs are what say which tables were owned,
  since nothing else on the node remembers.
  """
  @spec tables(t()) :: [Store.table_ref()]
  def tables(%__MODULE__{log_dir: log_dir}) do
    log_dir
    |> Path.join("*/*/#{@log}")
    |> Path.wildcard()
    |> Enum.map(fn path ->
      table = path |> Path.dirname() |> Path.basename()
      dataset = path |> Path.dirname() |> Path.dirname() |> Path.basename()

      {dataset, table}
    end)
    |> Enum.sort()
  end

  @doc """
  Rewrites a table's log to hold only its live entries and open tombstones.

  A log otherwise grows with history rather than with the tail it describes. The
  rewrite is staged and renamed, so a crash mid-compaction leaves the old log
  intact. Open release tombstones are re-emitted as `tombstone` records —
  distinct from `release` records, whose replay would clear the re-derived
  claims off the rewritten entries — so compaction cannot silently forget a
  release that still awaits reconciliation (T-386).

  The caller must own the table's log — see the single-writer rule in the
  moduledoc — and must close and reopen any held descriptor around the call,
  because the rename leaves the old handle pointing at an unlinked inode.

  The records are read, encoded and written 500 at a time. A table under a steady
  load keeps thousands of entries for `retire_grace_ms`, and all of them at once
  took more than ten times the bytes of the log. Nothing may change the entries of
  the table between two parts: `Committer.compact/2` holds back every append, and
  the `TableBuffer` that calls it waits for the answer.

  On success the table's tracked size becomes the size of what was written, and
  that size is also the new baseline `compaction_due?/4` measures growth from.
  Both are re-derived here rather than adjusted, so a compaction cannot leave
  the counter disagreeing with the file.
  """
  @spec compact(t(), Store.table_ref()) :: :ok | {:error, term()}
  def compact(%__MODULE__{} = manifest, table_ref) do
    with {:ok, path} <- log_path(manifest, table_ref) do
      staged = Path.join(Path.dirname(path), @staged)

      %{bytes: before} = log_size(manifest, table_ref)

      rewritten =
        Telemetry.span(
          [:smolquery, :hot_manifest, :compaction],
          &compaction_measurements(&1, manifest, table_ref, before),
          fn -> rewrite_log(manifest, table_ref, path, staged) end
        )

      with {:ok, _records} <- rewritten, do: :ok
    end
  end

  @spec rewrite_log(t(), Store.table_ref(), String.t(), String.t()) ::
          {:ok, non_neg_integer()} | {:error, {:compaction_failed, term()}}
  defp rewrite_log(manifest, table_ref, path, staged) do
    with :ok <- File.mkdir_p(Path.dirname(path)),
         {:ok, bytes, records} <- write_records(staged, live_records(manifest, table_ref)),
         :ok <- File.rename(staged, path) do
      set_size(manifest, table_ref, bytes)

      {:ok, records}
    else
      {:error, reason} ->
        File.rm(staged)
        {:error, {:compaction_failed, reason}}
    end
  end

  @spec live_records(t(), Store.table_ref()) :: Enumerable.t([map()])
  defp live_records(%__MODULE__{table: table} = manifest, table_ref) do
    entries =
      Stream.unfold(:ets.select(table, entry_spec(table_ref, true), @records_a_write), fn
        :"$end_of_table" -> nil
        {entries, rest} -> {Enum.map(entries, &Entry.to_record/1), :ets.select(rest)}
      end)

    others =
      (manifest |> tombstones(table_ref) |> Enum.map(&tombstone_record/1)) ++
        owed_records(manifest, table_ref)

    Stream.concat(entries, [others])
  end

  defp compaction_measurements({:ok, records}, manifest, table_ref, before) do
    %{bytes: written} = log_size(manifest, table_ref)

    {%{bytes_before: before, bytes_after: written, records: records}, %{table_ref: table_ref}}
  end

  defp compaction_measurements(_failed, _manifest, table_ref, before) do
    {%{bytes_before: before, bytes_after: before, records: 0}, %{table_ref: table_ref}}
  end

  @doc """
  A table's log size, and the size the last compaction left it at.

  An O(1) counter read. `bytes` is what `append/4` has written since the log
  was last established by `compact/2` or `recover/2`, plus what that left
  behind; `baseline` is that starting point on its own. A table this node has
  never opened a log for reads as zero for both.
  """
  @spec log_size(t(), Store.table_ref()) :: %{
          bytes: non_neg_integer(),
          baseline: non_neg_integer()
        }
  def log_size(%__MODULE__{table: table}, table_ref) do
    case :ets.lookup(sizes(table), table_ref) do
      [{_ref, bytes, baseline}] -> %{bytes: bytes, baseline: baseline}
      [] -> %{bytes: 0, baseline: 0}
    end
  end

  @doc """
  Whether a table's log has outgrown what rewriting it would cost.

  True once the log is at least `min_bytes` **and** has grown to `ratio` times
  the baseline the last compaction left. The floor is what keeps a small log
  from being rewritten for nothing; the ratio is what makes the check
  self-scaling, so a table holding a real backlog is not compacted on every
  tick just because its live set is legitimately large.

  A baseline of zero — a table whose entries have all sealed and reaped, which
  is the case that grew a 147 MB log describing nothing — leaves the floor as
  the only gate, so such a log is rewritten as soon as it is worth the write.

  An empty log is never due, whatever the thresholds: a table this node has
  written nothing for has nothing to reclaim, and rewriting it would only
  replace one empty file with another.
  """
  @spec compaction_due?(t(), Store.table_ref(), non_neg_integer(), number()) :: boolean()
  def compaction_due?(%__MODULE__{} = manifest, table_ref, min_bytes, ratio) do
    %{bytes: bytes, baseline: baseline} = log_size(manifest, table_ref)

    bytes > 0 and bytes >= min_bytes and bytes >= baseline * ratio
  end

  defp set_size(%__MODULE__{table: table}, table_ref, bytes),
    do: :ets.insert(sizes(table), {table_ref, bytes, bytes})

  @doc """
  The path of a table's manifest log.
  """
  @spec log_path(t(), Store.table_ref()) :: {:ok, String.t()} | {:error, term()}
  def log_path(%__MODULE__{log_dir: log_dir}, table_ref) do
    with {:ok, prefix} <- Store.prefix(table_ref) do
      {:ok, Path.join([log_dir, prefix, @log])}
    end
  end

  defp with_claim(%__MODULE__{table: table} = manifest, table_ref, pending) do
    have = MapSet.new(pending, & &1.id)

    siblings =
      pending
      |> Enum.map(& &1.claim_keys)
      |> Enum.reject(&(&1 == []))
      |> Enum.uniq()
      |> Enum.flat_map(&claimed_ids(table, table_ref, &1))
      |> Enum.reject(&MapSet.member?(have, &1))

    pending ++ unsealed(manifest, table_ref, siblings)
  end

  defp claimed_ids(table, table_ref, keys) do
    case :ets.lookup(claims(table), {table_ref, hd(keys)}) do
      [{_key, %{ids: ids}}] -> ids
      [] -> []
    end
  end

  defp unclaim(%__MODULE__{table: table}, table_ref, entries) do
    entries
    |> Enum.filter(&(&1.claim_keys != []))
    |> Enum.group_by(&hd(&1.claim_keys), & &1.id)
    |> Enum.each(fn {key, ids} -> unclaim_ids(table, {table_ref, key}, MapSet.new(ids)) end)
  end

  defp unclaim_ids(table, cache_key, gone) do
    case :ets.lookup(claims(table), cache_key) do
      [{^cache_key, %{ids: held} = claim}] ->
        case Enum.reject(held, &MapSet.member?(gone, &1)) do
          [] -> :ets.delete(claims(table), cache_key)
          left -> :ets.insert(claims(table), {cache_key, %{claim | ids: left}})
        end

      [] ->
        :ok
    end
  end

  defp freezable(_manifest, _table_ref, [], _keys), do: {:error, :nothing_to_claim}

  defp freezable(manifest, table_ref, ids, keys) do
    requested = Enum.uniq(ids)
    entries = unsealed(manifest, table_ref, requested)
    freezable_entries(manifest, table_ref, requested, entries, keys)
  end

  # An entry can join the freeze if no claim holds it, or if this exact claim
  # already does — a replica replaying a claim whose first apply crashed
  # partway must complete it, not refuse it. An entry held by a *different*
  # live claim is a conflict the divergence names (T-339): freezing it again
  # would move a frozen input set, the one thing a claim promises never
  # happens.
  defp freezable_entries(manifest, table_ref, requested, entries, keys) do
    {free, conflicting} = Enum.split_with(entries, &(&1.claim_keys in [[], keys]))

    cond do
      conflicting != [] ->
        conflicting_ids = Enum.map(conflicting, & &1.id)

        {:error,
         {:partial_claim,
          manifest
          |> divergence(table_ref, requested -- conflicting_ids, free)
          |> Map.put(:claimed, conflicting_ids)}}

      length(free) == length(requested) ->
        {:ok, free}

      true ->
        {:error, {:partial_claim, divergence(manifest, table_ref, requested, free)}}
    end
  end

  defp divergence(manifest, table_ref, requested, entries) do
    held = MapSet.new(entries, & &1.id)

    {missing, sealed} =
      requested
      |> Enum.reject(&MapSet.member?(held, &1))
      |> Enum.split_with(&(entry(manifest, table_ref, &1) == :error))

    %{missing: missing, sealed: sealed}
  end

  defp freeze(manifest, table_ref, entries, keys, log) do
    ids = Enum.map(entries, & &1.id)
    record = %{"op" => "claim", "ids" => ids, "keys" => keys}

    with :ok <- append(manifest, table_ref, record, log) do
      Enum.each(entries, &insert(manifest, table_ref, Entry.claim(&1, keys)))
      refresh_claim(manifest, table_ref)

      {:ok, %{ids: ids, keys: keys}}
    end
  end

  defp unsealed(manifest, table_ref, ids) do
    ids
    |> Enum.uniq()
    |> Enum.flat_map(&lookup(manifest, table_ref, &1))
    |> Enum.reject(&Entry.sealed?/1)
  end

  defp lookup(manifest, table_ref, id) do
    case entry(manifest, table_ref, id) do
      {:ok, entry} -> [entry]
      :error -> []
    end
  end

  defp seal_all(manifest, table_ref, pending, snapshot, log) do
    retired_at = now()

    record = %{
      "op" => "retire",
      "ids" => Enum.map(pending, & &1.id),
      "sealed_at" => snapshot,
      "retired_at" => retired_at
    }

    with :ok <- append(manifest, table_ref, record, log) do
      Enum.each(pending, fn entry ->
        sealed = Entry.seal(entry, snapshot, retired_at)

        insert(manifest, table_ref, sealed)
        index_retired(manifest, table_ref, sealed)
      end)

      track_depth(manifest, table_ref, {0, 0}, Enum.reduce(pending, {0, 0}, &add_weight/2))
      unclaim(manifest, table_ref, pending)
      count(:retired, length(pending))
    end
  end

  # The unsealed depth an entry contributes: one entry and its bytes until it
  # seals, nothing after. `held` is `entry/3`'s answer, so an absent entry
  # weighs nothing too.
  defp weight(%Entry{sealed_at: nil, byte_size: bytes}), do: {1, bytes}
  defp weight(%Entry{}), do: {0, 0}
  defp weight({:ok, %Entry{} = entry}), do: weight(entry)
  defp weight(:error), do: {0, 0}

  defp add_weight(%Entry{} = entry, {entries, bytes}) do
    {more_entries, more_bytes} = weight(entry)

    {entries + more_entries, bytes + more_bytes}
  end

  # Moves a table's unsealed depth, and the node's with it, from `before` to
  # `after`. Both rows are `{key, entries, bytes}` in the depths table, each
  # update one atomic `update_counter`, and the node's new reading is what
  # `GET /metrics` shows (T-457).
  defp track_depth(manifest, table_ref, after_weight, before_weight)

  defp track_depth(_manifest, _table_ref, same, same), do: :ok

  defp track_depth(%__MODULE__{table: table}, table_ref, {entries, bytes}, {had, had_bytes}) do
    ops = [{2, entries - had}, {3, bytes - had_bytes}]
    :ets.update_counter(depths(table), table_ref, ops, {table_ref, 0, 0})
    [node_entries, node_bytes] = :ets.update_counter(depths(table), :node, ops, {:node, 0, 0})

    Telemetry.put_gauge("smolquery_buffer_unsealed_entries", [], node_entries)
    Telemetry.put_gauge("smolquery_buffer_unsealed_bytes", [], node_bytes)
  end

  # Recovery rebuilt the table's index outright from `live`, so its depth is
  # re-derived from that list rather than patched — one pass, no scan of the
  # index just rebuilt — against whatever the row read before, which is not
  # zero on a re-recover.
  defp reseed_depth(manifest, table_ref, live) do
    %{entries: entries, bytes: bytes} = depth(manifest, table_ref)

    track_depth(manifest, table_ref, Enum.reduce(live, {0, 0}, &add_weight/2), {entries, bytes})
  end

  defp delete_and_forget(manifest, table_ref, ids, log) do
    case Enum.flat_map(ids, &lookup(manifest, table_ref, &1)) do
      [] ->
        :ok

      entries ->
        record = %{"op" => "drop", "ids" => Enum.map(entries, & &1.id)}

        with :ok <- delete_all(manifest, Enum.map(entries, & &1.key)),
             :ok <- append(manifest, table_ref, record, log) do
          Enum.each(entries, &forget(manifest, table_ref, &1))

          unclaim(manifest, table_ref, Enum.reject(entries, &Entry.sealed?/1))
          count(:reaped, length(entries))
        end
    end
  end

  defp reconcile(manifest, table_ref, logged, keys) do
    held = MapSet.new(keys)
    logged_keys = MapSet.new(logged, & &1.key)

    {live, missing} = Enum.split_with(logged, &MapSet.member?(held, &1.key))
    orphans = Enum.reject(keys, &MapSet.member?(logged_keys, &1))

    with :ok <- delete_all(manifest, orphans),
         :ok <- forget_missing(manifest, table_ref, missing) do
      %{recovered: recovered, reaped: reaped} = replace(manifest, table_ref, live)

      count(:recovered, recovered)
      count(:reaped, reaped)

      {:ok, %{entries: length(live), orphans: orphans, missing: Enum.map(missing, & &1.id)}}
    end
  end

  defp entry_spec(table_ref, stats), do: [{{{table_ref, :_}, :"$1"}, [], [entry_body(stats)]}]

  defp newest_spec(table_ref, nil, stats), do: entry_spec(table_ref, stats)

  defp newest_spec(table_ref, before, stats),
    do: [{{{table_ref, :"$2"}, :"$1"}, [{:<, :"$2", before}], [entry_body(stats)]}]

  @spec row_count_spec(Store.table_ref(), String.t()) :: :ets.match_spec()
  defp row_count_spec(table_ref, id),
    do: [{{{table_ref, id}, %{row_count: :"$1"}}, [], [:"$1"]}]

  defp settled_spec(table_ref, snapshot) do
    [
      {{{table_ref, :_}, %{id: :"$1", sealed_at: :"$2", claim_keys: :"$3"}},
       [{:is_integer, :"$2"}, {:"=<", :"$2", snapshot}, {:"=/=", :"$3", []}],
       [%{id: :"$1", sealed_at: :"$2", claim_keys: :"$3"}]}
    ]
  end

  defp entry_body(true), do: :"$1"

  # The same entry with an empty stats block, built by the match spec so the
  # stats never leave ETS: every other field of the struct is read off the
  # stored entry, and the struct tag with them.
  defp entry_body(false) do
    Entry.__info__(:struct)
    |> Enum.map(& &1.field)
    |> List.delete(:stats)
    |> Map.new(&{&1, {:map_get, &1, :"$1"}})
    |> Map.merge(%{__struct__: Entry, stats: %{}})
  end

  defp pending_spec(table_ref) do
    [{{{table_ref, :_}, :"$1"}, [{:==, {:map_get, :sealed_at, :"$1"}, nil}], [:"$1"]}]
  end

  defp select_limited(table, spec, limit, order \\ :oldest)

  defp select_limited(table, spec, limit, :oldest),
    do: table |> :ets.select(spec, limit) |> collect(limit, 0, [], &:ets.select/1)

  defp select_limited(table, spec, limit, :newest),
    do: table |> :ets.select_reverse(spec, limit) |> collect(limit, 0, [], &:ets.select_reverse/1)

  defp collect(:"$end_of_table", _limit, _taken, chunks, _next),
    do: chunks |> Enum.reverse() |> Enum.concat()

  defp collect({entries, continuation}, limit, taken, chunks, next) do
    taken = taken + length(entries)
    chunks = [entries | chunks]

    if taken >= limit do
      chunks |> Enum.reverse() |> Enum.concat() |> Enum.take(limit)
    else
      collect(next.(continuation), limit, taken, chunks, next)
    end
  end

  defp insert(%__MODULE__{table: table}, table_ref, %Entry{} = entry),
    do: :ets.insert(table, {{table_ref, entry.id}, entry})

  defp batches(table), do: Module.concat(table, Batches)

  defp claims(table), do: Module.concat(table, Claims)

  defp retired(table), do: Module.concat(table, Retired)

  @spec expiring(atom()) :: atom()
  defp expiring(table), do: Module.concat(table, Expiring)

  defp tombstones(table) when is_atom(table), do: Module.concat(table, Tombstones)

  defp owed(table) when is_atom(table), do: Module.concat(table, Owed)

  defp sizes(table) when is_atom(table), do: Module.concat(table, Sizes)

  defp depths(table) when is_atom(table), do: Module.concat(table, Depths)

  defp id_spec(table_ref), do: [{{{table_ref, :"$1"}, :_}, [], [:"$1"]}]

  defp index_retired(%__MODULE__{table: table}, table_ref, %Entry{retired_at: at, id: id})
       when is_integer(at),
       do: :ets.insert(retired(table), {{table_ref, at, id}, id})

  defp index_retired(_manifest, _table_ref, _unretired), do: true

  defp unindex_retired(
         %__MODULE__{table: table},
         table_ref,
         {:ok, %Entry{retired_at: at, id: id}}
       )
       when is_integer(at),
       do: :ets.delete(retired(table), {table_ref, at, id})

  defp unindex_retired(_manifest, _table_ref, _absent_or_unretired), do: true

  # An `add` carries neither claim keys nor a seal, so it cannot change which
  # entries are claimed — and `put_entry/4` is the flush path, where a derivation
  # per commit would be the very cost T-318 removed. A replicated entry can carry
  # both, so it refreshes.
  defp refresh_claim_for(manifest, table_ref, entry, held) do
    if claim_bearing?(entry) or claim_bearing?(held) do
      refresh_claim(manifest, table_ref)
    else
      :ok
    end
  end

  defp claim_bearing?({:ok, %Entry{} = entry}), do: claim_bearing?(entry)
  defp claim_bearing?(%Entry{claim_keys: keys, sealed_at: nil}), do: keys != []
  defp claim_bearing?(_other), do: false

  defp refresh_claim(%__MODULE__{table: table} = manifest, table_ref) do
    derived = derive_claims(manifest, table_ref)

    :ets.match_delete(claims(table), {{table_ref, :_}, :_})
    Enum.each(derived, &:ets.insert(claims(table), {{table_ref, hd(&1.keys)}, &1}))

    :ok
  end

  defp derive_claims(%__MODULE__{table: table}, table_ref) do
    spec = [
      {{{table_ref, :_}, :"$1"},
       [
         {:andalso, {:==, {:map_get, :sealed_at, :"$1"}, nil},
          {:"/=", {:map_get, :claim_keys, :"$1"}, {:const, []}}}
       ], [{{{:map_get, :id, :"$1"}, {:map_get, :claim_keys, :"$1"}}}]}
    ]

    table
    |> :ets.select(spec)
    |> Enum.group_by(&elem(&1, 1), &elem(&1, 0))
    |> Enum.map(fn {keys, ids} -> %{ids: ids, keys: keys} end)
  end

  defp measured(op, table, fun) do
    Telemetry.span(
      [:smolquery, :hot_manifest, :read],
      &{%{entries: read_entries(&1)}, %{op: op, manifest: table}},
      fun
    )
  end

  defp count(_change, 0), do: :ok

  defp count(change, entries) do
    :telemetry.execute([:smolquery, :hot_manifest, :change], %{entries: entries}, %{
      change: change
    })
  end

  defp read_entries(entries) when is_list(entries), do: length(entries)
  defp read_entries(_raised), do: 0

  defp index_batches(%__MODULE__{table: table} = manifest, table_ref, %Entry{} = entry) do
    table_ref |> batch_rows(entry) |> Enum.each(&:ets.insert(batches(table), &1))
    index_expiring(manifest, table_ref, entry)
  end

  @spec index_expiring(t(), Store.table_ref(), Entry.t()) :: true
  defp index_expiring(%__MODULE__{batch_id_keep_ms: nil}, _table_ref, _entry), do: true

  defp index_expiring(%__MODULE__{table: table}, table_ref, %Entry{added_at: at, id: id}),
    do: :ets.insert(expiring(table), {{table_ref, at, id}})

  @spec forget_replaced(t(), Store.table_ref(), {:ok, Entry.t()} | :error, Entry.t()) :: true
  defp forget_replaced(_manifest, _table_ref, :error, _entry), do: true

  defp forget_replaced(manifest, table_ref, {:ok, held}, entry),
    do: held.batch_ids == entry.batch_ids or forget_batches(manifest, table_ref, held)

  defp forget(%__MODULE__{} = manifest, table_ref, %Entry{} = entry) do
    forget_batches(manifest, table_ref, entry)
    :ets.delete(manifest.table, {table_ref, entry.id})
    unindex_retired(manifest, table_ref, {:ok, entry})
    track_depth(manifest, table_ref, {0, 0}, weight(entry))
  end

  @spec forget_batches(t(), Store.table_ref(), Entry.t()) :: true
  defp forget_batches(%__MODULE__{table: table}, table_ref, %Entry{} = entry) do
    table_ref |> batch_rows(entry) |> Enum.each(&:ets.delete_object(batches(table), &1))
    :ets.delete(expiring(table), {table_ref, entry.added_at, entry.id})
  end

  @spec batch_rows(Store.table_ref(), Entry.t()) :: [{BatchIds.key(), non_neg_integer()}]
  defp batch_rows(table_ref, %Entry{id: id, batch_ids: batch_ids}) do
    {:ok, segment} = Id.to_integer(id)

    for key <- BatchIds.keys(batch_ids, table_ref), do: {key, segment}
  end

  defp replace(%__MODULE__{table: table} = manifest, table_ref, recovered) do
    entries = drop_old_batches(manifest, recovered)
    keep = MapSet.new(entries, & &1.id)
    present = MapSet.new(:ets.select(table, id_spec(table_ref)))

    Enum.each(entries, fn entry ->
      forget_replaced(manifest, table_ref, entry(manifest, table_ref, entry.id), entry)
      insert(manifest, table_ref, entry)
    end)

    removed =
      table
      |> :ets.select(entry_spec(table_ref, true))
      |> Enum.reject(&MapSet.member?(keep, &1.id))

    Enum.each(removed, fn entry ->
      forget_batches(manifest, table_ref, entry)
      :ets.delete(table, {table_ref, entry.id})
    end)

    :ets.match_delete(retired(table), {{table_ref, :_, :_}, :_})
    Enum.each(entries, &index_batches(manifest, table_ref, &1))
    Enum.each(entries, &index_retired(manifest, table_ref, &1))
    refresh_claim(manifest, table_ref)
    reseed_depth(manifest, table_ref, entries)

    %{
      recovered: Enum.count(entries, &(not MapSet.member?(present, &1.id))),
      reaped: length(removed)
    }
  end

  @spec drop_old_batches(t(), [Entry.t()]) :: [Entry.t()]
  defp drop_old_batches(%__MODULE__{batch_id_keep_ms: nil}, entries), do: entries

  defp drop_old_batches(manifest, entries) do
    oldest = oldest_kept(manifest)

    Enum.map(entries, &if(&1.added_at < oldest, do: Entry.without_batch_ids(&1), else: &1))
  end

  defp replace_tombstones(%__MODULE__{table: table} = manifest, table_ref, tombstones) do
    :ets.match_delete(tombstones(table), {{table_ref, :_}, :_})
    Enum.each(tombstones, &record_tombstone(manifest, table_ref, &1))
  end

  defp replace_owed(%__MODULE__{table: table}, table_ref, owed_ids) do
    :ets.match_delete(owed(table), {{table_ref, :_}, :_})
    Enum.each(owed_ids, &:ets.insert(owed(table), {{table_ref, &1}, &1}))
  end

  defp owed_records(manifest, table_ref) do
    case owed_drops(manifest, table_ref) do
      [] -> []
      ids -> [owed_record(Enum.sort(ids))]
    end
  end

  defp forget_missing(_manifest, _table_ref, []), do: :ok

  defp forget_missing(manifest, table_ref, missing),
    do: append(manifest, table_ref, %{"op" => "drop", "ids" => Enum.map(missing, & &1.id)}, nil)

  defp delete_all(%__MODULE__{store: store}, keys) do
    Enum.reduce_while(keys, :ok, fn key, :ok ->
      case Store.delete(store, key) do
        :ok -> {:cont, :ok}
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
  end

  defp append(%__MODULE__{} = manifest, table_ref, record, nil) do
    with {:ok, path} <- log_path(manifest, table_ref) do
      path |> write_line(record) |> tag_append(manifest, table_ref)
    end
  end

  defp append(%__MODULE__{} = manifest, table_ref, record, {:hot_log, fd}) do
    fd |> write_sync(record) |> tag_append(manifest, table_ref)
  end

  defp tag_append({:ok, bytes}, %__MODULE__{table: table}, table_ref) do
    :ets.update_counter(sizes(table), table_ref, {2, bytes}, {table_ref, 0, 0})

    :ok
  end

  defp tag_append({:error, reason}, _manifest, _table_ref),
    do: {:error, {:log_append_failed, reason}}

  defp write_line(path, record) do
    with {:ok, fd} <- held_fd(path) do
      result = write_sync(fd, record)

      :file.close(fd)

      result
    end
  end

  defp write_sync(fd, record) do
    line = [JSON.encode!(record), "\n"]

    with :ok <- :file.write(fd, line),
         :ok <- :file.sync(fd) do
      {:ok, IO.iodata_length(line)}
    end
  end

  defp held_fd(path) do
    with :ok <- File.mkdir_p(Path.dirname(path)) do
      :file.open(path, [:append, :raw, :binary])
    end
  end

  @spec write_records(String.t(), Enumerable.t([map()])) ::
          {:ok, non_neg_integer(), non_neg_integer()} | {:error, term()}
  defp write_records(path, parts) do
    with {:ok, fd} <- :file.open(path, [:write, :raw, :binary]) do
      result =
        with {:ok, _bytes, _records} = written <-
               Enum.reduce_while(parts, {:ok, 0, 0}, &write_part(fd, &1, &2)),
             :ok <- :file.sync(fd),
             do: written

      :file.close(fd)

      result
    end
  end

  defp write_part(fd, records, {:ok, bytes, written}) do
    lines = Enum.map(records, &[JSON.encode!(&1), "\n"])

    case :file.write(fd, lines) do
      :ok -> {:cont, {:ok, bytes + IO.iodata_length(lines), written + length(records)}}
      {:error, reason} -> {:halt, {:error, reason}}
    end
  end

  defp read_log(%__MODULE__{} = manifest, table_ref) do
    with {:ok, path} <- log_path(manifest, table_ref) do
      case File.read(path) do
        {:ok, contents} -> parse_and_repair(path, contents)
        {:error, :enoent} -> {:ok, []}
        {:error, reason} -> {:error, {:log_unreadable, reason}}
      end
    end
  end

  defp parse_and_repair(path, contents) do
    with {:ok, records, valid_bytes} <- parse_contents(contents),
         :ok <- truncate_torn_tail(path, contents, valid_bytes) do
      {:ok, records}
    end
  end

  defp parse_contents(contents),
    do: parse_lines(String.split(contents, "\n"), 1, 0, [])

  defp parse_lines([""], _index, offset, acc), do: {:ok, Enum.reverse(acc), offset}
  defp parse_lines([_torn], _index, offset, acc), do: {:ok, Enum.reverse(acc), offset}

  defp parse_lines(["" | rest], index, offset, acc),
    do: parse_lines(rest, index + 1, offset + 1, acc)

  defp parse_lines([line | rest], index, offset, acc) do
    case JSON.decode(line) do
      {:ok, record} ->
        parse_lines(rest, index + 1, offset + byte_size(line) + 1, [record | acc])

      {:error, _reason} when rest == [""] ->
        {:ok, Enum.reverse(acc), offset}

      {:error, reason} ->
        {:error, {:corrupt_log, index, reason}}
    end
  end

  defp truncate_torn_tail(_path, contents, valid_bytes)
       when byte_size(contents) == valid_bytes,
       do: :ok

  defp truncate_torn_tail(path, _contents, valid_bytes) do
    case :file.open(path, [:read, :write, :raw, :binary]) do
      {:ok, fd} ->
        result =
          with {:ok, _position} <- :file.position(fd, valid_bytes),
               :ok <- :file.truncate(fd) do
            :file.sync(fd)
          end

        :file.close(fd)

        case result do
          :ok -> :ok
          {:error, reason} -> {:error, {:log_repair_failed, reason}}
        end

      {:error, reason} ->
        {:error, {:log_repair_failed, reason}}
    end
  end

  defp replay(records) do
    Enum.reduce_while(records, {:ok, {%{}, %{}, MapSet.new()}}, fn record, {:ok, acc} ->
      case apply_record(record, acc) do
        {:ok, acc} -> {:cont, {:ok, acc}}
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
    |> case do
      {:ok, {entries, tombstones, owed}} ->
        {:ok, entries |> Map.values() |> Enum.sort_by(& &1.id), Map.values(tombstones),
         MapSet.to_list(owed)}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp apply_record(%{"op" => "add"} = record, {entries, tombstones, owed}) do
    with {:ok, entry} <- Entry.from_record(record) do
      {:ok, {Map.put(entries, entry.id, entry), tombstones, owed}}
    end
  end

  defp apply_record(%{"op" => "retire", "ids" => ids} = record, {entries, tombstones, owed}) do
    snapshot = record["sealed_at"]
    retired_at = record["retired_at"]

    {:ok,
     {Enum.reduce(ids, entries, fn id, entries ->
        case Map.fetch(entries, id) do
          {:ok, entry} -> Map.put(entries, id, Entry.seal(entry, snapshot, retired_at))
          :error -> entries
        end
      end), tombstones, owed}}
  end

  defp apply_record(
         %{"op" => "claim", "ids" => ids, "keys" => keys},
         {entries, tombstones, owed}
       ) do
    {:ok,
     {Enum.reduce(ids, entries, fn id, entries ->
        case Map.fetch(entries, id) do
          {:ok, entry} -> Map.put(entries, id, Entry.claim(entry, keys))
          :error -> entries
        end
      end), tombstones, owed}}
  end

  # The tombstone derives from the released ids' claim_keys at this log
  # position, so a release logged by any version replays the same (T-386).
  defp apply_record(%{"op" => "release", "ids" => ids}, {entries, tombstones, owed}) do
    keys =
      Enum.find_value(ids, [], fn id ->
        case Map.fetch(entries, id) do
          {:ok, %Entry{claim_keys: [_ | _] = keys}} -> keys
          _unclaimed -> nil
        end
      end)

    entries =
      Enum.reduce(ids, entries, fn id, entries ->
        case Map.fetch(entries, id) do
          {:ok, entry} -> Map.put(entries, id, Entry.claim(entry, []))
          :error -> entries
        end
      end)

    {:ok, {entries, put_tombstone(tombstones, keys, ids), owed}}
  end

  defp apply_record(
         %{"op" => "tombstone", "keys" => keys, "ids" => ids},
         {entries, tombstones, owed}
       ),
       do: {:ok, {entries, put_tombstone(tombstones, keys, ids), owed}}

  defp apply_record(%{"op" => "reconciled", "keys" => keys}, {entries, tombstones, owed}),
    do: {:ok, {entries, Map.delete(tombstones, keys), owed}}

  defp apply_record(%{"op" => "drop", "ids" => ids}, {entries, tombstones, owed}),
    do: {:ok, {Map.drop(entries, ids), tombstones, owed}}

  defp apply_record(%{"op" => "drop_owed", "ids" => ids}, {entries, tombstones, owed}),
    do: {:ok, {entries, tombstones, Enum.reduce(ids, owed, &MapSet.put(&2, &1))}}

  defp apply_record(%{"op" => "drop_settled", "ids" => ids}, {entries, tombstones, owed}),
    do: {:ok, {entries, tombstones, Enum.reduce(ids, owed, &MapSet.delete(&2, &1))}}

  defp apply_record(record, _acc), do: {:error, {:unknown_record, record}}

  defp tombstone_record(tombstone),
    do: %{"op" => "tombstone", "keys" => tombstone.keys, "ids" => tombstone.ids}

  defp owed_record(ids), do: %{"op" => "drop_owed", "ids" => ids}

  defp put_tombstone(tombstones, [], _ids), do: tombstones

  defp put_tombstone(tombstones, keys, ids),
    do: Map.put(tombstones, keys, %{keys: keys, ids: ids})

  defp now, do: System.os_time(:millisecond)
end
