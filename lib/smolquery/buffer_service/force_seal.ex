defmodule Smolquery.BufferService.ForceSeal do
  @moduledoc """
  Seals a table's hot tier now, and waits until it is sealed (PL-84 D1).

  The operator form of what `Smolquery.BufferService.Drain` does to a node
  that leaves: `TableBuffer.force_seal/2` flushes the accumulator and claims
  every unsealed entry in valve-sized claims, past the size and age
  thresholds, and the wait polls until the storage service has sealed and
  retired them. The drain and this module share that loop, `until_sealed/5`.

  ## The wait ends at a watermark, not at an empty table

  A table that takes writes is never empty, so "wait until nothing is
  unsealed" would wait for as long as writes go on. A forced seal waits for
  what the buffer held when it was called: the first force flushes the
  accumulator and its commits settle before it returns, so every row held at
  the call is in an entry whose ULID timestamp is at or before the time read
  just after. The wait is over when the oldest unsealed entry is newer than
  that, or there is none. Key order is age order in the manifest, so that is
  one `HotManifest.pending/3` read with a limit of one per poll, the read the
  drain already makes.

  ## Only the owner seals

  `TableBuffer` signals a forced claim only on the ring owner, so the call
  runs there and answers `{:error, :not_owner}` anywhere else. A follower's
  copy retires with the owner's retire. A tail a former owner adopted after
  a ring change seals through its own seal check, not through this call.

  ## Forcing lifts no limit

  The claims go to the sealer like any other: its `max_concurrent_seals` and
  its backoff still hold, and each claim is bounded by the claim byte valve.
  A force skips the wait for a threshold, nothing else. A timeout does not
  cancel the seals in flight; they finish in the background, and a second
  call signals the same frozen claims rather than new ones.
  """

  require Logger

  alias Smolquery.BufferService.HotManifest
  alias Smolquery.BufferService.RingEpoch
  alias Smolquery.BufferService.Runtime
  alias Smolquery.BufferService.TableBuffer
  alias Smolquery.Segments.Id
  alias Smolquery.Segments.Store

  @default_poll_ms 250
  @default_timeout_ms 60_000

  @typedoc "A table's unsealed depth: entries and their bytes."
  @type depth :: %{entries: non_neg_integer(), bytes: non_neg_integer()}

  @typedoc "What a forced seal of one table did on its owner."
  @type report :: %{
          table_ref: Store.table_ref(),
          node: node(),
          before: depth(),
          after: depth(),
          elapsed_ms: non_neg_integer()
        }

  @typedoc """
  The newest entry timestamp, in milliseconds, a wait must see sealed;
  `:all` waits for every entry.
  """
  @type watermark :: non_neg_integer() | :all

  @doc """
  Force-seals `table_ref` on this node, its owner, and waits until every row
  it held at the call is sealed.

  Options: `:timeout_ms` (default #{@default_timeout_ms}) and `:poll_ms`
  (default #{@default_poll_ms}). At the timeout it answers
  `{:error, {:seal_timeout, report}}`, with the depth left.
  """
  @spec table(Runtime.t(), Store.table_ref(), keyword()) ::
          {:ok, report()} | {:error, :not_owner | {:seal_timeout, report()}}
  def table(%Runtime{} = runtime, table_ref, opts \\ []) do
    if RingEpoch.owner?(runtime.name, table_ref) do
      runtime |> seal_all([table_ref], opts) |> single()
    else
      {:error, :not_owner}
    end
  end

  @doc """
  Force-seals every table this node owns and holds a buffer for, at the same
  time, and waits for each as `table/3` does. Answers one report per table,
  sealed and timed out apart.
  """
  @spec owned(Runtime.t(), keyword()) :: %{sealed: [report()], timed_out: [report()]}
  def owned(%Runtime{} = runtime, opts \\ []) do
    tables =
      Enum.filter(running_tables(runtime), &RingEpoch.owner?(runtime.name, &1))

    seal_all(runtime, tables, opts)
  end

  @doc """
  Forces a seal of every table `tables_fun` names, again on every poll, until
  none of them holds an unsealed entry at or before `watermark`, or
  `deadline` (monotonic milliseconds) passes.

  The tables are read from `tables_fun` on every pass, so a buffer started
  after the first pass is forced too, and the force repeats, because entries
  a normal seal's live claim held on one pass are claimable on a later one.
  Answers the tables still pending at the deadline.
  """
  @spec until_sealed(
          Runtime.t(),
          (-> [Store.table_ref()]),
          watermark(),
          integer(),
          pos_integer()
        ) :: :ok | {:error, {:timeout, [Store.table_ref()]}}
  def until_sealed(%Runtime{} = runtime, tables_fun, watermark, deadline, poll_ms) do
    tables = tables_fun.()
    Enum.each(tables, &force(runtime, &1))

    case Enum.filter(tables, &unsealed?(runtime, &1, watermark)) do
      [] ->
        :ok

      pending ->
        if System.monotonic_time(:millisecond) >= deadline do
          {:error, {:timeout, pending}}
        else
          Process.sleep(poll_ms)
          until_sealed(runtime, tables_fun, watermark, deadline, poll_ms)
        end
    end
  end

  @doc """
  The tables this node runs a buffer for, owned or not.
  """
  @spec running_tables(Runtime.t()) :: [Store.table_ref()]
  def running_tables(%Runtime{} = runtime) do
    Registry.select(Runtime.registry(runtime.name), [{{:"$1", :_, :_}, [], [:"$1"]}])
  end

  @doc """
  Flushes and force-signals `table_ref`'s running buffer, if one runs here.

  A buffer that does not answer in time is logged and skipped: the wait
  sees its entries still pending and forces it again on the next pass.
  """
  @spec force(Runtime.t(), Store.table_ref()) :: :ok
  def force(%Runtime{} = runtime, table_ref) do
    case Registry.lookup(Runtime.registry(runtime.name), table_ref) do
      [{pid, _load}] -> TableBuffer.force_seal(pid, runtime.write_timeout_ms + 1_000)
      [] -> :ok
    end
  catch
    :exit, reason ->
      Logger.warning("force-seal of #{inspect(table_ref)} failed: #{inspect(reason)}")
      :ok
  end

  defp seal_all(runtime, tables, opts) do
    started = System.monotonic_time(:millisecond)
    deadline = started + Keyword.get(opts, :timeout_ms, @default_timeout_ms)
    poll_ms = Keyword.get(opts, :poll_ms, @default_poll_ms)
    before = Map.new(tables, &{&1, HotManifest.depth(runtime.manifest, &1)})

    Enum.each(tables, &force(runtime, &1))
    watermark = System.os_time(:millisecond)

    pending =
      case until_sealed(runtime, fn -> tables end, watermark, deadline, poll_ms) do
        :ok -> []
        {:error, {:timeout, pending}} -> pending
      end

    elapsed_ms = System.monotonic_time(:millisecond) - started

    {timed_out, sealed} =
      tables
      |> Enum.map(&report(runtime, &1, Map.fetch!(before, &1), elapsed_ms))
      |> Enum.split_with(&(&1.table_ref in pending))

    %{sealed: sealed, timed_out: timed_out}
  end

  defp single(%{sealed: [report], timed_out: []}), do: {:ok, report}
  defp single(%{sealed: [], timed_out: [report]}), do: {:error, {:seal_timeout, report}}

  defp report(runtime, table_ref, before, elapsed_ms) do
    %{
      table_ref: table_ref,
      node: node(),
      before: before,
      after: HotManifest.depth(runtime.manifest, table_ref),
      elapsed_ms: elapsed_ms
    }
  end

  defp unsealed?(runtime, table_ref, watermark) do
    runtime.manifest
    |> HotManifest.pending(table_ref, 1)
    |> held_at?(watermark)
  end

  defp held_at?([], _watermark), do: false
  defp held_at?([_oldest], :all), do: true
  defp held_at?([oldest], watermark), do: not newer?(oldest.id, watermark)

  defp newer?(id, watermark) do
    case Id.timestamp(id) do
      {:ok, timestamp} -> timestamp > watermark
      :error -> false
    end
  end
end
