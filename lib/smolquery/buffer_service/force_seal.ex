defmodule Smolquery.BufferService.ForceSeal do
  @moduledoc """
  Seals a table's hot tier now, and waits until it is sealed (PL-84 D1).

  The operator's call goes through `TableBuffer.seal_held/3`; the drain's
  goes through `TableBuffer.force_seal/2` and `until_sealed/4`. They differ
  on purpose: a draining node must leave nothing unclaimed, so its force
  claims the whole tail at once, past `max_live_claims`. An operator's flush
  keeps every limit of a normal seal.

  ## The wait ends at a watermark, not at an empty table

  A table that takes writes is never empty, so "wait until nothing is
  unsealed" would wait for as long as writes go on. A forced seal waits for
  what the buffer held when it was called. The first `seal_held/3` commits
  the accumulator once and answers the time read in the buffer after the
  commit settled, on the clock entry ULIDs are stamped with
  (`System.system_time/1`, as `Smolquery.Segments.Id.generate/0`). Every row
  held at the call is in an entry at or before it. The wait is over when the
  oldest unsealed entry is newer than that, or there is none. Key order is
  age order in the manifest, so that is one `HotManifest.pending/3` read with
  a limit of one per poll.

  Each poll calls `seal_held/3` again with the watermark. It commits nothing,
  so group commit goes on for new rows. It signals the live claims again and
  claims more held entries, up to `max_live_claims`.

  ## One task per table, one deadline

  `owned/2` waits for each table in its own task, and every call to a buffer
  is capped by the time left. So a node answers close to its deadline with a
  report for every table, sealed or timed out, and not an RPC timeout.

  ## Only the owner seals

  `TableBuffer` claims for an operator only on the ring owner, so the call
  runs there and answers `{:error, :not_owner}` anywhere else. A follower's
  copy retires with the owner's retire. A tail a former owner adopted after
  a ring change seals through its own seal check, not through this call.

  ## Forcing lifts no limit

  The claims go to the sealer like any other: its `max_concurrent_seals` and
  its backoff still hold, each claim is bounded by the claim valves, and no
  more than `max_live_claims` are outstanding. A force skips the wait for a
  threshold, nothing else. A timeout does not cancel the seals in flight;
  they finish in the background, and a second call signals the same frozen
  claims rather than new ones.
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
      case seal_one(runtime, table_ref, deadline(opts), poll_ms(opts)) do
        {:sealed, report} -> {:ok, report}
        {:timed_out, report} -> {:error, {:seal_timeout, report}}
      end
    else
      {:error, :not_owner}
    end
  end

  @doc """
  Force-seals every table this node owns and holds a buffer for, each in its
  own task against one deadline, and waits for each as `table/3` does.
  Answers one report per table, sealed and timed out apart.
  """
  @spec owned(Runtime.t(), keyword()) :: %{sealed: [report()], timed_out: [report()]}
  def owned(%Runtime{} = runtime, opts \\ []) do
    deadline = deadline(opts)
    poll_ms = poll_ms(opts)

    runtime
    |> running_tables()
    |> Enum.filter(&RingEpoch.owner?(runtime.name, &1))
    |> Task.async_stream(&seal_one(runtime, &1, deadline, poll_ms),
      ordered: false,
      timeout: :infinity
    )
    |> Enum.reduce(%{sealed: [], timed_out: []}, fn
      {:ok, {:sealed, report}}, acc -> %{acc | sealed: [report | acc.sealed]}
      {:ok, {:timed_out, report}}, acc -> %{acc | timed_out: [report | acc.timed_out]}
    end)
  end

  @doc """
  The drain's wait: forces a seal of every table `tables_fun` names, again
  on every poll, until none of them holds an unsealed entry, or `deadline`
  (monotonic milliseconds) passes.

  The tables are read from `tables_fun` on every pass, so a buffer started
  after the first pass is forced too, and the force repeats, because entries
  a normal seal's live claim held on one pass are claimable on a later one.
  The force is `TableBuffer.force_seal/2`, which claims past
  `max_live_claims`: a leaving node must leave nothing unclaimed. Answers
  the tables still pending at the deadline.
  """
  @spec until_sealed(Runtime.t(), (-> [Store.table_ref()]), integer(), pos_integer()) ::
          :ok | {:error, {:timeout, [Store.table_ref()]}}
  def until_sealed(%Runtime{} = runtime, tables_fun, deadline, poll_ms) do
    tables = tables_fun.()
    Enum.each(tables, &force(runtime, &1))

    case Enum.filter(tables, &unsealed?(runtime, &1, :all)) do
      [] ->
        :ok

      pending ->
        if remaining(deadline) <= 0 do
          {:error, {:timeout, pending}}
        else
          Process.sleep(poll_ms)
          until_sealed(runtime, tables_fun, deadline, poll_ms)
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

  defp seal_one(runtime, table_ref, deadline, poll_ms) do
    started = System.monotonic_time(:millisecond)
    before = HotManifest.depth(runtime.manifest, table_ref)

    watermark =
      case hold(runtime, table_ref, nil, deadline) do
        {:ok, watermark} -> watermark
        :unheld -> System.system_time(:millisecond)
      end

    outcome = wait_held(runtime, table_ref, watermark, deadline, poll_ms)

    {outcome, report(runtime, table_ref, before, System.monotonic_time(:millisecond) - started)}
  end

  defp wait_held(runtime, table_ref, watermark, deadline, poll_ms) do
    cond do
      not unsealed?(runtime, table_ref, watermark) ->
        :sealed

      remaining(deadline) <= 0 ->
        :timed_out

      true ->
        Process.sleep(min(poll_ms, remaining(deadline)))
        hold(runtime, table_ref, watermark, deadline)
        wait_held(runtime, table_ref, watermark, deadline, poll_ms)
    end
  end

  defp hold(runtime, table_ref, watermark, deadline) do
    timeout = max(min(runtime.write_timeout_ms + 1_000, remaining(deadline)), 1)

    with [{pid, _load}] <- Registry.lookup(Runtime.registry(runtime.name), table_ref),
         {:ok, watermark} <- TableBuffer.seal_held(pid, watermark, timeout) do
      {:ok, watermark}
    else
      _unheld -> :unheld
    end
  catch
    :exit, reason ->
      Logger.warning("force-seal of #{inspect(table_ref)} did not answer: #{inspect(reason)}")
      :unheld
  end

  defp deadline(opts),
    do: System.monotonic_time(:millisecond) + Keyword.get(opts, :timeout_ms, @default_timeout_ms)

  defp poll_ms(opts), do: Keyword.get(opts, :poll_ms, @default_poll_ms)

  defp remaining(deadline), do: deadline - System.monotonic_time(:millisecond)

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
