defmodule Smolquery.StorageService.Settle do
  @moduledoc """
  What this storage node knows about a table's background work, read without
  a data scan and without a call to a busy process (PL-84 D3).

  The question a benchmark or an operator asks after the writes stop is "is
  anything still going to happen to this table?". Two facts answer it on a
  node:

    * **the last pass** — when this node's compaction scheduler last began a
      pass over the table (a sweep, or a forced pass), and whether that pass
      left work: it compacted something, which may leave more, or it left the
      table deferred, waiting, or cooling after a failure
    * **the last change** — when a seal or a compaction this node ran last
      committed new segments of the table

  A table is settled on this node when its last pass found nothing to do
  and began after the last change anywhere, because only a pass that began
  after a change can have seen the segments it made.
  `Smolquery.StorageService.Client.background/2` gathers every node's facts.

  ## Kept in one ETS table the service supervisor owns

  The scheduler and the sealer write; they do not own. A restarted sealer
  that owned the table would forget a seal, and the table would read
  settled while the segments it made wait for a pass. The supervisor lives
  as long as the service, so the facts do too. A row is one table: `{{:pass,
  table_ref}, began_at, work_left?}` or `{{:change, table_ref}, at}`. A
  sweep removes the rows of tables the catalog no longer lists, so the table
  is bounded by the table count. Every write is a no-op when the table does
  not exist, as in a test that starts a scheduler on its own.

  Times are wall-clock milliseconds, so comparing a change on one node with
  a pass on another assumes their clocks agree to well within a sweep
  interval.
  """

  alias Smolquery.Segments.Store
  alias Smolquery.StorageService.Runtime

  @typedoc "One node's facts about one table."
  @type facts :: %{
          last_pass_at: non_neg_integer() | nil,
          work_left: boolean() | nil,
          last_change_at: non_neg_integer() | nil
        }

  @doc """
  Creates the instance's table, owned by the calling process.
  """
  @spec new(atom()) :: :ok
  def new(name) do
    :ets.new(table(name), [:named_table, :public, :set, write_concurrency: true])
    :ok
  end

  @doc """
  Records a pass that began at `began_at` over `tables`, with `busy` the
  tables it left work on.
  """
  @spec passed(atom(), [Store.table_ref()], non_neg_integer(), MapSet.t()) :: :ok
  def passed(name, tables, began_at, busy) do
    write(name, fn table ->
      :ets.insert(
        table,
        for(ref <- tables, do: {{:pass, ref}, began_at, MapSet.member?(busy, ref)})
      )
    end)
  end

  @doc """
  Records new segments of `table_ref` committed now.
  """
  @spec changed(atom(), Store.table_ref()) :: :ok
  def changed(name, table_ref) do
    write(name, &:ets.insert(&1, {{:change, table_ref}, now()}))
  end

  @doc """
  Removes the rows of every table not in `listed`.
  """
  @spec prune(atom(), [Store.table_ref()]) :: :ok
  def prune(name, listed) do
    keep = MapSet.new(listed)

    write(name, fn table ->
      table
      |> :ets.select([{{:"$1", :_, :_}, [], [:"$1"]}, {{:"$1", :_}, [], [:"$1"]}])
      |> Enum.reject(fn {_kind, ref} -> MapSet.member?(keep, ref) end)
      |> Enum.each(&:ets.delete(table, &1))
    end)
  end

  @doc """
  This node's facts about `table_ref`; all `nil` when it has none.
  """
  @spec read(atom(), Store.table_ref()) :: facts()
  def read(name, table_ref) do
    table = table(name)

    {last_pass_at, work_left} =
      case lookup(table, {:pass, table_ref}) do
        [{_key, began_at, work_left}] -> {began_at, work_left}
        [] -> {nil, nil}
      end

    last_change_at =
      case lookup(table, {:change, table_ref}) do
        [{_key, at}] -> at
        [] -> nil
      end

    %{last_pass_at: last_pass_at, work_left: work_left, last_change_at: last_change_at}
  end

  @doc """
  Wall-clock milliseconds, the unit every fact is in.
  """
  @spec now() :: non_neg_integer()
  def now, do: System.os_time(:millisecond)

  defp lookup(table, key) do
    if :ets.whereis(table) == :undefined, do: [], else: :ets.lookup(table, key)
  end

  defp write(name, insert) do
    table = table(name)

    if :ets.whereis(table) != :undefined, do: insert.(table)

    :ok
  end

  defp table(name), do: Module.concat(Runtime.scheduler(name), "Settle")
end
