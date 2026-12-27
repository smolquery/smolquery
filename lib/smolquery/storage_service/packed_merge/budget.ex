defmodule Smolquery.StorageService.PackedMerge.Budget do
  @moduledoc """
  The time that one merge of `Smolquery.StorageService.PackedMerge` may take.

  DuckDB runs a merge in a few long calls, and each has a timeout of its own. A
  merge in Rust is many short calls and the copies of its inputs, so none of them
  says how long the whole may take. It has one budget instead, the runtime's
  `merge_copy_timeout_ms`, that starts with the merge.

  A short call is not interrupted: `check/2` stands between two of them. A copy
  from a store has no bound of its own, since each piece that arrives and each
  retry starts a new wait. `call/3` runs it in a process of its own and kills
  that process when the budget ends, whatever it waits for. Its socket and its
  file close with it.

  A budget that ran out is `{:error, {:merge_timed_out, step, ms}}`: the step
  that was next or not done, and the whole budget. It is no
  `Smolquery.Engine.CallExited`, because no engine is left busy by it.
  """

  @enforce_keys [:ms, :ends_at]
  defstruct @enforce_keys

  @type t :: %__MODULE__{ms: pos_integer(), ends_at: integer()}

  @typedoc "What a merge was at: the copy of an input, its rows, or the row groups of the output."
  @type step :: :copy_input | :read_input | :write_output

  @type timed_out :: {:error, {:merge_timed_out, step(), ms :: pos_integer()}}

  @typep outcome(result) ::
           {:returned, result}
           | {:raised, :error | :exit | :throw, term(), Exception.stacktrace()}

  @doc "A budget of `ms` milliseconds that starts now."
  @spec start(pos_integer()) :: t()
  def start(ms), do: %__MODULE__{ms: ms, ends_at: now() + ms}

  @doc "Whether there is time left for `step`."
  @spec check(t(), step()) :: :ok | timed_out()
  def check(%__MODULE__{} = budget, step) do
    if left(budget) > 0, do: :ok, else: timed_out(budget, step)
  end

  @doc """
  What `call` answers, if it does so within the budget. It runs in a process that
  is linked to the caller, and what it raises is raised here.
  """
  @spec call(t(), step(), (-> result)) :: result | timed_out() when result: term()
  def call(%__MODULE__{} = budget, step, call) do
    with :ok <- check(budget, step) do
      task = Task.async(fn -> outcome(call) end)

      case Task.yield(task, left(budget)) || Task.shutdown(task, :brutal_kill) do
        {:ok, {:returned, result}} -> result
        {:ok, {:raised, kind, reason, stacktrace}} -> :erlang.raise(kind, reason, stacktrace)
        {:exit, reason} -> exit(reason)
        nil -> timed_out(budget, step)
      end
    end
  end

  @spec outcome((-> result)) :: outcome(result) when result: term()
  defp outcome(call) do
    {:returned, call.()}
  catch
    kind, reason -> {:raised, kind, reason, __STACKTRACE__}
  end

  @spec left(t()) :: non_neg_integer()
  defp left(%__MODULE__{ends_at: ends_at}), do: max(ends_at - now(), 0)

  @spec timed_out(t(), step()) :: timed_out()
  defp timed_out(%__MODULE__{ms: ms}, step), do: {:error, {:merge_timed_out, step, ms}}

  @spec now() :: integer()
  defp now, do: System.monotonic_time(:millisecond)
end
