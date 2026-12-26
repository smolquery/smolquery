defmodule Smolquery.StorageService.PackedMerge.BudgetTest do
  use ExUnit.Case, async: true

  alias Smolquery.StorageService.PackedMerge.Budget

  test "has time for a step until it ends, and then names the step and itself" do
    budget = Budget.start(20)
    assert Budget.check(Budget.start(60_000), :read_input) == :ok

    Process.sleep(21)
    assert Budget.check(budget, :read_input) == {:error, {:merge_timed_out, :read_input, 20}}
  end

  test "answers what a call answered in time" do
    assert Budget.call(Budget.start(60_000), :copy_input, fn -> {:ok, :copied} end) ==
             {:ok, :copied}
  end

  test "ends a call that is still running, and its process with it" do
    test = self()

    waiting = fn ->
      send(test, {:running, self()})
      Process.sleep(:infinity)
    end

    assert Budget.call(Budget.start(200), :copy_input, waiting) ==
             {:error, {:merge_timed_out, :copy_input, 200}}

    assert_received {:running, process}
    refute Process.alive?(process)
    refute_received _message
  end

  test "does not start a call when it has ended" do
    budget = Budget.start(1)
    Process.sleep(2)
    call = fn -> flunk("the call was started") end

    assert Budget.call(budget, :copy_input, call) ==
             {:error, {:merge_timed_out, :copy_input, 1}}
  end

  test "raises in the caller what the call raised" do
    budget = Budget.start(60_000)

    assert_raise ArgumentError, "wrong", fn ->
      Budget.call(budget, :copy_input, fn -> raise ArgumentError, "wrong" end)
    end

    assert catch_exit(Budget.call(budget, :copy_input, fn -> exit(:no_pool) end)) == :no_pool
    assert catch_throw(Budget.call(budget, :copy_input, fn -> throw(:ball) end)) == :ball
  end

  test "a call does not outlive a caller that is killed" do
    test = self()

    caller =
      spawn(fn ->
        Budget.call(Budget.start(60_000), :copy_input, fn ->
          send(test, {:running, self()})
          Process.sleep(:infinity)
        end)
      end)

    assert_receive {:running, process}
    monitor = Process.monitor(process)
    Process.exit(caller, :kill)
    assert_receive {:DOWN, ^monitor, :process, ^process, :killed}
  end
end
