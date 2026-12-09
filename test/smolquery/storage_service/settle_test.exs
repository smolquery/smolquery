defmodule Smolquery.StorageService.SettleTest do
  use ExUnit.Case, async: true

  alias Smolquery.StorageService.Settle

  @events {"analytics", "events"}
  @clicks {"analytics", "clicks"}

  defp unique_name, do: :"settle_#{:erlang.unique_integer([:positive])}"

  test "a table nothing has passed over or changed reads all nil" do
    name = unique_name()
    :ok = Settle.new(name)

    assert Settle.read(name, @events) == %{last_pass_at: nil, work_left: nil, last_change_at: nil}
  end

  test "records the last pass, whether it left work, and the last change" do
    name = unique_name()
    :ok = Settle.new(name)

    :ok = Settle.passed(name, [@events, @clicks], 1_000, MapSet.new([@clicks]))
    :ok = Settle.changed(name, @clicks)

    assert %{last_pass_at: 1_000, work_left: false, last_change_at: nil} =
             Settle.read(name, @events)

    assert %{last_pass_at: 1_000, work_left: true, last_change_at: changed_at} =
             Settle.read(name, @clicks)

    assert changed_at >= 1_000

    :ok = Settle.passed(name, [@clicks], 2_000, MapSet.new())
    assert %{last_pass_at: 2_000, work_left: false} = Settle.read(name, @clicks)
  end

  test "prune drops every row of a table the catalog no longer lists" do
    name = unique_name()
    :ok = Settle.new(name)
    :ok = Settle.passed(name, [@events, @clicks], 1_000, MapSet.new())
    :ok = Settle.changed(name, @clicks)

    :ok = Settle.prune(name, [@events])

    assert %{last_pass_at: 1_000} = Settle.read(name, @events)
    assert Settle.read(name, @clicks) == %{last_pass_at: nil, work_left: nil, last_change_at: nil}
  end

  test "every write is a no-op, and every read nil, without the table" do
    name = unique_name()

    assert Settle.passed(name, [@events], 1, MapSet.new()) == :ok
    assert Settle.changed(name, @events) == :ok
    assert Settle.prune(name, []) == :ok
    assert Settle.read(name, @events) == %{last_pass_at: nil, work_left: nil, last_change_at: nil}
  end

  test "now/0 is wall-clock milliseconds" do
    assert_in_delta Settle.now(), System.os_time(:millisecond), 1_000
  end
end
