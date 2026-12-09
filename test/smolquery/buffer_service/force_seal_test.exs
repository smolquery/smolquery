defmodule Smolquery.BufferService.ForceSealTest do
  @moduledoc """
  PL-84 D1's forced seal, through `Smolquery.BufferService.Client` and
  straight on `Smolquery.BufferService.ForceSeal`, with
  `Smolquery.Test.SealCollector` standing in for the sealer as in
  `drain_test.exs`: the test retires a claim when it wants it sealed.
  """

  use ExUnit.Case, async: false

  alias Smolquery.BufferService
  alias Smolquery.BufferService.Client
  alias Smolquery.BufferService.ForceSeal
  alias Smolquery.BufferService.RingEpoch
  alias Smolquery.BufferService.Runtime
  alias Smolquery.Cluster.ConfigStore.Memory
  alias Smolquery.Schema
  alias Smolquery.Test.SealCollector

  @moduletag :tmp_dir

  @table_a {"analytics", "events_a"}
  @table_b {"analytics", "events_b"}

  defp batch(range) do
    %{schema: Schema.new!([{"id", :int64}]), rows: for(i <- range, do: %{"id" => i})}
  end

  defp start_buffer_service(context) do
    name = :"force_seal_#{:erlang.unique_integer([:positive])}"

    options = [
      name: name,
      dir: Path.join(context.tmp_dir, "buffer"),
      flush_interval_ms: 25,
      maintenance_interval_ms: 20,
      seal_consumer: {SealCollector, self()},
      seal_max_files: 1_000_000,
      seal_max_bytes: 1_000_000_000,
      seal_max_age_ms: 60_000,
      retire_grace_ms: 600_000
    ]

    start_supervised!({BufferService.Supervisor, options}, id: name)
    on_exit(fn -> Runtime.delete(name) end)

    name
  end

  defp retire_next(name, table_ref) do
    assert_receive {:seal_ready, ^table_ref, claim}, 2_000
    :ok = Client.retire(name, table_ref, claim.ids, 1)
    claim
  end

  defp force(name, table_ref, opts \\ []) do
    Task.async(fn ->
      Client.force_seal(name, table_ref, Keyword.merge([poll_ms: 10, timeout_ms: 2_000], opts))
    end)
  end

  test "seals what the table holds, past the seal thresholds, and reports the depth", context do
    name = start_buffer_service(context)
    {:ok, _ack} = Client.write_batch(name, @table_a, batch(1..3))

    refute_receive {:seal_ready, @table_a, _claim}, 100

    sealing = force(name, @table_a)
    retire_next(name, @table_a)

    assert {:ok, report} = Task.await(sealing)
    assert report.table_ref == @table_a
    assert report.node == node()
    assert report.before.entries == 1
    assert report.before.bytes > 0
    assert report.after == %{entries: 0, bytes: 0}
  end

  test "a table with nothing unsealed answers at once, and signals nothing", context do
    name = start_buffer_service(context)

    assert {:ok, report} = Client.force_seal(name, @table_a, timeout_ms: 500)
    assert report.before == %{entries: 0, bytes: 0}
    assert report.after == %{entries: 0, bytes: 0}
    refute_receive {:seal_ready, _table_ref, _claim}, 50
  end

  test "is idempotent: a second call waits on the same frozen claim", context do
    name = start_buffer_service(context)
    {:ok, _ack} = Client.write_batch(name, @table_a, batch(1..2))

    first = force(name, @table_a)
    assert_receive {:seal_ready, @table_a, claim}, 2_000
    second = force(name, @table_a)
    assert_receive {:seal_ready, @table_a, ^claim}, 2_000

    :ok = Client.retire(name, @table_a, claim.ids, 1)

    assert {:ok, %{after: %{entries: 0}}} = Task.await(first)
    assert {:ok, %{after: %{entries: 0}}} = Task.await(second)
  end

  test "waits only for the rows held at the call, not for rows written after it", context do
    name = start_buffer_service(context)
    {:ok, _ack} = Client.write_batch(name, @table_a, batch(1..2))

    sealing = force(name, @table_a)
    assert_receive {:seal_ready, @table_a, claim}, 2_000
    Process.sleep(20)
    {:ok, _ack} = Client.write_batch(name, @table_a, batch(3..4))
    :ok = Client.retire(name, @table_a, claim.ids, 1)

    assert {:ok, report} = Task.await(sealing)
    assert report.after.entries == 1
  end

  test "times out with the depth left, and leaves the seal to go on", context do
    name = start_buffer_service(context)
    {:ok, _ack} = Client.write_batch(name, @table_a, batch(1..1))

    assert {:error, {:seal_timeout, report}} =
             Client.force_seal(name, @table_a, poll_ms: 10, timeout_ms: 200)

    assert report.after.entries == 1
    assert_received {:seal_ready, @table_a, claim}

    :ok = Client.retire(name, @table_a, claim.ids, 1)
    assert {:ok, %{after: %{entries: 0}}} = Client.force_seal(name, @table_a, timeout_ms: 500)
  end

  test "force_seal_all seals every table each buffer node owns, and answers per node",
       context do
    name = start_buffer_service(context)
    {:ok, _ack} = Client.write_batch(name, @table_a, batch(1..2))
    {:ok, _ack} = Client.write_batch(name, @table_b, batch(1..2))

    sealing = Task.async(fn -> Client.force_seal_all(name, poll_ms: 10, timeout_ms: 2_000) end)
    retire_next(name, @table_a)
    retire_next(name, @table_b)

    assert {:ok, %{sealed: sealed, timed_out: []}} = Map.fetch!(Task.await(sealing), node())
    assert sealed |> Enum.map(& &1.table_ref) |> Enum.sort() == [@table_a, @table_b]
  end

  test "reports each forced flush to telemetry, by scope and result", context do
    name = start_buffer_service(context)
    test = self()
    handler = "force-seal-#{inspect(test)}"

    :telemetry.attach(
      handler,
      [:smolquery, :force, :flush],
      fn _event, measurements, meta, _config -> send(test, {:forced, measurements, meta}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler) end)

    {:ok, _report} = Client.force_seal(name, @table_a, timeout_ms: 500)
    assert_receive {:forced, %{duration_us: us}, %{scope: :table, result: :ok}} when us >= 0

    {:ok, _ack} = Client.write_batch(name, @table_a, batch(1..1))
    {:error, {:seal_timeout, _report}} = Client.force_seal(name, @table_a, timeout_ms: 50)
    assert_receive {:forced, _measurements, %{scope: :table, result: :timeout}}
  end

  test "table/3 refuses on a node the ring does not name the table's owner" do
    name = :"force_seal_epoch_#{:erlang.unique_integer([:positive])}"
    store = :"force_seal_store_#{:erlang.unique_integer([:positive])}"
    start_supervised!({Memory, name: store}, id: store)

    start_supervised!(
      {RingEpoch,
       name: name,
       static: [node()],
       store: {Memory, name: store},
       members: fn -> [:"buffer2@nonexistent.invalid"] end},
      id: {:epoch, name}
    )

    RingEpoch.refresh(name)

    runtime = %Runtime{name: name, manifest: nil, store: nil, ring: nil, replicator: nil}

    assert ForceSeal.table(runtime, @table_a) == {:error, :not_owner}
  end
end
