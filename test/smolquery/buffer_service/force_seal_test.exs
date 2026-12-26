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
  alias Smolquery.BufferService.Endpoint
  alias Smolquery.BufferService.ForceSeal
  alias Smolquery.BufferService.HotManifest
  alias Smolquery.BufferService.RingEpoch
  alias Smolquery.BufferService.Routing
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

  defp start_buffer_service(context, overrides \\ []) do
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

    start_supervised!({BufferService.Supervisor, Keyword.merge(options, overrides)}, id: name)
    on_exit(fn -> Runtime.delete(name) end)

    name
  end

  defp retire_next(name, table_ref) do
    assert_receive {:seal_ready, ^table_ref, claim}, 2_000
    :ok = Client.retire(name, table_ref, claim.ids, 1)
    claim
  end

  defp other_claims(table_ref, ids, wait_ms),
    do: other_claims_until(table_ref, ids, System.monotonic_time(:millisecond) + wait_ms)

  defp other_claims_until(table_ref, ids, deadline) do
    wait_ms = max(deadline - System.monotonic_time(:millisecond), 0)

    receive do
      {:seal_ready, ^table_ref, %{ids: ^ids}} -> other_claims_until(table_ref, ids, deadline)
      {:seal_ready, ^table_ref, claim} -> [claim]
    after
      wait_ms -> []
    end
  end

  defp drop_repeats(table_ref, ids) do
    receive do
      {:seal_ready, ^table_ref, %{ids: ^ids}} -> drop_repeats(table_ref, ids)
    after
      0 -> :ok
    end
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
    assert other_claims(@table_a, claim.ids, 0) == []
  end

  test "keeps max_live_claims: one claim at a time, the next after a retire", context do
    name =
      start_buffer_service(context,
        seal_max_bytes: 1,
        claim_valve_factor: 1,
        max_live_claims: 1,
        seal_retry_ms: 20
      )

    for i <- 1..3, do: {:ok, _ack} = Client.write_batch(name, @table_a, batch(i..i))

    sealing = force(name, @table_a)

    for _claim <- 1..3 do
      assert_receive {:seal_ready, @table_a, claim}, 2_000
      assert other_claims(@table_a, claim.ids, 150) == []
      :ok = Client.retire(name, @table_a, claim.ids, 1)
      drop_repeats(@table_a, claim.ids)
    end

    assert {:ok, %{after: %{entries: 0}}} = Task.await(sealing)
  end

  test "commits the accumulator once, as a flush, never as a drain", context do
    name = start_buffer_service(context)
    test = self()
    handler = "force-seal-trigger-#{inspect(test)}"

    :telemetry.attach(
      handler,
      [:smolquery, :buffer, :flush_trigger],
      fn _event, _measurements, %{reason: reason}, _config -> send(test, {:trigger, reason}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler) end)

    {:ok, _ack} = Client.write_batch(name, @table_a, batch(1..2))

    assert {:error, {:seal_timeout, _report}} =
             Client.force_seal(name, @table_a, poll_ms: 10, timeout_ms: 200)

    refute_received {:trigger, :drain}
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

  test "Client.depths/2 sums the unsealed depth of every ref on every node", context do
    name = start_buffer_service(context)
    here = node()
    nothing = %{entries: 0, bytes: 0}

    assert %{^here => {:ok, %{owned: ^nothing, held: ^nothing}}} =
             Client.depths(name, [@table_a, @table_b])

    {:ok, _ack} = Client.write_batch(name, @table_a, batch(1..2))
    {:ok, _ack} = Client.write_batch(name, @table_b, batch(3..3))

    assert %{^here => {:ok, %{owned: %{entries: 2, bytes: bytes}, held: ^nothing}}} =
             Client.depths(name, [@table_a, @table_b])

    assert bytes > 0
  end

  test "Endpoint.depths/2 counts a ref this node does not own as held", context do
    source = start_buffer_service(context)
    {:ok, _ack} = Client.write_batch(source, @table_a, batch(1..2))
    {:ok, source_runtime} = Runtime.fetch(source)
    [entry] = HotManifest.pending(source_runtime.manifest, @table_a, 1)

    other = :"buffer2@nonexistent.invalid"

    name =
      start_buffer_service(context,
        dir: Path.join(context.tmp_dir, "split"),
        ring: [node(), other]
      )

    {:ok, runtime} = Runtime.fetch(name)
    routing = Routing.resolve(name)
    refs = for i <- 1..64, do: {"analytics", "t#{i}"}
    owned = Enum.find(refs, &(Routing.owner(routing, &1) == node()))
    foreign = Enum.find(refs, &(Routing.owner(routing, &1) == other))

    for ref <- [owned, foreign],
        do: {:ok, _put} = HotManifest.put_entry(runtime.manifest, ref, entry)

    depth = %{entries: 1, bytes: entry.byte_size}

    assert Endpoint.depths(name, [owned, foreign]) == {:ok, %{owned: depth, held: depth}}
  end
end
