defmodule Smolquery.BufferService.HotManifestTest do
  use ExUnit.Case, async: true

  alias Smolquery.BufferService.HotManifest
  alias Smolquery.BufferService.HotManifest.Entry
  alias Smolquery.Schema
  alias Smolquery.Segments.Id
  alias Smolquery.Segments.Store
  alias Smolquery.Test.MemoryStore
  alias Smolquery.Test.SegmentFixture

  @moduletag :tmp_dir

  @table {"analytics", "events"}
  @other {"analytics", "clicks"}

  defp schema do
    Schema.new!([{"id", :int64, nullable: false}, {"ts", :timestamp}, {"name", :string}])
  end

  defp rows(count) do
    for i <- 1..count do
      %{"id" => i, "ts" => NaiveDateTime.add(~N[2026-07-31 12:00:00], i), "name" => "row-#{i}"}
    end
  end

  defp start_manifest(context, store, opts \\ []) do
    name = :"manifest_#{:erlang.unique_integer([:positive])}"
    start_supervised!({HotManifest, name: name}, id: name)

    HotManifest.new(
      [name: name, log_dir: Path.join(context.tmp_dir, "logs"), store: store] ++ opts
    )
  end

  defp put_aged(manifest, table_ref, age_ms, batch_ids) do
    entry =
      manifest
      |> write(table_ref, rows(1))
      |> Entry.from_segment(System.os_time(:millisecond) - age_ms, batch_ids)

    {:ok, entry} = HotManifest.put_entry(manifest, table_ref, entry)

    entry
  end

  defp write(manifest, table_ref, rows) do
    {:ok, prefix} = Store.prefix(table_ref)
    {:ok, segment} = SegmentFixture.write(rows, schema(), store: manifest.store, prefix: prefix)

    segment
  end

  defp add(manifest, table_ref, rows) do
    {:ok, entry} = HotManifest.add(manifest, table_ref, write(manifest, table_ref, rows))

    entry
  end

  defp index_bytes(manifest),
    do: :ets.info(batch_index(manifest), :memory) * :erlang.system_info(:wordsize)

  defp index_size(manifest), do: :ets.info(batch_index(manifest), :size)

  defp wait_until_dropping(manifest, count) do
    if :ets.info(manifest.table, :size) == count, do: wait_until_dropping(manifest, count)
  end

  defp expiring_size(manifest), do: :ets.info(Module.concat(manifest.table, Expiring), :size)

  defp batch_index(manifest), do: Module.concat(manifest.table, Batches)

  setup context do
    %{local: Store.Local.new(dir: Path.join(context.tmp_dir, "segments"))}
  end

  describe "add/3" do
    setup(context, do: %{manifest: start_manifest(context, context.local)})

    test "makes a written segment part of the hot tier", %{manifest: manifest} do
      segment = write(manifest, @table, rows(3))

      assert {:ok, %Entry{} = entry} = HotManifest.add(manifest, @table, segment)

      assert entry.id == segment.id
      assert entry.key == segment.key
      assert entry.row_count == 3
      assert entry.byte_size == segment.byte_size
      assert entry.sealed_at == nil
      assert entry.retired_at == nil
      assert entry.added_at > 0

      assert HotManifest.entries(manifest, @table) == [entry]
      assert HotManifest.entries(manifest, @table, :all, stats: false) == [%{entry | stats: %{}}]
    end

    test "carries the segment's stats, so the planner can prune", %{manifest: manifest} do
      entry = add(manifest, @table, rows(4))

      assert entry.stats["id"] == %{min: 1, max: 4, null_count: 0}
      assert entry.stats["ts"].min == ~N[2026-07-31 12:00:01.000000]
    end

    test "is durable before it is visible", %{manifest: manifest} do
      entry = add(manifest, @table, rows(1))
      {:ok, path} = HotManifest.log_path(manifest, @table)

      assert File.read!(path) =~ entry.id
    end

    test "keeps tables apart", %{manifest: manifest} do
      one = add(manifest, @table, rows(1))
      two = add(manifest, @other, rows(1))

      assert HotManifest.entries(manifest, @table) == [one]
      assert HotManifest.entries(manifest, @other) == [two]
    end

    test "orders entries oldest first", %{manifest: manifest} do
      entries = for _ <- 1..3, do: add(manifest, @table, rows(1))

      assert HotManifest.entries(manifest, @table) == Enum.sort_by(entries, & &1.id)
    end

    test "refuses a table name that is not an identifier", %{manifest: manifest} do
      segment = write(manifest, @table, rows(1))

      assert {:error, {:invalid_identifier, _}} =
               HotManifest.add(manifest, {"../etc", "events"}, segment)
    end
  end

  describe "entries_at/4 (T-328)" do
    setup(context, do: %{manifest: start_manifest(context, context.local)})

    defp sealed(manifest, rows, key, snapshot) do
      entry = add(manifest, @table, rows)
      {:ok, _claim} = HotManifest.claim(manifest, @table, [entry.id], [key])
      :ok = HotManifest.retire(manifest, @table, [entry.id], snapshot, [key])

      {:ok, sealed} = HotManifest.entry(manifest, @table, entry.id)

      sealed
    end

    test "reduces an entry whose seal the snapshot holds, and reads the rest whole", %{
      manifest: manifest
    } do
      old_key = "analytics/events/old.parquet"
      old = sealed(manifest, rows(1), old_key, 4)
      later = sealed(manifest, rows(2), "analytics/events/later.parquet", 5)

      claimed = add(manifest, @table, rows(3))
      {:ok, _claim} = HotManifest.claim(manifest, @table, [claimed.id], ["k.parquet"])
      {:ok, claimed} = HotManifest.entry(manifest, @table, claimed.id)

      unclaimed = add(manifest, @table, rows(4))

      assert HotManifest.entries_at(manifest, @table, 4) == [
               %{id: old.id, sealed_at: 4, claim_keys: [old_key]},
               later,
               claimed,
               unclaimed
             ]
    end

    test "a snapshot before the seal reads the entry whole", %{manifest: manifest} do
      entry = sealed(manifest, rows(1), "analytics/events/old.parquet", 4)

      assert HotManifest.entries_at(manifest, @table, 3) == [entry]
    end

    test "a sealed entry with no claim stays whole, since the rule has no keys to reject it by",
         %{manifest: manifest} do
      entry = add(manifest, @table, rows(1))
      :ok = HotManifest.retire(manifest, @table, [entry.id], 4)
      {:ok, sealed} = HotManifest.entry(manifest, @table, entry.id)

      assert sealed.claim_keys == []
      assert HotManifest.entries_at(manifest, @table, 4) == [sealed]
    end

    test "stats: false still applies to what stays whole", %{manifest: manifest} do
      entry = add(manifest, @table, rows(1))

      assert HotManifest.entries_at(manifest, @table, 4, stats: false) == [%{entry | stats: %{}}]
    end

    test "reports its reads under its own op", %{manifest: manifest} do
      _entry = add(manifest, @table, rows(1))
      ref = :telemetry_test.attach_event_handlers(self(), [[:smolquery, :hot_manifest, :read]])

      _read = HotManifest.entries_at(manifest, @table, 4)

      assert_received {[:smolquery, :hot_manifest, :read], ^ref, %{entries: 1},
                       %{op: :entries_at}}
    end

    test "reads only the table it is asked for", %{manifest: manifest} do
      other = {"analytics", "other"}
      _elsewhere = add(manifest, other, rows(1))
      entry = sealed(manifest, rows(1), "analytics/events/old.parquet", 4)

      assert [%{id: id}] = HotManifest.entries_at(manifest, @table, 4)
      assert id == entry.id
    end
  end

  describe "entries/3" do
    setup(context, do: %{manifest: start_manifest(context, context.local)})

    test "reads the whole table, oldest first", %{manifest: manifest} do
      first = add(manifest, @table, rows(1))
      second = add(manifest, @table, rows(2))

      assert HotManifest.entries(manifest, @table) == [first, second]
    end

    test "narrows to the ids a claim names, in the same order (T-316)", %{manifest: manifest} do
      first = add(manifest, @table, rows(1))
      _second = add(manifest, @table, rows(2))
      third = add(manifest, @table, rows(3))

      assert HotManifest.entries(manifest, @table, [third.id, first.id]) == [first, third]
    end

    test "an id the table no longer holds is absent, not an error", %{manifest: manifest} do
      entry = add(manifest, @table, rows(1))

      assert HotManifest.entries(manifest, @table, [entry.id, Id.generate()]) == [entry]
    end

    test "an empty id list reads nothing, whatever the table holds", %{manifest: manifest} do
      add(manifest, @table, rows(1))

      assert HotManifest.entries(manifest, @table, []) == []
    end

    test "does not leak an id across tables", %{manifest: manifest} do
      entry = add(manifest, @other, rows(1))

      assert HotManifest.entries(manifest, @table, [entry.id]) == []
    end
  end

  describe "newest/4 (T-449)" do
    setup(context, do: %{manifest: start_manifest(context, context.local)})

    defp three(manifest),
      do: Enum.sort_by(for(n <- 1..3, do: add(manifest, @table, rows(n))), & &1.id)

    test "reads the newest entries first, and stops at the limit", %{manifest: manifest} do
      [_oldest, middle, newest] = three(manifest)

      assert HotManifest.newest(manifest, @table, 2) == [newest, middle]
    end

    test "before: continues with the entries older than the previous page's last id",
         %{manifest: manifest} do
      [oldest, middle, _newest] = three(manifest)

      assert HotManifest.newest(manifest, @table, 2, before: middle.id) == [oldest]
      assert HotManifest.newest(manifest, @table, 2, before: oldest.id) == []
    end

    test "a limit past the table reads all of it, newest first", %{manifest: manifest} do
      [oldest, middle, newest] = three(manifest)

      assert HotManifest.newest(manifest, @table, 10) == [newest, middle, oldest]
    end

    test "stays inside the table", %{manifest: manifest} do
      _other = add(manifest, @other, rows(1))
      entry = add(manifest, @table, rows(1))

      assert HotManifest.newest(manifest, @table, 5) == [entry]
      assert HotManifest.newest(manifest, {"analytics", "absent"}, 5) == []
    end

    test "stats: false projects the stats away in ETS", %{manifest: manifest} do
      entry = add(manifest, @table, rows(2))

      assert HotManifest.newest(manifest, @table, 1, stats: false) == [%{entry | stats: %{}}]
    end
  end

  describe "depth/2 (T-457)" do
    setup(context, do: %{manifest: start_manifest(context, context.local)})

    test "counts the unsealed entries and their bytes, per table and for the node",
         %{manifest: manifest} do
      assert HotManifest.depth(manifest, @table) == %{entries: 0, bytes: 0}
      assert HotManifest.depth(manifest, :node) == %{entries: 0, bytes: 0}

      first = add(manifest, @table, rows(1))
      second = add(manifest, @table, rows(2))
      other = add(manifest, @other, rows(3))

      assert HotManifest.depth(manifest, @table) ==
               %{entries: 2, bytes: first.byte_size + second.byte_size}

      assert HotManifest.depth(manifest, @other) == %{entries: 1, bytes: other.byte_size}

      assert HotManifest.depth(manifest, :node) ==
               %{entries: 3, bytes: first.byte_size + second.byte_size + other.byte_size}
    end

    test "a retired entry leaves the depth, and a dropped one too", %{manifest: manifest} do
      first = add(manifest, @table, rows(1))
      second = add(manifest, @table, rows(2))

      :ok = HotManifest.retire(manifest, @table, [first.id], 7)
      assert HotManifest.depth(manifest, @table) == %{entries: 1, bytes: second.byte_size}
      assert HotManifest.depth(manifest, :node) == %{entries: 1, bytes: second.byte_size}

      :ok = HotManifest.retire(manifest, @table, [first.id], 7)
      assert HotManifest.depth(manifest, @table) == %{entries: 1, bytes: second.byte_size}

      :ok = HotManifest.drop(manifest, @table, [second.id, first.id])
      assert HotManifest.depth(manifest, @table) == %{entries: 0, bytes: 0}
      assert HotManifest.depth(manifest, :node) == %{entries: 0, bytes: 0}
    end

    test "re-putting an entry moves the depth by what changed, never twice",
         %{manifest: manifest} do
      entry = add(manifest, @table, rows(1))

      {:ok, _same} = HotManifest.put_entry(manifest, @table, entry)
      assert HotManifest.depth(manifest, @table) == %{entries: 1, bytes: entry.byte_size}

      {:ok, _sealed} = HotManifest.put_entry(manifest, @table, Entry.seal(entry, 3, 4))
      assert HotManifest.depth(manifest, @table) == %{entries: 0, bytes: 0}

      {:ok, _unsealed} = HotManifest.put_entry(manifest, @table, entry)
      assert HotManifest.depth(manifest, @table) == %{entries: 1, bytes: entry.byte_size}
    end

    test "recovery re-derives a table's depth from the index it rebuilt", context do
      manifest = start_manifest(context, context.local)
      first = add(manifest, @table, rows(1))
      second = add(manifest, @table, rows(2))
      :ok = HotManifest.retire(manifest, @table, [first.id], 7)

      fresh = start_manifest(context, context.local)
      assert HotManifest.depth(fresh, @table) == %{entries: 0, bytes: 0}

      assert {:ok, %{entries: 2}} = HotManifest.recover(fresh, @table)
      assert HotManifest.depth(fresh, @table) == %{entries: 1, bytes: second.byte_size}
      assert HotManifest.depth(fresh, :node) == %{entries: 1, bytes: second.byte_size}

      assert {:ok, _again} = HotManifest.recover(fresh, @table)
      assert HotManifest.depth(fresh, :node) == %{entries: 1, bytes: second.byte_size}
    end
  end

  describe "pending/3 and empty?/2 (T-317)" do
    setup(context, do: %{manifest: start_manifest(context, context.local)})

    test "reads the unsealed entries, oldest first", %{manifest: manifest} do
      first = add(manifest, @table, rows(1))
      second = add(manifest, @table, rows(2))

      assert HotManifest.pending(manifest, @table) == [first, second]
    end

    test "leaves a sealed entry out, without copying it", %{manifest: manifest} do
      sealed = add(manifest, @table, rows(1))
      unsealed = add(manifest, @table, rows(2))
      :ok = HotManifest.retire(manifest, @table, [sealed.id], 9)

      assert HotManifest.pending(manifest, @table) == [unsealed]
    end

    test "stops at the limit, taking the oldest", %{manifest: manifest} do
      entries = for _ <- 1..5, do: add(manifest, @table, rows(1))

      assert HotManifest.pending(manifest, @table, 2) == Enum.take(entries, 2)
      assert HotManifest.pending(manifest, @table, 1) == Enum.take(entries, 1)
      assert HotManifest.pending(manifest, @table, 99) == entries
    end

    test "answers a limit against an empty table without a continuation", %{manifest: manifest} do
      assert HotManifest.pending(manifest, @table, 4) == []
    end

    test "does not leak entries across tables", %{manifest: manifest} do
      mine = add(manifest, @table, rows(1))
      add(manifest, @other, rows(1))

      assert HotManifest.pending(manifest, @table) == [mine]
    end

    test "empty? is true only while the table holds nothing", %{manifest: manifest} do
      assert HotManifest.empty?(manifest, @table)

      entry = add(manifest, @table, rows(1))

      refute HotManifest.empty?(manifest, @table)

      :ok = HotManifest.retire(manifest, @table, [entry.id], 3)

      refute HotManifest.empty?(manifest, @table)

      :ok = HotManifest.drop(manifest, @table, [entry.id])

      assert HotManifest.empty?(manifest, @table)
    end

    test "empty? does not answer for a sibling table", %{manifest: manifest} do
      add(manifest, @other, rows(1))

      assert HotManifest.empty?(manifest, @table)
      refute HotManifest.empty?(manifest, @other)
    end
  end

  describe "live_claim/2 (T-318)" do
    setup(context, do: %{manifest: start_manifest(context, context.local)})

    test "names the claim's ids oldest first, from the index's own order", %{manifest: manifest} do
      entries = for _ <- 1..4, do: add(manifest, @table, rows(1))
      ids = Enum.map(entries, & &1.id)
      {:ok, claim} = HotManifest.claim(manifest, @table, ids, ["analytics/events/sealed.parquet"])

      assert HotManifest.live_claim(manifest, @table) == {:ok, claim}
      assert claim.ids == Enum.sort(ids)
    end

    test "ignores entries the claim does not hold", %{manifest: manifest} do
      claimed = add(manifest, @table, rows(1))
      _unclaimed = add(manifest, @table, rows(1))
      keys = ["analytics/events/sealed.parquet"]

      {:ok, _claim} = HotManifest.claim(manifest, @table, [claimed.id], keys)

      assert HotManifest.live_claim(manifest, @table) == {:ok, %{ids: [claimed.id], keys: keys}}
    end

    test "a fully sealed claim is no longer live", %{manifest: manifest} do
      entry = add(manifest, @table, rows(1))
      keys = ["analytics/events/sealed.parquet"]
      {:ok, _claim} = HotManifest.claim(manifest, @table, [entry.id], keys)

      :ok = HotManifest.retire(manifest, @table, [entry.id], 4, keys)

      assert HotManifest.live_claim(manifest, @table) == :error
    end

    test "does not answer with a sibling table's claim", %{manifest: manifest} do
      entry = add(manifest, @other, rows(1))
      keys = ["analytics/clicks/sealed.parquet"]
      {:ok, _claim} = HotManifest.claim(manifest, @other, [entry.id], keys)

      assert HotManifest.live_claim(manifest, @table) == :error
      assert HotManifest.live_claim(manifest, @other) == {:ok, %{ids: [entry.id], keys: keys}}
    end
  end

  describe "live_claim/2 is cached but never stale (T-318)" do
    setup(context, do: %{manifest: start_manifest(context, context.local)})

    defp derived_claim(manifest, table_ref) do
      manifest
      |> HotManifest.entries(table_ref)
      |> Enum.reject(&(Entry.sealed?(&1) or not Entry.claimed?(&1)))
      |> case do
        [] -> :error
        claimed -> {:ok, %{ids: Enum.map(claimed, & &1.id), keys: hd(claimed).claim_keys}}
      end
    end

    defp assert_matches_derivation(manifest, table_ref) do
      assert HotManifest.live_claim(manifest, table_ref) == derived_claim(manifest, table_ref)
    end

    test "matches a fresh derivation through claim, drop and retire", %{manifest: manifest} do
      keys = ["analytics/events/sealed.parquet"]
      entries = for _ <- 1..4, do: add(manifest, @table, rows(1))
      [first, second, third, fourth] = Enum.map(entries, & &1.id)

      assert_matches_derivation(manifest, @table)

      {:ok, _claim} = HotManifest.claim(manifest, @table, [first, second, third], keys)
      assert_matches_derivation(manifest, @table)
      assert {:ok, %{ids: [^first, ^second, ^third]}} = HotManifest.live_claim(manifest, @table)

      :ok = HotManifest.drop(manifest, @table, [second])
      assert_matches_derivation(manifest, @table)
      assert {:ok, %{ids: [^first, ^third]}} = HotManifest.live_claim(manifest, @table)

      # Retiring any member seals the whole claim — the input set never moves.
      :ok = HotManifest.retire(manifest, @table, [first], 7, keys)
      assert HotManifest.live_claim(manifest, @table) == :error
      assert_matches_derivation(manifest, @table)

      refute Entry.claimed?(elem(HotManifest.entry(manifest, @table, fourth), 1))
    end

    test "matches a fresh derivation after a release", %{manifest: manifest} do
      keys = ["analytics/events/sealed.parquet"]
      entries = for _ <- 1..3, do: add(manifest, @table, rows(1))
      ids = Enum.map(entries, & &1.id)

      {:ok, _claim} = HotManifest.claim(manifest, @table, ids, keys)
      assert {:ok, _live} = HotManifest.live_claim(manifest, @table)

      :ok = HotManifest.release(manifest, @table, ids)

      assert HotManifest.live_claim(manifest, @table) == :error
      assert_matches_derivation(manifest, @table)
    end

    test "is rebuilt by recovery, not carried over", %{manifest: manifest} do
      keys = ["analytics/events/sealed.parquet"]
      entries = for _ <- 1..3, do: add(manifest, @table, rows(1))
      ids = Enum.map(entries, & &1.id)
      {:ok, _claim} = HotManifest.claim(manifest, @table, ids, keys)

      :ets.delete_all_objects(manifest.table)
      assert HotManifest.live_claim(manifest, @table) == {:ok, %{ids: ids, keys: keys}}

      assert {:ok, _report} = HotManifest.recover(manifest, @table)

      assert HotManifest.live_claim(manifest, @table) == {:ok, %{ids: ids, keys: keys}}
      assert_matches_derivation(manifest, @table)
    end

    test "does not answer with a sibling table's claim", %{manifest: manifest} do
      entry = add(manifest, @other, rows(1))
      keys = ["analytics/clicks/sealed.parquet"]
      {:ok, _claim} = HotManifest.claim(manifest, @other, [entry.id], keys)

      assert HotManifest.live_claim(manifest, @table) == :error
      assert HotManifest.live_claim(manifest, @other) == {:ok, %{ids: [entry.id], keys: keys}}
    end
  end

  describe "index size events (T-320)" do
    setup context do
      handler = "index-size-#{:erlang.unique_integer([:positive])}"
      test = self()

      # Handlers are global and this module is async, so a concurrent test's drop
      # would land in this mailbox. Every manifest call under test runs inline in
      # the test process, so the emitting pid is the filter.
      :telemetry.attach(
        handler,
        [:smolquery, :hot_manifest, :change],
        fn _event, measurements, meta, _config ->
          if self() == test, do: send(test, {:change, meta.change, measurements.entries})
        end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler) end)

      %{manifest: start_manifest(context, context.local)}
    end

    test "reports an entry entering, retiring, and being reaped", %{manifest: manifest} do
      entry = add(manifest, @table, rows(1))
      assert_received {:change, :added, 1}

      :ok = HotManifest.retire(manifest, @table, [entry.id], 5)
      assert_received {:change, :retired, 1}

      :ok = HotManifest.drop(manifest, @table, [entry.id])
      assert_received {:change, :reaped, 1}
    end

    test "a drop of an id it never held reports nothing", %{manifest: manifest} do
      :ok = HotManifest.drop(manifest, @table, [Id.generate()])

      refute_received {:change, :reaped, _entries}
    end

    test "recovering over a populated index counts nothing — the index outlives the buffer",
         %{manifest: manifest} do
      for _ <- 1..3, do: add(manifest, @table, rows(1))

      assert {:ok, %{entries: 3}} = HotManifest.recover(manifest, @table)

      refute_received {:change, :recovered, _entries}
      refute_received {:change, :reaped, _entries}
    end

    test "recovery counts only what it actually restored", %{manifest: manifest} do
      for _ <- 1..3, do: add(manifest, @table, rows(1))
      :ets.delete_all_objects(manifest.table)

      assert {:ok, %{entries: 3}} = HotManifest.recover(manifest, @table)
      assert_received {:change, :recovered, 3}
    end

    test "recovery counts an entry whose object vanished as reaped", %{manifest: manifest} do
      entries = for _ <- 1..3, do: add(manifest, @table, rows(1))
      gone = List.first(entries)
      File.rm!(Store.location(manifest.store, gone.key))

      assert {:ok, %{entries: 2}} = HotManifest.recover(manifest, @table)

      refute_received {:change, :recovered, _entries}
      assert_received {:change, :reaped, 1}
    end
  end

  describe "retired_before/3 against a hole (T-318 review)" do
    setup(context, do: %{manifest: start_manifest(context, context.local)})

    test "an unsealed entry does not hide the retired entries behind it", %{manifest: manifest} do
      unsealed = add(manifest, @table, rows(1))
      second = add(manifest, @table, rows(1))
      third = add(manifest, @table, rows(1))

      :ok = HotManifest.retire(manifest, @table, [second.id], 1)
      :ok = HotManifest.retire(manifest, @table, [third.id], 2)

      future = System.os_time(:millisecond) + 10_000
      reaped = manifest |> HotManifest.retired_before(@table, future) |> Enum.map(& &1.id)

      assert reaped == [second.id, third.id]
      refute unsealed.id in reaped
    end

    test "reads nothing before the cutoff, everything after", %{manifest: manifest} do
      entry = add(manifest, @table, rows(1))
      :ok = HotManifest.retire(manifest, @table, [entry.id], 1)

      past = System.os_time(:millisecond) - 10_000
      future = System.os_time(:millisecond) + 10_000

      assert HotManifest.retired_before(manifest, @table, past) == []
      assert [%Entry{id: id}] = HotManifest.retired_before(manifest, @table, future)
      assert id == entry.id
    end

    test "a dropped entry leaves the reap index", %{manifest: manifest} do
      entry = add(manifest, @table, rows(1))
      :ok = HotManifest.retire(manifest, @table, [entry.id], 1)
      :ok = HotManifest.drop(manifest, @table, [entry.id])

      future = System.os_time(:millisecond) + 10_000

      assert HotManifest.retired_before(manifest, @table, future) == []
    end

    test "recovery rebuilds the reap index", %{manifest: manifest} do
      entry = add(manifest, @table, rows(1))
      :ok = HotManifest.retire(manifest, @table, [entry.id], 1)
      :ets.delete_all_objects(manifest.table)

      assert {:ok, _report} = HotManifest.recover(manifest, @table)

      future = System.os_time(:millisecond) + 10_000
      assert [%Entry{id: id}] = HotManifest.retired_before(manifest, @table, future)
      assert id == entry.id
    end

    test "does not answer with a sibling table's retired entries", %{manifest: manifest} do
      mine = add(manifest, @table, rows(1))
      theirs = add(manifest, @other, rows(1))
      :ok = HotManifest.retire(manifest, @table, [mine.id], 1)
      :ok = HotManifest.retire(manifest, @other, [theirs.id], 1)

      future = System.os_time(:millisecond) + 10_000

      assert [%Entry{id: id}] = HotManifest.retired_before(manifest, @table, future)
      assert id == mine.id
    end
  end

  describe "entry/3" do
    setup(context, do: %{manifest: start_manifest(context, context.local)})

    test "resolves a segment id through the manifest", %{manifest: manifest} do
      entry = add(manifest, @table, rows(1))

      assert HotManifest.entry(manifest, @table, entry.id) == {:ok, entry}
    end

    test "reports an id the table does not hold", %{manifest: manifest} do
      assert HotManifest.entry(manifest, @table, Id.generate()) == :error
    end

    test "does not leak an id across tables", %{manifest: manifest} do
      entry = add(manifest, @other, rows(1))

      assert HotManifest.entry(manifest, @table, entry.id) == :error
    end
  end

  describe "retire/4" do
    setup(context, do: %{manifest: start_manifest(context, context.local)})

    test "stamps the snapshot and leaves the segment readable", %{manifest: manifest} do
      entry = add(manifest, @table, rows(2))

      assert HotManifest.retire(manifest, @table, [entry.id], 42) == :ok

      assert {:ok, retired} = HotManifest.entry(manifest, @table, entry.id)
      assert retired.sealed_at == 42
      assert retired.retired_at > 0
      assert Entry.sealed?(retired)
      assert File.exists?(Store.location(manifest.store, retired.key))
    end

    test "is idempotent for an already retired id", %{manifest: manifest} do
      entry = add(manifest, @table, rows(1))

      assert HotManifest.retire(manifest, @table, [entry.id], 7) == :ok
      assert HotManifest.retire(manifest, @table, [entry.id], 9) == :ok

      assert {:ok, retired} = HotManifest.entry(manifest, @table, entry.id)
      assert retired.sealed_at == 7
    end

    test "is idempotent for an id the reaper already dropped", %{manifest: manifest} do
      entry = add(manifest, @table, rows(1))
      :ok = HotManifest.drop(manifest, @table, [entry.id])

      assert HotManifest.retire(manifest, @table, [entry.id], 7) == :ok
    end

    test "is idempotent for an id it never held", %{manifest: manifest} do
      assert HotManifest.retire(manifest, @table, [Id.generate()], 7) == :ok
      assert HotManifest.retire(manifest, @table, [], 7) == :ok
    end

    test "retires a set in one record", %{manifest: manifest} do
      entries = for _ <- 1..3, do: add(manifest, @table, rows(1))
      ids = Enum.map(entries, & &1.id)

      assert HotManifest.retire(manifest, @table, ids, 5) == :ok

      assert Enum.all?(HotManifest.entries(manifest, @table), &(&1.sealed_at == 5))
    end
  end

  describe "drop/3" do
    setup(context, do: %{manifest: start_manifest(context, context.local)})

    test "removes the segment from the store and the manifest", %{manifest: manifest} do
      entry = add(manifest, @table, rows(1))
      location = Store.location(manifest.store, entry.key)

      assert HotManifest.drop(manifest, @table, [entry.id]) == :ok

      refute File.exists?(location)
      assert HotManifest.entries(manifest, @table) == []
    end

    test "is idempotent", %{manifest: manifest} do
      entry = add(manifest, @table, rows(1))

      assert HotManifest.drop(manifest, @table, [entry.id]) == :ok
      assert HotManifest.drop(manifest, @table, [entry.id]) == :ok
      assert HotManifest.drop(manifest, @table, []) == :ok
    end

    test "appends no record when there is nothing to drop", %{manifest: manifest} do
      entry = add(manifest, @table, rows(1))
      {:ok, path} = HotManifest.log_path(manifest, @table)

      :ok = HotManifest.drop(manifest, @table, [entry.id])
      compacted = File.read!(path)

      assert HotManifest.drop(manifest, @table, [entry.id]) == :ok
      assert HotManifest.drop(manifest, @table, ["01KYWPEEGAM8FQVQS5S2QF26SV"]) == :ok
      assert File.read!(path) == compacted
    end

    test "leaves other entries alone", %{manifest: manifest} do
      dropped = add(manifest, @table, rows(1))
      kept = add(manifest, @table, rows(1))

      assert HotManifest.drop(manifest, @table, [dropped.id]) == :ok
      assert HotManifest.entries(manifest, @table) == [kept]
    end
  end

  describe "a held log" do
    setup(context, do: %{manifest: start_manifest(context, context.local)})

    test "carries add, retire, and drop through one fd", %{manifest: manifest} do
      {:ok, log} = HotManifest.open_log(manifest, @table)

      segment = write(manifest, @table, rows(2))
      {:ok, entry} = HotManifest.add(manifest, @table, segment, log)

      assert HotManifest.retire(manifest, @table, [entry.id], 7, nil, log) == :ok
      assert HotManifest.drop(manifest, @table, [entry.id], log) == :ok
      assert HotManifest.close_log(log) == :ok

      assert HotManifest.recover(manifest, @table) ==
               {:ok, %{entries: 0, orphans: [], missing: []}}
    end

    test "records appended through a held log recover identically", context do
      manifest = context.manifest
      {:ok, log} = HotManifest.open_log(manifest, @table)

      entries =
        for _ <- 1..2 do
          {:ok, entry} = HotManifest.add(manifest, @table, write(manifest, @table, rows(1)), log)

          entry
        end

      :ok = HotManifest.close_log(log)

      restarted = %{start_manifest(context, context.local) | log_dir: manifest.log_dir}
      {:ok, report} = HotManifest.recover(restarted, @table)

      assert report.entries == 2

      assert Enum.map(HotManifest.entries(restarted, @table), & &1.id) ==
               entries |> Enum.map(& &1.id) |> Enum.sort()
    end

    test "open_log creates the table's log directories", %{manifest: manifest} do
      fresh = {"analytics", "fresh"}

      assert {:ok, log} = HotManifest.open_log(manifest, fresh)
      {:ok, path} = HotManifest.log_path(manifest, fresh)

      assert File.exists?(path)
      assert HotManifest.close_log(log) == :ok
    end
  end

  describe "retired_before/3" do
    setup(context, do: %{manifest: start_manifest(context, context.local)})

    test "reports only entries retired before the cutoff", %{manifest: manifest} do
      retired = add(manifest, @table, rows(1))
      unretired = add(manifest, @table, rows(1))

      :ok = HotManifest.retire(manifest, @table, [retired.id], 1)

      future = System.os_time(:millisecond) + 1_000
      past = System.os_time(:millisecond) - 1_000

      assert Enum.map(HotManifest.retired_before(manifest, @table, future), & &1.id) ==
               [retired.id]

      assert HotManifest.retired_before(manifest, @table, past) == []
      refute Entry.sealed?(unretired)
    end

    test "does not leak a sibling table's retired entries", %{manifest: manifest} do
      mine = add(manifest, @table, rows(1))
      theirs = add(manifest, @other, rows(1))

      :ok = HotManifest.retire(manifest, @table, [mine.id], 1)
      :ok = HotManifest.retire(manifest, @other, [theirs.id], 1)

      future = System.os_time(:millisecond) + 1_000

      assert Enum.map(HotManifest.retired_before(manifest, @table, future), & &1.id) == [mine.id]
    end
  end

  describe "recover/2" do
    setup(context, do: %{manifest: start_manifest(context, context.local)})

    test "rebuilds entries from the log after the index is lost", context do
      manifest = context.manifest
      entries = for _ <- 1..3, do: add(manifest, @table, rows(2))
      :ok = HotManifest.retire(manifest, @table, [hd(entries).id], 11)

      restarted = start_manifest(context, context.local)
      restarted = %{restarted | log_dir: manifest.log_dir}

      assert {:ok, report} = HotManifest.recover(restarted, @table)
      assert report.entries == 3
      assert report.orphans == []
      assert report.missing == []

      recovered = HotManifest.entries(restarted, @table)

      assert Enum.map(recovered, & &1.id) == Enum.map(Enum.sort_by(entries, & &1.id), & &1.id)
      assert Enum.find(recovered, &(&1.id == hd(entries).id)).sealed_at == 11
    end

    test "round-trips stats through the log", context do
      manifest = context.manifest
      entry = add(manifest, @table, rows(4))

      restarted = %{start_manifest(context, context.local) | log_dir: manifest.log_dir}
      {:ok, _report} = HotManifest.recover(restarted, @table)

      assert [recovered] = HotManifest.entries(restarted, @table)
      assert recovered.stats == entry.stats
      assert recovered.stats["ts"].min == ~N[2026-07-31 12:00:01.000000]
    end

    test "deletes a segment the log never recorded", context do
      manifest = context.manifest
      logged = add(manifest, @table, rows(1))
      unlogged = write(manifest, @table, rows(1))

      assert {:ok, report} = HotManifest.recover(manifest, @table)

      assert report.orphans == [unlogged.key]
      refute File.exists?(Store.location(manifest.store, unlogged.key))
      assert Enum.map(HotManifest.entries(manifest, @table), & &1.id) == [logged.id]
    end

    test "drops a record whose segment is gone from the store", context do
      manifest = context.manifest
      entry = add(manifest, @table, rows(1))
      File.rm!(Store.location(manifest.store, entry.key))

      assert {:ok, report} = HotManifest.recover(manifest, @table)

      assert report.missing == [entry.id]
      assert report.entries == 0
      assert HotManifest.entries(manifest, @table) == []
    end

    test "keeps a healed record dropped on a second recovery", context do
      manifest = context.manifest
      entry = add(manifest, @table, rows(1))
      File.rm!(Store.location(manifest.store, entry.key))

      {:ok, _first} = HotManifest.recover(manifest, @table)

      assert {:ok, second} = HotManifest.recover(manifest, @table)
      assert second.missing == []
      assert second.entries == 0
    end

    test "tolerates a torn final log line", context do
      manifest = context.manifest
      kept = add(manifest, @table, rows(1))
      {:ok, path} = HotManifest.log_path(manifest, @table)

      File.write!(path, ~s({"op":"add","id":"partial), [:append])

      assert {:ok, report} = HotManifest.recover(manifest, @table)
      assert report.entries == 1
      assert Enum.map(HotManifest.entries(manifest, @table), & &1.id) == [kept.id]
    end

    test "truncates a torn tail, so a later append cannot garble the log", context do
      manifest = context.manifest
      kept = add(manifest, @table, rows(1))
      {:ok, path} = HotManifest.log_path(manifest, @table)
      intact = File.read!(path)

      File.write!(path, ~s({"op":"add","id":"partial), [:append])
      {:ok, _report} = HotManifest.recover(manifest, @table)

      assert File.read!(path) == intact

      added = add(manifest, @table, rows(1))

      assert {:ok, report} = HotManifest.recover(manifest, @table)
      assert report.entries == 2

      assert manifest |> HotManifest.entries(@table) |> Enum.map(& &1.id) |> Enum.sort() ==
               Enum.sort([kept.id, added.id])
    end

    test "truncates before its own reconciling append, not after", context do
      manifest = context.manifest
      entry = add(manifest, @table, rows(1))
      File.rm!(Store.location(manifest.store, entry.key))
      {:ok, path} = HotManifest.log_path(manifest, @table)

      File.write!(path, ~s({"op":"add","id":"partial), [:append])

      assert {:ok, report} = HotManifest.recover(manifest, @table)
      assert report.missing == [entry.id]

      assert {:ok, second} = HotManifest.recover(manifest, @table)
      assert second.entries == 0
    end

    test "refuses a log corrupt anywhere but the last line", context do
      manifest = context.manifest
      _entry = add(manifest, @table, rows(1))
      {:ok, path} = HotManifest.log_path(manifest, @table)

      File.write!(path, "not json\n" <> File.read!(path))

      assert {:error, {:corrupt_log, 1, _reason}} = HotManifest.recover(manifest, @table)
    end

    test "recovers a table it has no log for", %{manifest: manifest} do
      assert HotManifest.recover(manifest, @table) ==
               {:ok, %{entries: 0, orphans: [], missing: []}}
    end
  end

  describe "tables/1" do
    setup(context, do: %{manifest: start_manifest(context, context.local)})

    test "reports every table a log exists for", %{manifest: manifest} do
      add(manifest, @table, rows(1))
      add(manifest, @other, rows(1))

      assert HotManifest.tables(manifest) == Enum.sort([@table, @other])
    end

    test "reports nothing on a fresh node", %{manifest: manifest} do
      assert HotManifest.tables(manifest) == []
    end
  end

  describe "compact/2" do
    setup(context, do: %{manifest: start_manifest(context, context.local)})

    test "shrinks the log to the live tail without changing what it means", context do
      manifest = context.manifest
      dropped = add(manifest, @table, rows(1))
      kept = add(manifest, @table, rows(1))
      :ok = HotManifest.retire(manifest, @table, [kept.id], 3)
      :ok = HotManifest.drop(manifest, @table, [dropped.id])

      {:ok, path} = HotManifest.log_path(manifest, @table)
      before_size = File.stat!(path).size

      assert HotManifest.compact(manifest, @table) == :ok
      assert File.stat!(path).size < before_size

      restarted = %{start_manifest(context, context.local) | log_dir: manifest.log_dir}
      {:ok, report} = HotManifest.recover(restarted, @table)

      assert report.entries == 1
      assert [recovered] = HotManifest.entries(restarted, @table)
      assert recovered.id == kept.id
      assert recovered.sealed_at == 3
    end

    test "takes no more memory for more entries, and writes each of them once", context do
      manifest = context.manifest
      entry = add(manifest, @table, rows(1))
      ids = for index <- 1..10_000, do: "#{entry.id}-#{String.pad_leading("#{index}", 5, "0")}"
      copies = for id <- ids, do: {{@table, id}, %{entry | id: id}}
      :ets.insert(manifest.table, copies)
      limit = %{size: div(20_000_000, :erlang.system_info(:wordsize)), kill: true}

      {_pid, monitor} =
        :erlang.spawn_opt(
          fn -> exit({:shutdown, HotManifest.compact(manifest, @table)}) end,
          [:monitor, max_heap_size: limit]
        )

      assert_receive {:DOWN, ^monitor, :process, _pid, {:shutdown, :ok}}, 10_000

      {:ok, path} = HotManifest.log_path(manifest, @table)
      written = for line <- File.stream!(path), do: JSON.decode!(line)["id"]
      assert written == Enum.sort([entry.id | ids])
      assert HotManifest.log_size(manifest, @table).bytes == File.stat!(path).size
    end

    test "leaves no staged file behind", %{manifest: manifest} do
      add(manifest, @table, rows(1))

      assert HotManifest.compact(manifest, @table) == :ok

      {:ok, path} = HotManifest.log_path(manifest, @table)
      assert File.ls!(Path.dirname(path)) == ["manifest.log"]
    end

    test "resets the tracked size and the baseline to what it wrote", context do
      manifest = context.manifest
      dropped = add(manifest, @table, rows(1))
      kept = add(manifest, @table, rows(1))
      :ok = HotManifest.drop(manifest, @table, [dropped.id])

      assert HotManifest.compact(manifest, @table) == :ok

      {:ok, path} = HotManifest.log_path(manifest, @table)
      assert %{bytes: bytes, baseline: baseline} = HotManifest.log_size(manifest, @table)
      assert bytes == File.stat!(path).size
      assert baseline == bytes
      assert [^kept] = HotManifest.entries(manifest, @table)
    end

    test "a failed compaction leaves the size alone", context do
      manifest = context.manifest
      add(manifest, @table, rows(1))
      before = HotManifest.log_size(manifest, @table)

      {:ok, path} = HotManifest.log_path(manifest, @table)
      File.chmod!(Path.dirname(path), 0o500)
      on_exit(fn -> File.chmod(Path.dirname(path), 0o700) end)

      assert {:error, {:compaction_failed, _reason}} = HotManifest.compact(manifest, @table)
      assert HotManifest.log_size(manifest, @table) == before
    end
  end

  describe "log_size/2" do
    setup(context, do: %{manifest: start_manifest(context, context.local)})

    test "is zero for a table with no log", %{manifest: manifest} do
      assert HotManifest.log_size(manifest, @table) == %{bytes: 0, baseline: 0}
    end

    test "tracks the file as appends accumulate", %{manifest: manifest} do
      entry = add(manifest, @table, rows(1))
      {:ok, path} = HotManifest.log_path(manifest, @table)

      assert %{bytes: after_add, baseline: 0} = HotManifest.log_size(manifest, @table)
      assert after_add == File.stat!(path).size

      :ok = HotManifest.retire(manifest, @table, [entry.id], 3)

      assert %{bytes: after_retire} = HotManifest.log_size(manifest, @table)
      assert after_retire == File.stat!(path).size
      assert after_retire > after_add
    end

    test "counts appends made through a held log", %{manifest: manifest} do
      {:ok, log} = HotManifest.open_log(manifest, @table)

      segment = write(manifest, @table, rows(1))
      {:ok, _entry} = HotManifest.add(manifest, @table, segment, log)

      {:ok, path} = HotManifest.log_path(manifest, @table)
      assert %{bytes: bytes} = HotManifest.log_size(manifest, @table)
      assert bytes == File.stat!(path).size

      assert HotManifest.close_log(log) == :ok
    end

    test "is re-derived from the file by recovery, with a baseline of zero", context do
      manifest = context.manifest
      add(manifest, @table, rows(1))
      {:ok, path} = HotManifest.log_path(manifest, @table)

      restarted = %{start_manifest(context, context.local) | log_dir: manifest.log_dir}
      assert HotManifest.log_size(restarted, @table) == %{bytes: 0, baseline: 0}

      {:ok, _report} = HotManifest.recover(restarted, @table)

      assert HotManifest.log_size(restarted, @table) == %{
               bytes: File.stat!(path).size,
               baseline: 0
             }
    end
  end

  describe "compaction_due?/4" do
    setup(context, do: %{manifest: start_manifest(context, context.local)})

    test "is false below the floor", %{manifest: manifest} do
      add(manifest, @table, rows(1))

      %{bytes: bytes} = HotManifest.log_size(manifest, @table)

      refute HotManifest.compaction_due?(manifest, @table, bytes + 1, 1)
      assert HotManifest.compaction_due?(manifest, @table, bytes, 1)
    end

    test "is false for a table this node holds no log for", %{manifest: manifest} do
      refute HotManifest.compaction_due?(manifest, @table, 0, 1)
    end

    test "needs the ratio again once a compaction sets a baseline", %{manifest: manifest} do
      for _ <- 1..4, do: add(manifest, @table, rows(1))
      :ok = HotManifest.compact(manifest, @table)

      %{baseline: baseline} = HotManifest.log_size(manifest, @table)
      assert baseline > 0

      refute HotManifest.compaction_due?(manifest, @table, 0, 2)

      for _ <- 1..5, do: add(manifest, @table, rows(1))

      assert HotManifest.compaction_due?(manifest, @table, 0, 2)
    end

    test "a log whose entries all left compacts on the floor alone", %{manifest: manifest} do
      entry = add(manifest, @table, rows(1))
      :ok = HotManifest.drop(manifest, @table, [entry.id])
      :ok = HotManifest.compact(manifest, @table)

      assert %{bytes: 0, baseline: 0} = HotManifest.log_size(manifest, @table)

      next = add(manifest, @table, rows(1))
      :ok = HotManifest.drop(manifest, @table, [next.id])

      assert HotManifest.compaction_due?(manifest, @table, 1, 100)
    end
  end

  describe "against a store that is not a filesystem" do
    setup context do
      %{manifest: start_manifest(context, MemoryStore.new())}
    end

    test "adds, retires and reads entries the same way", %{manifest: manifest} do
      entry = add(manifest, @table, rows(3))

      assert entry.row_count == 3
      assert HotManifest.entries(manifest, @table) == [entry]

      assert HotManifest.retire(manifest, @table, [entry.id], 4) == :ok
      assert {:ok, retired} = HotManifest.entry(manifest, @table, entry.id)
      assert retired.sealed_at == 4
    end

    test "recovers from the log and reconciles against the store", context do
      manifest = context.manifest
      logged = add(manifest, @table, rows(1))
      unlogged = write(manifest, @table, rows(1))

      assert {:ok, report} = HotManifest.recover(manifest, @table)

      assert report.orphans == [unlogged.key]
      assert MemoryStore.fetch(manifest.store, unlogged.key) == :error
      assert Enum.map(HotManifest.entries(manifest, @table), & &1.id) == [logged.id]
    end

    test "drops a segment through the store, not the filesystem", %{manifest: manifest} do
      entry = add(manifest, @table, rows(1))

      assert {:ok, _contents} = MemoryStore.fetch(manifest.store, entry.key)
      assert HotManifest.drop(manifest, @table, [entry.id]) == :ok
      assert MemoryStore.fetch(manifest.store, entry.key) == :error
    end

    test "reports a location no filesystem can open", %{manifest: manifest} do
      entry = add(manifest, @table, rows(1))

      assert Store.location(manifest.store, entry.key) == "memory://" <> entry.key
      refute File.exists?(Store.location(manifest.store, entry.key))
    end
  end

  describe "expire_batches/3" do
    @none MapSet.new()

    test "keeps every id while no time is set", context do
      manifest = start_manifest(context, context.local)
      put_aged(manifest, @table, 1_000_000_000, ["old"])

      assert HotManifest.expire_batches(manifest, @table, @none) == :ok
      assert {:ok, _ack} = HotManifest.batch_ack(manifest, @table, "old")
    end

    test "forgets the ids of old entries, and keeps the entries and the ids of young ones",
         context do
      manifest = start_manifest(context, context.local, batch_id_keep_ms: 60_000)
      old = put_aged(manifest, @table, 90_000, ["a", "b"])
      young = put_aged(manifest, @table, 30_000, ["c"])
      put_aged(manifest, @other, 90_000, ["a"])

      :ok = HotManifest.expire_batches(manifest, @table, @none)

      assert HotManifest.batch_ack(manifest, @table, "a") == :error
      assert HotManifest.batch_ack(manifest, @table, "b") == :error
      assert {:ok, _ack} = HotManifest.batch_ack(manifest, @table, "c")
      assert {:ok, _ack} = HotManifest.batch_ack(manifest, @other, "a")
      assert index_size(manifest) == 2

      assert HotManifest.entries(manifest, @table) |> Enum.sort_by(& &1.added_at) ==
               [Entry.without_batch_ids(old), young]
    end

    test "looks at an entry once, not on every call", context do
      manifest = start_manifest(context, context.local, batch_id_keep_ms: 60_000)
      for n <- 1..3, do: put_aged(manifest, @table, 90_000, ["id-#{n}"])
      assert expiring_size(manifest) == 3

      :ok = HotManifest.expire_batches(manifest, @table, @none)

      assert expiring_size(manifest) == 0
    end

    test "keeps the ids of a batch whose caller has no answer yet", context do
      manifest = start_manifest(context, context.local, batch_id_keep_ms: 60_000)
      put_aged(manifest, @table, 90_000, ["answered"])
      put_aged(manifest, @table, 80_000, ["waiting", "other"])

      :ok = HotManifest.expire_batches(manifest, @table, MapSet.new(["waiting"]))

      assert HotManifest.batch_ack(manifest, @table, "answered") == :error
      assert {:ok, _ack} = HotManifest.batch_ack(manifest, @table, "waiting")

      :ok = HotManifest.expire_batches(manifest, @table, @none)
      assert HotManifest.batch_ack(manifest, @table, "waiting") == :error
    end

    test "does not bring back an entry that is dropped at the same time", context do
      manifest = start_manifest(context, context.local, batch_id_keep_ms: 60_000)
      ids = for _n <- 1..500, do: put_aged(manifest, @table, 90_000, []).id
      drop = Task.async(fn -> HotManifest.drop(manifest, @table, ids) end)

      wait_until_dropping(manifest, length(ids))
      :ok = HotManifest.expire_batches(manifest, @table, @none)

      assert Task.await(drop) == :ok
      assert HotManifest.entries(manifest, @table) == []
    end

    test "a rewrite of the log leaves the forgotten ids out", context do
      manifest = start_manifest(context, context.local, batch_id_keep_ms: 60_000)
      put_aged(manifest, @table, 90_000, ["forgotten"])
      put_aged(manifest, @table, 30_000, ["kept"])
      {:ok, path} = HotManifest.log_path(manifest, @table)

      :ok = HotManifest.expire_batches(manifest, @table, @none)
      assert File.read!(path) =~ "forgotten"

      :ok = HotManifest.compact(manifest, @table)
      refute File.read!(path) =~ "forgotten"
      assert File.read!(path) =~ "kept"
    end

    test "recovery indexes no id that is too old, and all of them without the time", context do
      writer = start_manifest(context, context.local)
      put_aged(writer, @table, 90_000, ["old"])
      put_aged(writer, @table, 30_000, ["young"])

      forgetful = start_manifest(context, context.local, batch_id_keep_ms: 60_000)
      {:ok, %{entries: 2}} = HotManifest.recover(forgetful, @table)
      assert HotManifest.batch_ack(forgetful, @table, "old") == :error
      assert {:ok, _ack} = HotManifest.batch_ack(forgetful, @table, "young")

      default = start_manifest(context, context.local)
      {:ok, %{entries: 2}} = HotManifest.recover(default, @table)
      assert {:ok, _ack} = HotManifest.batch_ack(default, @table, "old")
    end

    test "recovery in a running node forgets the ids that got too old meanwhile", context do
      manifest = start_manifest(context, context.local, batch_id_keep_ms: 60_000)
      put_aged(manifest, @table, 90_000, ["old"])
      assert {:ok, _ack} = HotManifest.batch_ack(manifest, @table, "old")

      {:ok, %{entries: 1}} = HotManifest.recover(manifest, @table)

      assert HotManifest.batch_ack(manifest, @table, "old") == :error
      assert index_size(manifest) == 0
    end

    test "a recovered young id still gets old", context do
      writer = start_manifest(context, context.local)
      put_aged(writer, @table, 500, ["young"])

      manifest = start_manifest(context, context.local, batch_id_keep_ms: 1_000)
      {:ok, _report} = HotManifest.recover(manifest, @table)
      assert {:ok, _ack} = HotManifest.batch_ack(manifest, @table, "young")

      Process.sleep(600)
      :ok = HotManifest.expire_batches(manifest, @table, @none)

      assert HotManifest.batch_ack(manifest, @table, "young") == :error
    end
  end

  describe "batch dedup (T-41)" do
    setup(context, do: %{manifest: start_manifest(context, context.local)})

    test "add with batch ids makes batch_ack answer with the commit's ack", %{
      manifest: manifest
    } do
      segment = write(manifest, @table, rows(3))
      {:ok, entry} = HotManifest.add(manifest, @table, segment, nil, ["batch-a", "batch-b"])

      ack = %{segment_id: entry.id, row_count: 3}
      assert HotManifest.batch_ack(manifest, @table, "batch-a") == {:ok, ack}
      assert HotManifest.batch_ack(manifest, @table, "batch-b") == {:ok, ack}
      assert HotManifest.batch_ack(manifest, @table, "batch-c") == :error
      assert HotManifest.batch_ack(manifest, @other, "batch-a") == :error
    end

    test "an id lives exactly as long as its entry", %{manifest: manifest} do
      segment = write(manifest, @table, rows(2))
      {:ok, entry} = HotManifest.add(manifest, @table, segment, nil, ["batch-a"])

      :ok = HotManifest.drop(manifest, @table, [entry.id])

      assert HotManifest.batch_ack(manifest, @table, "batch-a") == :error
    end

    test "retirement keeps the id answering until the reaper drops the entry", %{
      manifest: manifest
    } do
      segment = write(manifest, @table, rows(2))
      {:ok, entry} = HotManifest.add(manifest, @table, segment, nil, ["batch-a"])

      {:ok, _claim} =
        HotManifest.claim(manifest, @table, [entry.id], ["analytics/events/#{entry.id}.parquet"])

      :ok = HotManifest.retire(manifest, @table, [entry.id], 7)

      assert {:ok, _ack} = HotManifest.batch_ack(manifest, @table, "batch-a")
    end

    test "recovery rebuilds the index from the log", context do
      manifest = start_manifest(context, context.local)
      segment = write(manifest, @table, rows(2))
      {:ok, entry} = HotManifest.add(manifest, @table, segment, nil, ["batch-a"])

      rebuilt = start_manifest(context, context.local)
      {:ok, _report} = HotManifest.recover(rebuilt, @table)

      assert HotManifest.batch_ack(rebuilt, @table, "batch-a") ==
               {:ok, %{segment_id: entry.id, row_count: 2}}
    end

    test "a rewrite of the log keeps the ids for the next recovery", context do
      manifest = context.manifest
      segment = write(manifest, @table, rows(2))
      {:ok, entry} = HotManifest.add(manifest, @table, segment, nil, ["batch-a", "batch-b"])
      :ok = HotManifest.compact(manifest, @table)

      rebuilt = start_manifest(context, context.local)
      {:ok, _report} = HotManifest.recover(rebuilt, @table)

      for id <- ["batch-a", "batch-b"] do
        assert HotManifest.batch_ack(rebuilt, @table, id) ==
                 {:ok, %{segment_id: entry.id, row_count: 2}}
      end
    end

    test "a log written before the ids were packed still answers for them", context do
      manifest = context.manifest
      segment = write(manifest, @table, rows(2))
      {:ok, path} = HotManifest.log_path(manifest, @table)
      File.mkdir_p!(Path.dirname(path))

      File.write!(path, """
      {"added_at":1,"batch_ids":["batch-a","batch-b"],"byte_size":9,"claim_keys":[],\
      "field_ids":null,"id":"#{segment.id}","key":"#{segment.key}","op":"add",\
      "retired_at":null,"row_count":2,"sealed_at":null,"stats":{}}
      """)

      {:ok, %{entries: 1}} = HotManifest.recover(manifest, @table)

      for id <- ["batch-a", "batch-b"] do
        assert HotManifest.batch_ack(manifest, @table, id) ==
                 {:ok, %{segment_id: segment.id, row_count: 2}}
      end
    end

    test "recovery in a running node keeps the ids of live entries and forgets the others",
         context do
      manifest = context.manifest

      {:ok, gone} =
        HotManifest.add(manifest, @table, write(manifest, @table, rows(1)), nil, ["a"])

      {:ok, kept} =
        HotManifest.add(manifest, @table, write(manifest, @table, rows(2)), nil, ["b"])

      {:ok, _} = HotManifest.add(manifest, @other, write(manifest, @other, rows(3)), nil, ["a"])

      :ok = Store.delete(manifest.store, gone.key)
      {:ok, %{missing: [_gone]}} = HotManifest.recover(manifest, @table)

      assert HotManifest.batch_ack(manifest, @table, "a") == :error
      assert {:ok, %{row_count: 3}} = HotManifest.batch_ack(manifest, @other, "a")

      assert HotManifest.batch_ack(manifest, @table, "b") ==
               {:ok, %{segment_id: kept.id, row_count: 2}}

      :ok = HotManifest.drop(manifest, @table, [kept.id])
      assert index_size(manifest) == 1
    end

    test "dropping a failed copy of a batch keeps the id of the copy that landed", %{
      manifest: manifest
    } do
      {:ok, failed} =
        HotManifest.add(manifest, @table, write(manifest, @table, rows(1)), nil, ["a"])

      {:ok, landed} =
        HotManifest.add(manifest, @table, write(manifest, @table, rows(1)), nil, ["a"])

      :ok = HotManifest.drop(manifest, @table, [failed.id])

      assert HotManifest.batch_ack(manifest, @table, "a") ==
               {:ok, %{segment_id: landed.id, row_count: 1}}
    end

    test "an entry from another node answers for its ids, packed or not", context do
      owner = context.manifest
      segment = write(owner, @table, rows(2))
      {:ok, entry} = HotManifest.add(owner, @table, segment, nil, ["batch-a", "batch-b"])

      for received <- [entry, Entry.unpacked(entry)] do
        replica = start_manifest(context, context.local)

        assert HotManifest.put_entry(replica, @table, received) == {:ok, entry}
        assert HotManifest.entry(replica, @table, entry.id) == {:ok, entry}

        assert HotManifest.batch_ack(replica, @table, "batch-b") ==
                 {:ok, %{segment_id: entry.id, row_count: 2}}
      end
    end

    test "an id costs at most 150 bytes, and a read of its entry does not copy it", %{
      manifest: manifest
    } do
      ids =
        for n <- 1..2_000, do: :sha256 |> :crypto.hash(<<n::32>>) |> Base.encode16(case: :lower)

      empty = index_bytes(manifest)
      {:ok, _} = HotManifest.add(manifest, @table, write(manifest, @table, rows(1)), nil, ids)

      {:ok, entry} =
        HotManifest.entry(manifest, @table, hd(HotManifest.entries(manifest, @table)).id)

      packed = entry.batch_ids |> :erlang.term_to_binary() |> byte_size()

      assert (index_bytes(manifest) - empty + packed) / 2_000 <= 150
      assert :erts_debug.flat_size(entry) < 500
    end

    test "batch index rows never pollute the entry listing", %{manifest: manifest} do
      segment = write(manifest, @table, rows(1))
      {:ok, entry} = HotManifest.add(manifest, @table, segment, nil, ["batch-a"])

      assert [%Entry{id: id}] = HotManifest.entries(manifest, @table)
      assert id == entry.id
    end
  end
end
