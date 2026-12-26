defmodule Smolquery.BufferService.HotClientTest do
  use ExUnit.Case, async: false

  alias Smolquery.BufferService
  alias Smolquery.BufferService.Client
  alias Smolquery.BufferService.HotClient
  alias Smolquery.BufferService.HotManifest
  alias Smolquery.BufferService.HotServer
  alias Smolquery.Schema

  @moduletag :tmp_dir

  @table {"analytics", "events"}
  @linux match?({:unix, :linux}, :os.type())

  defp batch(range) do
    %{schema: Schema.new!([{"id", :int64}]), rows: for(i <- range, do: %{"id" => i})}
  end

  defp start_buffer(context, opts \\ []) do
    name = :"hot_client_buffer_#{:erlang.unique_integer([:positive])}"

    opts =
      Keyword.merge(
        [name: name, dir: Path.join(context.tmp_dir, "buffer"), flush_interval_ms: 25],
        opts
      )

    start_supervised!({BufferService.Supervisor, opts}, id: name)
    on_exit(fn -> BufferService.Runtime.delete(name) end)

    name
  end

  describe "segment/2" do
    test "answers the file of an entry, and an error for one that is gone", context do
      buffer = start_buffer(context)
      {:ok, _ack} = Client.write_batch(buffer, @table, batch(1..3))
      {:ok, [%{"url" => url}]} = HotClient.manifest(HotServer.base_url(buffer), @table)

      assert {:ok, <<"PAR1", _rest::binary>> = file} = HotClient.segment(url, 5_000)
      assert binary_part(file, byte_size(file), -4) == "PAR1"

      gone = String.replace(url, ~r"[^/]+\.parquet$", "01KYWPEEGAM8FQVQS5S2QF26SV.parquet")
      assert HotClient.segment(gone, 5_000) == {:error, {:segment_status, 404, gone}}
    end

    test "reports an unreachable buffer node rather than raising" do
      assert {:error, {:segment_unreachable, _reason, _url}} =
               HotClient.segment("http://127.0.0.1:1/a.parquet", 200)
    end
  end

  describe "manifest/3" do
    test "reads the owning node's entries over HTTP", context do
      buffer = start_buffer(context)
      {:ok, ack} = Client.write_batch(buffer, @table, batch(1..3))

      assert {:ok, [entry]} = HotClient.manifest(HotServer.base_url(buffer), @table)
      assert entry["id"] == ack.segment_id
      assert entry["row_count"] == 3
      assert entry["claim_keys"] == []
      assert String.starts_with?(entry["url"], HotServer.base_url(buffer))
    end

    test "an untouched table is an empty manifest, not an error", context do
      buffer = start_buffer(context)

      assert HotClient.manifest(HotServer.base_url(buffer), {"analytics", "absent"}) ==
               {:ok, []}
    end

    test "tolerates a base url with a trailing slash", context do
      buffer = start_buffer(context)
      {:ok, _ack} = Client.write_batch(buffer, @table, batch(1..1))

      assert {:ok, [_entry]} = HotClient.manifest(HotServer.base_url(buffer) <> "/", @table)
    end

    test "reads only the ids a caller names (T-316)", context do
      buffer = start_buffer(context)
      {:ok, wanted} = Client.write_batch(buffer, @table, batch(1..1))
      {:ok, _rest} = Client.write_batch(buffer, @table, batch(2..2))

      assert {:ok, [entry]} =
               HotClient.manifest(HotServer.base_url(buffer), @table, ids: [wanted.segment_id])

      assert entry["id"] == wanted.segment_id
      assert entry["stats"]["id"]["max"] == 1
    end

    test "drops the stats for a caller that does not prune", context do
      buffer = start_buffer(context)
      {:ok, ack} = Client.write_batch(buffer, @table, batch(1..3))

      assert {:ok, [entry]} =
               HotClient.manifest(HotServer.base_url(buffer), @table,
                 ids: [ack.segment_id],
                 stats: false
               )

      refute Map.has_key?(entry, "stats")
      assert entry["row_count"] == 3
      assert String.starts_with?(entry["url"], HotServer.base_url(buffer))
    end

    test "drops the stats from a whole-manifest read too (T-449)", context do
      buffer = start_buffer(context)
      {:ok, ack} = Client.write_batch(buffer, @table, batch(1..3))
      {:ok, _more} = Client.write_batch(buffer, @table, batch(4..4))

      assert {:ok, entries} = HotClient.manifest(HotServer.base_url(buffer), @table, stats: false)

      assert Enum.count(entries) == 2
      refute Enum.any?(entries, &Map.has_key?(&1, "stats"))
      assert Enum.any?(entries, &(&1["id"] == ack.segment_id))
    end

    test "a snapshot reaches the node on a whole-manifest read, alone or beside stats (T-328)",
         context do
      buffer = start_buffer(context)
      {:ok, ack} = Client.write_batch(buffer, @table, batch(1..3))
      {:ok, runtime} = BufferService.Runtime.fetch(buffer)
      key = "analytics/events/#{ack.segment_id}.parquet"
      {:ok, _claim} = HotManifest.claim(runtime.manifest, @table, [ack.segment_id], [key])
      :ok = HotManifest.retire(runtime.manifest, @table, [ack.segment_id], 4, [key])
      reduced = %{"id" => ack.segment_id, "sealed_at" => 4, "claim_keys" => [key]}
      base_url = HotServer.base_url(buffer)

      assert HotClient.manifest(base_url, @table, snapshot: 4) == {:ok, [reduced]}
      assert HotClient.manifest(base_url, @table, snapshot: 4, stats: false) == {:ok, [reduced]}

      assert {:ok, [whole]} = HotClient.manifest(base_url, @table, snapshot: 3, stats: false)
      assert whole["row_count"] == 3
      refute Map.has_key?(whole, "stats")
    end

    test "a scoped read ignores a snapshot and answers its ids whole", context do
      buffer = start_buffer(context)
      {:ok, ack} = Client.write_batch(buffer, @table, batch(1..3))
      {:ok, runtime} = BufferService.Runtime.fetch(buffer)
      key = "analytics/events/#{ack.segment_id}.parquet"
      {:ok, _claim} = HotManifest.claim(runtime.manifest, @table, [ack.segment_id], [key])
      :ok = HotManifest.retire(runtime.manifest, @table, [ack.segment_id], 4, [key])

      assert {:ok, [entry]} =
               HotClient.manifest(HotServer.base_url(buffer), @table,
                 ids: [ack.segment_id],
                 snapshot: 4
               )

      assert entry["row_count"] == 3
    end

    test "an id the node no longer holds is absent from a scoped read", context do
      buffer = start_buffer(context)

      assert HotClient.manifest(HotServer.base_url(buffer), @table,
               ids: ["01KYWPEEGAM8FQVQS5S2QF26SV"]
             ) == {:ok, []}
    end

    test "reports an unreachable buffer node rather than raising" do
      assert {:error, {:manifest_unreachable, _reason}} =
               HotClient.manifest("http://127.0.0.1:1", @table)
    end

    test "reports a non-200 as a status error", context do
      buffer = start_buffer(context)
      base_url = HotServer.base_url(buffer)

      stop_supervised!(buffer)

      assert match?({:error, {:manifest_status, 503}}, HotClient.manifest(base_url, @table)) or
               match?(
                 {:error, {:manifest_unreachable, _reason}},
                 HotClient.manifest(base_url, @table)
               )
    end

    test "refuses a table name that is not an identifier", context do
      buffer = start_buffer(context)

      assert HotClient.manifest(HotServer.base_url(buffer), {"analytics", "../etc"}) ==
               {:error, {:invalid_identifier, "../etc"}}
    end
  end

  describe "newest/4 (T-449)" do
    test "reads one newest-first page, and says where the next one starts", context do
      buffer = start_buffer(context)
      base_url = HotServer.base_url(buffer)
      acks = for n <- 1..3, do: elem(Client.write_batch(buffer, @table, batch(n..n)), 1)
      [oldest, middle, newest] = acks |> Enum.map(& &1.segment_id) |> Enum.sort()

      assert {:ok, [first, second], next} = HotClient.newest(base_url, @table, 2, stats: false)
      assert {first["id"], second["id"], next} == {newest, middle, middle}
      refute Map.has_key?(first, "stats")

      assert {:ok, [last], nil} = HotClient.newest(base_url, @table, 2, before: next)
      assert last["id"] == oldest
      assert Map.has_key?(last, "stats")
    end

    test "an untouched table is an empty page with no next", context do
      buffer = start_buffer(context)

      assert HotClient.newest(HotServer.base_url(buffer), @table, 5) == {:ok, [], nil}
    end

    test "reports an unreachable buffer node rather than raising" do
      assert {:error, {:manifest_unreachable, _reason}} =
               HotClient.newest("http://127.0.0.1:1", @table, 5)
    end

    test "refuses a table name that is not an identifier", context do
      buffer = start_buffer(context)

      assert HotClient.newest(HotServer.base_url(buffer), {"analytics", "../etc"}, 5) ==
               {:error, {:invalid_identifier, "../etc"}}
    end
  end

  describe "connections (T-614)" do
    @tag skip: not @linux and "Linux socket options"
    test "the pooled socket to a buffer node carries PeerSocket's bounds", context do
      buffer = start_buffer(context)
      base_url = HotServer.base_url(buffer)
      port = base_url |> URI.parse() |> Map.fetch!(:port)

      assert {:ok, []} = HotClient.manifest(base_url, @table)

      [socket | _rest] = sockets_to(port)

      {:ok, options} =
        :inet.getopts(socket, [:keepalive] ++ for(o <- [4, 5, 18], do: {:raw, 6, o, 4}))

      assert {:keepalive, true} in options

      assert for(
               {:raw, 6, option, <<value::32-native>>} <- options,
               into: %{},
               do: {option, value}
             ) ==
               %{4 => 5, 5 => 5, 18 => 15_000}
    end
  end

  defp sockets_to(port) do
    for socket <- Port.list(),
        Port.info(socket, :name) == {:name, ~c"tcp_inet"},
        match?({:ok, {_address, ^port}}, :inet.peername(socket)),
        do: socket
  end
end
