defmodule Smolquery.BufferService.HotManifest.BatchIdsTest do
  use ExUnit.Case, async: true

  alias Smolquery.BufferService.HotManifest.BatchIds

  @table {"analytics", "events"}

  defp body_ids(count) do
    for n <- 1..count, do: :sha256 |> :crypto.hash(<<n::32>>) |> Base.encode16(case: :lower)
  end

  describe "pack/1 and to_list/1" do
    test "give back every id in its order" do
      ids =
        body_ids(1_000) ++ ["order-42", "żółć \"quoted\" \\ \n", String.duplicate("F", 64), ""]

      assert ids |> BatchIds.pack() |> BatchIds.to_list() == ids
    end

    test "hold no ids at all" do
      assert BatchIds.to_list(BatchIds.pack([])) == []
      assert BatchIds.pack([]) == %BatchIds{}
    end

    test "leave ids alone that are in the wanted form already" do
      packed = BatchIds.pack(["a", "b"])

      assert BatchIds.pack(packed) == packed
      assert BatchIds.to_list(["a", "b"]) == ["a", "b"]
    end

    test "keep the ids out of the term that ETS copies" do
      assert :erts_debug.flat_size(BatchIds.pack(body_ids(1_000))) < 32
    end

    test "take at most 40 bytes for the hash of a body" do
      %{packed: packed} = BatchIds.pack(body_ids(1_000))

      assert byte_size(packed) <= 40 * 1_000
    end
  end

  describe "to_json/1" do
    test "is the list of strings a manifest log record holds" do
      ids = ["a", "with \"quotes\""]

      assert ids |> BatchIds.pack() |> BatchIds.to_json() |> IO.iodata_to_binary() ==
               JSON.encode!(ids)
    end

    test "is what the ids encode to inside another term" do
      assert JSON.encode!(%{"batch_ids" => BatchIds.pack(["a", "b"])}) ==
               ~s({"batch_ids":["a","b"]})
    end
  end

  describe "key/2" do
    test "is 128 bits of a SHA-256" do
      <<expected::128, _rest::binary>> =
        :crypto.hash(:sha256, <<9::32, "analytics", 6::32, "events", "id">>)

      assert BatchIds.key(@table, "id") == expected
    end

    test "differs for ids that differ in their last character only" do
      [id] = body_ids(1)
      other = binary_part(id, 0, 63) <> if(String.ends_with?(id, "0"), do: "1", else: "0")

      refute BatchIds.key(@table, id) == BatchIds.key(@table, other)
    end

    test "differs for tables whose names only join to the same text" do
      keys =
        for {table_ref, id} <- [
              {{"ab", "c"}, "d"},
              {{"a", "bc"}, "d"},
              {{"a", "b"}, "cd"},
              {{"abc", ""}, "d"}
            ],
            do: BatchIds.key(table_ref, id)

      assert Enum.uniq(keys) == keys
    end
  end

  test "keys/2 makes the key of each id" do
    ids = body_ids(3)

    assert ids |> BatchIds.pack() |> BatchIds.keys(@table) ==
             Enum.map(ids, &BatchIds.key(@table, &1))
  end
end
