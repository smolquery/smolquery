defmodule Smolquery.Segments.PackedColumnsTest do
  use ExUnit.Case, async: true

  alias Smolquery.Segments.PackedColumns

  defp integers(values), do: for(value <- values, into: <<>>, do: <<value::signed-little-64>>)
  defp floats(values), do: for(value <- values, into: <<>>, do: <<value::float-little-64>>)

  defp rows([series, stamps, values]) do
    Enum.zip([
      for(<<value::signed-little-64 <- series>>, do: value),
      for(<<value::signed-little-64 <- stamps>>, do: value),
      for(<<value::float-little-64 <- values>>, do: value)
    ])
  end

  test "sorts the rows of all batches by the key columns" do
    batches =
      for _batch <- 1..5 do
        [
          integers(for _row <- 1..200, do: :rand.uniform(40) - 20),
          integers(for _row <- 1..200, do: :rand.uniform(1_000_000) - 500_000),
          floats(for _row <- 1..200, do: :rand.uniform())
        ]
      end

    sorted = batches |> PackedColumns.sort(2) |> rows()

    assert sorted == batches |> Enum.flat_map(&rows/1) |> Enum.sort()
  end

  test "sorts by one key and keeps the order of its equal rows" do
    batch = [integers([2, 1, 2, 1]), integers([4, 3, 2, 1]), floats([0.0, 0.0, 0.0, 0.0])]

    assert [batch] |> PackedColumns.sort(1) |> rows() |> Enum.map(&elem(&1, 1)) == [3, 1, 4, 2]
  end

  test "refuses columns of unequal length" do
    assert_raise ArgumentError, fn ->
      PackedColumns.sort([[integers([1, 2]), integers([1])]], 1)
    end

    assert_raise ArgumentError, fn -> PackedColumns.sort([[<<1, 2, 3>>]], 1) end
  end

  test "finds the bounds of integers and floats" do
    assert PackedColumns.integer_bounds(integers([3, -9, 7])) == {-9, 7}
    assert PackedColumns.float_bounds(floats([0.5, -1.5, 2.5])) == {-1.5, 2.5}

    assert PackedColumns.float_bounds(floats([0.5]) <> <<0x7FF8000000000000::little-64>>) ==
             :not_finite

    assert_raise ArgumentError, fn -> PackedColumns.integer_bounds(<<>>) end
  end
end
