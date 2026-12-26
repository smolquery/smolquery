defmodule Smolquery.Test.PackedSegment do
  @moduledoc """
  Segments of the columns `series`, `ts` and `value` with any bits in them, also
  those of a NaN, which `Smolquery.Segments.ColumnarWriter` refuses.
  """

  alias Smolquery.Segments.ParquetFile

  @elements [
    %{name: "series", type: :int64, converted: :int_64, field_id: 1},
    %{name: "ts", type: :int64, converted: :timestamp_micros, field_id: 2},
    %{name: "value", type: :double, converted: nil, field_id: 3}
  ]

  @doc "The file of `rows`, each a series, a time in microseconds and the bits of a value."
  @spec encode([{integer(), integer(), integer()}]) :: iodata()
  def encode(rows) do
    pages =
      for {%{name: name, type: type}, index} <- Enum.with_index(@elements) do
        values = for row <- rows, do: <<elem(row, index)::little-64>>
        {min, max} = Enum.min_max_by(values, &number(type, &1), fn -> {<<>>, <<>>} end)
        %{name: name, type: type, page: Enum.join(values), min: min, max: max}
      end

    groups = if rows == [], do: [], else: [{length(rows), pages}]
    ParquetFile.encode(@elements, groups, {:zstd, 1})
  end

  @spec number(:int64 | :double, binary()) :: number()
  defp number(:int64, <<integer::signed-little-64>>), do: integer
  defp number(:double, <<float::float-little-64>>), do: float
  defp number(:double, _not_finite), do: 0.0
end
