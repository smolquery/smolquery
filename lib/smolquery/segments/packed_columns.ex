defmodule Smolquery.Segments.PackedColumns do
  @moduledoc """
  Sorts packed columns and finds their bounds, in Rust (`native/packed_columns`).

  A packed column is a binary of little-endian 64-bit values. Keys are signed
  integers, which is what `:int64` and `:timestamp` columns hold.

  The sort counts the rows of each value of the first key and puts them in
  place. It compares rows only where the other keys are out of order. So it is
  cheap when the first key repeats, as a series does in a batch of samples.
  """

  use Rustler, otp_app: :smolquery, crate: "packed_columns", mode: :release

  @doc """
  The columns with the rows of all `batches`, sorted by the first `key_count`
  columns. Every batch lists the same columns in the same order. Runs on a dirty
  CPU scheduler.
  """
  @spec sort([[binary()]], pos_integer()) :: [binary()]
  def sort(_batches, _key_count), do: :erlang.nif_error(:nif_not_loaded)

  @doc "The least and the greatest of the signed integers in `column`, which holds at least one."
  @spec integer_bounds(binary()) :: {integer(), integer()}
  def integer_bounds(_column), do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  The least and the greatest of the floats in `column`, which holds at least
  one, or `:not_finite` when it holds a NaN or an infinity.
  """
  @spec float_bounds(binary()) :: {float(), float()} | :not_finite
  def float_bounds(_column), do: :erlang.nif_error(:nif_not_loaded)
end
