defmodule Smolquery.Segments.PackedSeal do
  @moduledoc """
  Turns many segments of 64-bit columns into one sorted Parquet file, in Rust
  (`native/packed_seal`), without DuckDB.

  It is an external sort. `add/3` decodes one segment after the other. Each
  time 16 MiB of rows are decoded they are sorted and written as a *run* to a
  scratch file. `create/3` starts the merge of all runs, and each
  `write_row_group/1` writes one row group of the output.

  ## Memory

  First 16 MiB of rows and one segment more, then one row group, which is 8 MiB
  for each column at 1,048,576 rows, and 192 KiB for each run. The runs are the
  only part that grows with the claim, by little: 100 million rows of three
  columns are 143 runs and add 27 MiB. A seal of 5.3 million rows adds 41 MB to
  the footprint of a node. The crate gives its large buffers back to the system
  at once, so the seal leaves none behind.

  ## Inputs

  A segment may be written by `Smolquery.Segments.ColumnarWriter` or by DuckDB,
  in any order of rows. Its columns must hold no null. A segment that is
  compressed with LZ4 is refused as `:unsupported_codec`.

  ## Failures

  Every function runs on a dirty I/O scheduler, for the time of one run or one
  row group. A node has as many dirty CPU schedulers as CPUs, and remote write
  decodes on them: with two CPUs, two seals there made a decode wait up to 240 ms.
  One that fails answers `{:error, message}`, and one that panics
  raises. Either ends the seal: its files are closed and a later call answers an
  error. The scratch file loses its name when it is opened, so nothing is left
  of it, also when the node is killed.
  """

  use Rustler, otp_app: :smolquery, crate: "packed_seal", mode: :release

  @typedoc "A column of the output: its name, what it holds and its field id."
  @type column :: {String.t(), :int64 | :timestamp | :float64, pos_integer() | nil}

  @typedoc """
  How the output is written: the codec, the rows of a row group, and the size
  at which a page ends, or `nil` for 4 MiB.
  """
  @type options :: %{
          compression: :zstd | :snappy | :gzip | :uncompressed,
          row_group_rows: pos_integer(),
          page_bytes: pos_integer() | nil
        }

  @opaque inputs :: reference()
  @opaque output :: reference()

  @doc """
  Starts a seal of `columns`, sorted by the columns at the positions `keys`,
  which hold integers. `scratch` is the path of the scratch file.
  """
  @spec open([column()], [non_neg_integer(), ...], Path.t()) ::
          {:ok, inputs()} | {:error, String.t()}
  def open(_columns, _keys, _scratch), do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Adds the rows of the Parquet file `segment` and answers their number. `names`
  are the names of the columns in this file, in the order given to `open/3`.
  """
  @spec add(inputs(), binary(), [String.t()]) ::
          {:ok, non_neg_integer()} | {:error, String.t() | :unsupported_codec}
  def add(_inputs, _segment, _names), do: :erlang.nif_error(:nif_not_loaded)

  @doc "Ends the inputs and creates the output at `path`."
  @spec create(inputs(), Path.t(), options()) :: {:ok, output()} | {:error, String.t()}
  def create(_inputs, _path, _options), do: :erlang.nif_error(:nif_not_loaded)

  @doc "Writes the next row group. `:done` means that the file is complete."
  @spec write_row_group(output()) :: {:ok, :more | :done} | {:error, String.t()}
  def write_row_group(_output), do: :erlang.nif_error(:nif_not_loaded)
end
