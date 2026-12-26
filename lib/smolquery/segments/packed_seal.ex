defmodule Smolquery.Segments.PackedSeal do
  @moduledoc """
  Turns many segments of 64-bit columns into one sorted Parquet file, in Rust
  (`native/packed_seal`), without DuckDB.

  It is an external sort. The inputs are decoded one after the other. Each time
  16 MiB of rows are decoded they are sorted and written as a *run* to a scratch
  file. `create/3` starts the merge of all runs, and each `write_row_group/1`
  writes one row group of the output.

  ## Inputs

  `add/3` takes a segment as a binary, for the small ones of the hot tier.
  `add_file/3` takes one by its path, for sealed files of up to a gigabyte. It
  only opens the file, and then each `read_run/1` reads until one run is full.

  A segment may be written by this module, by
  `Smolquery.Segments.ColumnarWriter` or by DuckDB, in any order of rows. A
  column that may be null is taken as long as it holds no null.

  A segment that needs more than its bits moved is refused as
  `:unsupported_segment`: one that is compressed with LZ4, or one where a column
  has another type than here. An `:int64` is an INT64 without a meaning of its own
  or marked as a signed integer, a `:timestamp` is one marked as microseconds, with
  the flag for UTC or without it, and a `:float64` is a DOUBLE. So a time in
  milliseconds, an unsigned integer, a decimal and an INT32 are refused.

  ## Memory

  First 16 MiB of rows and what an input holds: the whole segment for `add/3`,
  one page of each column for a file, and never one of its row groups. A page is
  4 MiB in files of this module and up to a whole column of a row group in files
  of DuckDB, 8 MiB. Then one row group, which is 8 MiB for each column at
  1,048,576 rows, and 192 KiB for each run. The runs are the only part that grows
  with the inputs, by little: 100 million rows of three columns are 143 runs and
  add 27 MiB. A seal of 5.3 million rows adds 41 MB to the footprint of a node.
  The crate gives its large buffers back to the system at once, so the seal
  leaves none behind.

  ## Failures

  Every function runs on a dirty I/O scheduler, for the time of one run or one
  row group. A node has as many dirty CPU schedulers as CPUs, and remote write
  decodes on them: with two CPUs, two seals there made a decode wait up to 240 ms.
  One that fails answers `{:error, reason}`, also when the Rust code panics, since
  a raise would take the process that merges with it. Either ends the seal: its
  files are closed and a later call answers an error. The scratch file loses its
  name when it is opened, so nothing is left of it, also when the node is killed.

  A segment whose bytes are wrong is `{:damaged, message}`, also when the reader
  of the pages panics on them. An error of the system, such as a full disk, is a
  message alone, because it says nothing about the segment.

  The files stay open as long as someone holds the inputs or the output. A process
  that gives up between two calls and lives on has to call `close/1`.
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

  @typedoc "Why an input was not read."
  @type read_error :: :unsupported_segment | {:damaged, String.t()} | String.t()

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
          {:ok, non_neg_integer()} | {:error, read_error()}
  def add(_inputs, _segment, _names), do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Opens the Parquet file at `path` as the next input and answers the number of
  its rows. `read_run/1` has to read them before anything else is added. `names`
  are as for `add/3`.
  """
  @spec add_file(inputs(), Path.t(), [String.t()]) ::
          {:ok, non_neg_integer()} | {:error, read_error()}
  def add_file(_inputs, _path, _names), do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Reads the open file until a run is full. `:done` means that the file has
  ended and is closed.
  """
  @spec read_run(inputs()) :: {:ok, :more | :done} | {:error, read_error()}
  def read_run(_inputs), do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Gives up the inputs or the output: closes their files and frees the scratch
  file. Does nothing when the seal has ended, or for the inputs when the output
  was created. What was written of the output stays, for the caller to delete.
  """
  @spec close(inputs() | output()) :: :ok
  def close(_started), do: :erlang.nif_error(:nif_not_loaded)

  @doc "Ends the inputs and creates the output at `path`."
  @spec create(inputs(), Path.t(), options()) :: {:ok, output()} | {:error, String.t()}
  def create(_inputs, _path, _options), do: :erlang.nif_error(:nif_not_loaded)

  @doc "Writes the next row group. `:done` means that the file is complete."
  @spec write_row_group(output()) :: {:ok, :more | :done} | {:error, String.t()}
  def write_row_group(_output), do: :erlang.nif_error(:nif_not_loaded)
end
