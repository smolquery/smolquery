defmodule Smolquery.BufferService.HotManifest.Entry do
  @moduledoc """
  One micro-segment, as the hot manifest knows it.

  An entry is what a query planner prunes on and what the sealer asks for: the
  segment's key, its size, and the flush-time min-max stats the writer produced.
  It also carries the two facts the seal handoff turns on — `sealed_at`, the
  catalog snapshot a sealer committed this segment at, and `retired_at`, when that
  happened. Whether a query counts an entry goes by `claim_keys` against the catalog,
  not by either field (`Smolquery.QueryService.Planner`). `sealed_at` only decides how
  much of the entry a read at a snapshot is sent (`HotManifest.entries_at/4`); the
  grace-period reaper deletes on `retired_at`. One saves a read, the other is a
  cleanup schedule, which is why they are separate fields rather than one timestamp.

  ## Records survive a restart, so stats are typed on the way out

  An entry is persisted as a line of NDJSON in the table's manifest log, and JSON
  has no date or timestamp. Stats bounds are therefore tagged when they are not
  plain scalars, so `~N[2026-07-31 12:00:00]` comes back a `NaiveDateTime` rather
  than a string that no longer compares against anything. Losing stats would not
  corrupt a query — it would silently stop pruning after every restart, which is
  worse than a crash for being invisible.

  A tagged bound is read back with `Smolquery.StatText`, not
  `NaiveDateTime.from_iso8601/1`, because the writer bounds years past 9999
  (`10000-01-01T00:00:00.000000`), which the ISO readers refuse. A timestamp
  comes back at microsecond precision, as the writer produced it; a value
  `Smolquery.StatText` cannot read, such as a negative year, comes back
  `nil`, an unknown bound. A fraction finer than a microsecond, which the
  writer never logs, is rounded outward as the writer would have: a `min`
  down and a `max` up, so a replayed bound is never narrower than the one
  written.
  """

  alias Smolquery.BufferService.HotManifest.BatchIds
  alias Smolquery.Segments.Segment
  alias Smolquery.StatText

  @enforce_keys [:id, :key, :row_count, :byte_size, :added_at]
  defstruct [
    :id,
    :key,
    :row_count,
    :byte_size,
    :added_at,
    :sealed_at,
    :retired_at,
    :field_ids,
    stats: %{},
    claim_keys: [],
    batch_ids: %BatchIds{}
  ]

  @type column_stats :: Segment.column_stats()

  @typedoc """
  What every reader of this segment projects it by (PL-62): the column id
  each of the file's columns was written under, by its name in the file.
  Recorded at write, so it is the schema *then*, whatever the catalog says
  now — which is the point. `nil` for a segment written before ids existed;
  such a segment is read by name, as it always was.
  """
  @type field_ids :: Segment.field_ids()

  @type t :: %__MODULE__{
          id: String.t(),
          key: String.t(),
          row_count: non_neg_integer(),
          byte_size: non_neg_integer(),
          added_at: integer(),
          sealed_at: non_neg_integer() | nil,
          retired_at: integer() | nil,
          field_ids: field_ids(),
          stats: %{optional(String.t()) => column_stats()},
          claim_keys: [String.t()],
          batch_ids: BatchIds.t() | [String.t()]
        }

  @doc """
  The entry with its batch ids packed, as `HotManifest` holds it.
  """
  @spec packed(t()) :: t()
  def packed(%__MODULE__{} = entry), do: %{entry | batch_ids: BatchIds.pack(entry.batch_ids)}

  @doc """
  The entry with its batch ids as a list of strings, for another node.

  A node of a version without `BatchIds` writes the ids to its log and its index
  from that list.
  """
  @spec unpacked(t()) :: t()
  def unpacked(%__MODULE__{} = entry), do: %{entry | batch_ids: BatchIds.to_list(entry.batch_ids)}

  @doc """
  The entry without its batch ids, once they are older than a node keeps them.
  """
  @spec without_batch_ids(t()) :: t()
  def without_batch_ids(%__MODULE__{} = entry), do: %{entry | batch_ids: %BatchIds{}}

  @doc """
  The entry describing a freshly written segment, added at `added_at`.

  `batch_ids` are the idempotency keys of the client batches this segment's
  group commit covered — what lets a retry of any of them be answered with
  this entry instead of a second write. Empty for callers that sent none,
  which costs them nothing but the dedup.
  """
  @spec from_segment(Segment.t(), integer(), [String.t()]) :: t()
  def from_segment(%Segment{} = segment, added_at, batch_ids \\ []) do
    %__MODULE__{
      id: segment.id,
      key: segment.key,
      row_count: segment.row_count,
      byte_size: segment.byte_size,
      added_at: added_at,
      field_ids: segment.field_ids,
      stats: segment.stats,
      batch_ids: BatchIds.pack(batch_ids)
    }
  end

  @doc """
  Whether a sealer has committed this segment to the catalog.
  """
  @spec sealed?(t()) :: boolean()
  def sealed?(%__MODULE__{sealed_at: sealed_at}), do: not is_nil(sealed_at)

  @doc """
  Stamps an entry as sealed at a catalog snapshot.
  """
  @spec seal(t(), non_neg_integer(), integer()) :: t()
  def seal(%__MODULE__{} = entry, snapshot, retired_at),
    do: %{entry | sealed_at: snapshot, retired_at: retired_at}

  @doc """
  Whether a sealer has been asked to seal this segment, and into what.

  `claim_keys` names the sealed segment(s) the claim covering this entry will
  produce. It is what makes the handoff exactly-once, and it is deliberately
  *not* `sealed_at`: a planner cannot tell from a snapshot stamp whether the
  commit it describes is visible to *its* snapshot, but it can ask whether these
  keys are in the catalog's segment list at the snapshot it is reading. The buffer
  does read the stamp, but only to send less of an entry (`HotManifest.entries_at/4`),
  and the planner still applies the rule to what it gets.
  """
  @spec claimed?(t()) :: boolean()
  def claimed?(%__MODULE__{claim_keys: keys}), do: keys != []

  @doc """
  Stamps an entry as claimed for the sealed segment(s) `keys` name.
  """
  @spec claim(t(), [String.t()]) :: t()
  def claim(%__MODULE__{} = entry, keys), do: %{entry | claim_keys: keys}

  @doc """
  The log record for an entry, in full — replaying it restores the entry exactly.
  """
  @spec to_record(t()) :: map()
  def to_record(%__MODULE__{} = entry) do
    entry
    |> to_manifest()
    |> Map.merge(%{
      "op" => "add",
      "key" => entry.key,
      "batch_ids" => BatchIds.pack(entry.batch_ids)
    })
  end

  @doc """
  The entry as a manifest reader receives it: the log record without the three
  fields only the log needs (`"op"`, `"key"`, `"batch_ids"`).

  `stats: false` leaves the flush-time bounds out instead of building them and
  dropping them later. Encoding min, max and null_count for every column is most
  of what an entry costs — a 63-column table spends roughly 6.4 KB of a 6.7 KB
  entry there — and a caller that does not prune pays it for nothing. The sealer
  pulling its claim's inputs is that caller; the query planner is not, and asks
  for the stats.
  """
  @spec to_manifest(t(), [{:stats, boolean()}]) :: map()
  def to_manifest(%__MODULE__{} = entry, opts \\ []) do
    record = %{
      "id" => entry.id,
      "row_count" => entry.row_count,
      "byte_size" => entry.byte_size,
      "added_at" => entry.added_at,
      "sealed_at" => entry.sealed_at,
      "retired_at" => entry.retired_at,
      "claim_keys" => entry.claim_keys,
      "field_ids" => entry.field_ids
    }

    if Keyword.get(opts, :stats, true) do
      Map.put(record, "stats", encode_stats(entry.stats))
    else
      record
    end
  end

  @doc """
  The entry a log record describes.
  """
  @spec from_record(map()) :: {:ok, t()} | {:error, term()}
  def from_record(%{"id" => id, "key" => key, "row_count" => rows} = record)
      when is_binary(id) and is_binary(key) and is_integer(rows) do
    {:ok,
     %__MODULE__{
       id: id,
       key: key,
       row_count: rows,
       byte_size: Map.get(record, "byte_size", 0),
       added_at: Map.get(record, "added_at", 0),
       sealed_at: Map.get(record, "sealed_at"),
       retired_at: Map.get(record, "retired_at"),
       claim_keys: Map.get(record, "claim_keys") || [],
       batch_ids: BatchIds.pack(Map.get(record, "batch_ids") || []),
       field_ids: Map.get(record, "field_ids"),
       stats: record |> Map.get("stats", %{}) |> decode_stats()
     }}
  end

  def from_record(record), do: {:error, {:invalid_record, record}}

  defp encode_stats(stats) do
    Map.new(stats, fn {column, column_stats} ->
      {column,
       %{
         "min" => encode_bound(column_stats.min),
         "max" => encode_bound(column_stats.max),
         "null_count" => column_stats.null_count
       }}
    end)
  end

  @doc """
  Typed stats from their JSON form, exactly as `from_record/1` restores them.

  Public because the manifest travels as JSON beyond this module: a query
  planner pruning on a manifest it fetched over HTTP holds the same
  string-keyed stats a log record does, and must get the same
  `NaiveDateTime`/`Date` bounds back — a bound left as its ISO string would
  silently stop comparing, which is pruning lost without an error.
  """
  @spec decode_stats(map()) :: %{optional(String.t()) => column_stats()}
  def decode_stats(stats) do
    Map.new(stats, fn {column, column_stats} ->
      {column,
       %{
         min: decode_bound(column_stats["min"], :floor),
         max: decode_bound(column_stats["max"], :ceil),
         null_count: column_stats["null_count"]
       }}
    end)
  end

  defp encode_bound(%NaiveDateTime{} = value),
    do: %{"type" => "naive_datetime", "value" => NaiveDateTime.to_iso8601(value)}

  defp encode_bound(%Date{} = value),
    do: %{"type" => "date", "value" => Date.to_iso8601(value)}

  defp encode_bound(value), do: value

  defp decode_bound(%{"type" => "naive_datetime", "value" => value}, direction),
    do: StatText.naive_datetime(value, direction)

  defp decode_bound(%{"type" => "date", "value" => value}, _direction), do: StatText.date(value)

  defp decode_bound(value, _direction), do: value
end
