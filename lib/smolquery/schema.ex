defmodule Smolquery.Schema do
  @moduledoc """
  Logical table schemas, and the one place the three type systems meet.

  A segment's life crosses three type vocabularies: smolquery's own logical
  types (what the API speaks), Explorer dtypes (what the segment writer
  encodes), and DuckDB types (what the catalog declares and the engine reads).
  The mapping lives here once, so a new type is one row in one table rather
  than a change in three modules.

  | logical | API name | Explorer dtype | DuckDB |
  |---|---|---|---|
  | `:int64` | `INT64` | `{:s, 64}` | `BIGINT` |
  | `:float64` | `FLOAT64` | `{:f, 64}` | `DOUBLE` |
  | `:string` | `STRING` | `:string` | `VARCHAR` |
  | `:bool` | `BOOL` | `:boolean` | `BOOLEAN` |
  | `:timestamp` | `TIMESTAMP` | `{:naive_datetime, :microsecond}` | `TIMESTAMP` |
  | `:timestamp_ns` | `TIMESTAMP_NS` | `{:naive_datetime, :nanosecond}` | `TIMESTAMP_NS` |
  | `:date` | `DATE` | `:date` | `DATE` |
  | `{:numeric, p, s}` | `NUMERIC(p,s)` | `{:decimal, p, s}` | `DECIMAL(p,s)` |
  | `{:map, :string, :string}` | `MAP(STRING, STRING)` | — | `MAP(VARCHAR, VARCHAR)` |
  | `{:array, scalar}` | `ARRAY<T>` | — | `T[]` |
  | `:variant` | `VARIANT` | — | `JSON` stored, `VARIANT` queried |

  The API names are the BigQuery-flavored strings `SmolqueryApi` speaks in
  table-schema JSON. `MAP(STRING, STRING)` is the one BigQuery does not have: it
  is ClickHouse's `Map(String, String)`, the shape OpenTelemetry attribute bags
  arrive in.

  ## A nanosecond timestamp stays text in Elixir

  `:timestamp_ns` stores nanoseconds (T-475), and a `NaiveDateTime` holds
  microseconds. So a value never becomes one on its way in:
  `value_from_json/2` checks the text and hands back a normalized string,
  which the flush's `read_json` casts at full precision. On the way out, a
  bound or a result value that has to be an Elixir term is a `NaiveDateTime`
  at microseconds, and `Smolquery.Segments.Writer` rounds a segment's bounds
  outward so pruning stays conservative. `CAST(ts AS VARCHAR)` shows every
  digit. DuckDB takes 1677-09-22 through 2262-04-11 23:47:16.854775806.

  ## A map has no Explorer dtype

  Explorer has no map dtype, and the closest shape it can write — a list of
  `{key, value}` structs — reaches Parquet without the `MAP` annotation, so
  DuckDB reads it back as `STRUCT[]` and refuses to union it with a sealed
  `MAP` column. A map column is therefore written only by the DuckDB flush
  writer — the one writer since PL-57 — which reads the spooled NDJSON
  straight into `MAP(VARCHAR, VARCHAR)`. `explorer_dtype/1` answers
  `{:error, {:unsupported_type, _}}` for it, and every Explorer-side path — the
  fixture writer, CSV and Parquet loads — refuses on
  that answer. On the read side a map arrives from `Smolquery.Engine.frame/3`
  as Explorer's list-of-struct; `Smolquery.Engine.Frame.to_rows/1` turns it
  back into a map.

  A map's values are strings. A JSON value that is not a string is written as
  its JSON text (`1`, `true`, `["a","b"]`, `{"k":"v"}`), the way DuckDB's
  `read_json` stringifies it on the passthrough path. The two encoders agree
  on scalars and short documents; they can differ on a float's exponent form
  and on the key order of a nested object, because this path re-encodes a
  decoded term and the passthrough keeps the client's bytes.

  ## A variant is stored as JSON and queried as VARIANT

  `VARIANT` is DuckDB's semi-structured type: any JSON value, with each
  value's type kept — `1` stays an integer, `["a","b"]` stays an array, an
  object nests. Query it with `attrs['host']::VARCHAR`,
  `TRY_CAST(attrs['n'] AS BIGINT)`, `variant_typeof(attrs)`, and `attrs::JSON`
  for the document back out.

  On disk it is `JSON` text, in both tiers. DuckDB's Parquet encoding of a
  VARIANT carries no Parquet logical type, and DuckLake's
  `ducklake_add_data_files` — the seal's zero-copy registration — refuses to
  map that file onto a VARIANT column (`Expected VARIANT, found type STRUCT`).
  A `JSON` column it registers. So `duckdb_type/1` says `JSON`, the writer
  reads the column as JSON with no cast, and `view_cast/1` says `VARIANT`:
  `Smolquery.QueryService.Views` projects `"attrs"::VARIANT` in every table
  view, so a query sees the variant type across the hot ∪ sealed union. The
  parse is paid per row that reaches a projection or filter naming the
  column, per query — DuckDB does not read a column no expression names.

  The reverse mapping, `JSON` to `:variant`, holds by construction: this
  schema has no JSON logical type, so a `JSON` column in a catalog smolquery
  manages is a variant and nothing else. The day DuckLake registers a variant
  file, `duckdb_type/1` flips for new tables, `view_cast/1` keeps casting
  both storages, and `Field` learns the stored type so the seal merge casts
  to what each table holds (T-394).

  The same writer story as a map applies: no Explorer dtype, DuckDB writes it.
  And a variant never leaves DuckDB as itself: Arrow has no VARIANT, so the
  query runner casts every VARIANT result column back to `JSON` before the
  result crosses (`Smolquery.QueryService.VariantResults`), and the API
  decodes those columns into JSON values — a variant reaches the client as the
  nested JSON it was inserted as.

  ## An array is a list of one scalar type

  `ARRAY<INT64>` is `{:array, :int64}`: a list whose elements are all of one
  scalar type, any of them `NULL`, the shape an OpenTelemetry histogram's
  `BucketCounts` and `ExplicitBounds` arrive in (T-489). The element is one
  of the scalar rows above; a `NUMERIC`, a map, a variant or another array
  cannot be an element. DuckDB stores it as `T[]`, which is a Parquet `LIST`
  that DuckLake registers as it is. A `COPY` reports no bounds for a list,
  only its null count, so an array never prunes and cannot cluster. It is
  written the way a map is: by DuckDB, from NDJSON, where a JSON array of
  the element's values is the only form `value_from_json/2` takes. A
  `NULL` array reads back as `NULL`; an empty one as `[]`.

  ## What a caller must know about a map, an array or a variant

  The limits, in one list; `docs/api.md` carries the same list for API callers:

    * none has stats bounds, so nothing prunes on a key, an element or a
      path filter
    * only DuckDB writes a segment holding them; Explorer's fixture writer
      refuses the schema, and a CSV or Parquet load cannot carry any of them
    * a map's values are strings — any other JSON value is stored as its text —
      and a `NULL` map reads back as `%{}`
    * an array's elements are one scalar type, and a value that is not a JSON
      array of that type is refused
    * a variant is JSON text on disk, parsed per scanned row per query; its
      casts are strict (`TRY_CAST` for a mixed key); a variant nested in a
      struct or list cannot be returned; a variant with no table behind it is
      not cast at the boundary and fails the export

  A schema also carries the table's `clustering` key — the column names writes
  sort by, smolquery's analog of ClickHouse's `ORDER BY`. It rides here because
  this is the one description of a table that already reaches every write point,
  from the catalog through the ingest cache to `Smolquery.Segments.Writer`, and
  because sorting is the only thing the key ever does. `clustering_columns/1`,
  not the raw field, is what a write point should sort by.

  `partitions` rides here for the same reason: the table's own write-partition
  count (`Smolquery.Partitions`, T-304), read from the catalog, reaching the
  ingest cache and the query planner with no extra round trip. `nil` means the
  catalog holds no count and the deployment's `write_partitions` applies.

  Milestone 1 verified that every one of these round-trips byte-identically
  through Explorer's Parquet writer, so a segment written here reads back
  through DuckDB unchanged.

  ## Usage

      {:ok, schema} =
        Smolquery.Schema.new([
          {"id", :int64, nullable: false},
          {"ts", :timestamp},
          {"amount", {:numeric, 38, 2}}
        ])

  """

  alias Smolquery.Identifier
  alias Smolquery.Schema.Field

  @enforce_keys [:fields]
  defstruct fields: nil, clustering: [], partitions: nil

  @type t :: %__MODULE__{
          fields: [Field.t()],
          clustering: [String.t()],
          partitions: pos_integer() | nil
        }

  @type logical_type ::
          :int64
          | :float64
          | :string
          | :bool
          | :timestamp
          | :timestamp_ns
          | :date
          | {:numeric, pos_integer(), non_neg_integer()}
          | {:map, :string, :string}
          | {:array, scalar_type()}
          | :variant

  @type scalar_type :: :int64 | :float64 | :string | :bool | :timestamp | :timestamp_ns | :date

  @type field_spec ::
          Field.t()
          | {String.t(), logical_type()}
          | {String.t(), logical_type(), keyword()}

  @mapping [
    {:int64, {:s, 64}, "BIGINT", "INT64"},
    {:float64, {:f, 64}, "DOUBLE", "FLOAT64"},
    {:string, :string, "VARCHAR", "STRING"},
    {:bool, :boolean, "BOOLEAN", "BOOL"},
    {:timestamp, {:naive_datetime, :microsecond}, "TIMESTAMP", "TIMESTAMP"},
    {:timestamp_ns, {:naive_datetime, :nanosecond}, "TIMESTAMP_NS", "TIMESTAMP_NS"},
    {:date, :date, "DATE", "DATE"}
  ]

  @scalar_types Enum.map(@mapping, &elem(&1, 0))
  @map_type {:map, :string, :string}
  @map_duckdb "MAP(VARCHAR, VARCHAR)"
  @map_api "MAP(STRING, STRING)"
  @timestamp_ns_text ~r/\A(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:?\d{2})?\z/
  @logical_to_explorer Map.new(@mapping, fn {logical, dtype, _duckdb, _api} ->
                         {logical, dtype}
                       end)
  @explorer_to_logical Map.new(@mapping, fn {logical, dtype, _duckdb, _api} ->
                         {dtype, logical}
                       end)
  @logical_to_duckdb @mapping
                     |> Map.new(fn {logical, _dtype, duckdb, _api} -> {logical, duckdb} end)
                     |> Map.put(:variant, "JSON")
  @duckdb_to_logical @mapping
                     |> Map.new(fn {logical, _dtype, duckdb, _api} -> {duckdb, logical} end)
                     |> Map.put("JSON", :variant)
  @logical_to_api @mapping
                  |> Map.new(fn {logical, _dtype, _duckdb, api} -> {logical, api} end)
                  |> Map.put(:variant, "VARIANT")
  @api_to_logical @mapping
                  |> Map.new(fn {logical, _dtype, _duckdb, api} -> {api, logical} end)
                  |> Map.put("VARIANT", :variant)

  @doc """
  Builds a schema from field specs — `Field` structs or `{name, type}` /
  `{name, type, opts}` tuples.

  An empty field list is an error: a table with no columns cannot be written
  to or read from, so it is never what the caller meant.
  """
  @spec new([field_spec()]) :: {:ok, t()} | {:error, term()}
  def new([]), do: {:error, :empty_schema}

  def new(specs) when is_list(specs) do
    with {:ok, fields} <- build_fields(specs) do
      case duplicate_names(fields) do
        [] -> {:ok, %__MODULE__{fields: fields}}
        duplicates -> {:error, {:duplicate_columns, duplicates}}
      end
    end
  end

  @doc """
  Same as `new/1` but raises on an invalid schema.
  """
  @spec new!([field_spec()]) :: t()
  def new!(specs) do
    case new(specs) do
      {:ok, schema} -> schema
      {:error, reason} -> raise ArgumentError, "invalid schema: #{inspect(reason)}"
    end
  end

  @doc """
  The schema's column names, in order.
  """
  @spec names(t()) :: [String.t()]
  def names(%__MODULE__{fields: fields}), do: Enum.map(fields, & &1.name)

  @doc """
  Whether two schemas declare the same columns — names, types, nullability,
  and a materialized expression as written, in order — ignoring the identity
  the catalog assigns.

  This is the comparison a client can make. A schema read back from the
  catalog carries each column's `id` and `since`; a schema a client sent never
  does, and a client that re-creates a table with the same field list has
  asked for the same table, ids notwithstanding.
  """
  @spec same_columns?(t(), t()) :: boolean()
  def same_columns?(%__MODULE__{fields: left}, %__MODULE__{fields: right}),
    do: Enum.map(left, &declaration/1) == Enum.map(right, &declaration/1)

  defp declaration(%Field{name: name, type: type, nullable: nullable} = field),
    do: {name, type, nullable, expression(field)}

  defp expression(%Field{materialized: nil}), do: nil
  defp expression(%Field{materialized: %{expression: expression}}), do: expression

  @doc """
  The columns a client supplies values for — every column that is not
  materialized (`Smolquery.Schema.Materialized`). What the write path reads
  from a body, and what an insert may carry.
  """
  @spec regular_fields(t()) :: [Field.t()]
  def regular_fields(%__MODULE__{fields: fields}), do: Enum.reject(fields, &materialized?/1)

  @doc """
  The columns computed from the row, in schema order.
  """
  @spec materialized_fields(t()) :: [Field.t()]
  def materialized_fields(%__MODULE__{fields: fields}), do: Enum.filter(fields, &materialized?/1)

  @doc """
  Whether `field` is computed rather than supplied.
  """
  @spec materialized?(Field.t()) :: boolean()
  def materialized?(%Field{materialized: nil}), do: false
  def materialized?(%Field{}), do: true

  @doc """
  The columns a writer's schema names under an id the catalog no longer gives
  that name — a schema read before a `DROP` and `ADD` of the same name
  (PL-62, T-439). A file stamped with such an id would be read as the old
  column: `NULL` under the new one, projected away at the seal. A name only
  one side has, or one either side has no id for, is not stale: an added or
  dropped column converges as documented; only a re-used name loses data.
  """
  @spec stale_ids(t(), t()) :: [String.t()]
  def stale_ids(%__MODULE__{fields: written}, %__MODULE__{fields: current}) do
    ids = Map.new(current, &{&1.name, &1.id})

    for %Field{name: name, id: id} <- written,
        is_integer(id),
        current_id = Map.get(ids, name),
        is_integer(current_id),
        current_id != id,
        do: name
  end

  @doc """
  Every column's id by name, or `nil` when any column has none.

  All or nothing, because a file is stamped with ids for every column or for
  none: a Parquet file whose ids cover half its columns is one nobody can
  project by id, and the writer would rather leave the file unstamped —
  readable by name, as every file was before PL-62 — than stamp it wrong.
  """
  @spec field_ids(t()) :: %{String.t() => pos_integer()} | nil
  def field_ids(%__MODULE__{fields: fields}) do
    if Enum.all?(fields, &is_integer(&1.id)),
      do: Map.new(fields, &{&1.name, &1.id}),
      else: nil
  end

  @doc """
  The `FIELD_IDS` struct literal a Parquet `COPY` stamps the columns with, or
  `nil` when `field_ids/1` has none to stamp.

  A stamped id is the column's identity inside the file — what DuckDB's
  `parquet_schema()` reads back as `field_id` — so a reader that knows the
  catalog's ids can tell a column apart from a later one that took its name
  (PL-62). DuckLake ignores the stamp when it registers a file, mapping by
  name; the stamp is for smolquery's own projections.
  """
  @spec parquet_field_ids(t()) :: String.t() | nil
  def parquet_field_ids(%__MODULE__{} = schema) do
    case field_ids(schema) do
      nil ->
        nil

      ids ->
        "{" <>
          Enum.map_join(ids, ", ", fn {name, id} -> "#{Identifier.sql_string(name)}: #{id}" end) <>
          "}"
    end
  end

  @doc """
  The clustering key's columns that this schema actually declares, in the key's
  own order — what a write point sorts by.

  Not the same list as the `:clustering` field, and the difference is the point.
  The field is what an operator asked for, which is what the API reports back.
  This is what is safe to sort on, and the two can disagree: the key is catalog
  metadata living beside the table rather than inside it, so dropping a table
  and recreating it without a column leaves a key still naming that column.

  Sorting on the columns that remain is the only answer that keeps data moving.
  Erroring instead would fail identically on every retry, so a seal would never
  retire and the table's tail would stay in the hot tier for good — and a key is
  a pruning optimization, never a correctness property, so degrading it is free.
  """
  @spec clustering_columns(t()) :: [String.t()]
  def clustering_columns(%__MODULE__{clustering: []}), do: []

  def clustering_columns(%__MODULE__{clustering: clustering} = schema) do
    names = MapSet.new(names(schema))

    Enum.filter(clustering, &MapSet.member?(names, &1))
  end

  @doc """
  The field named `name`, if the schema has one.
  """
  @spec field(t(), String.t()) :: {:ok, Field.t()} | :error
  def field(%__MODULE__{fields: fields}, name) do
    case Enum.find(fields, &(&1.name == name)) do
      nil -> :error
      field -> {:ok, field}
    end
  end

  @doc """
  The schema with `field` appended, the way `ALTER TABLE ... ADD COLUMN`
  appends it: last, so every existing column keeps its position.
  """
  @spec add_field(t(), Field.t()) :: {:ok, t()} | {:error, {:duplicate_columns, [String.t()]}}
  def add_field(%__MODULE__{fields: fields} = schema, %Field{} = field) do
    if field.name in names(schema),
      do: {:error, {:duplicate_columns, [field.name]}},
      else: {:ok, %{schema | fields: fields ++ [field]}}
  end

  @doc """
  The schema without the column named `name`.

  Three drops are refused here because no caller could want them: the last
  column, since a table with no columns is not a table (`new/1` refuses the
  same shape); a clustering column, since the key would then name a column
  the table does not have — `clustering_columns/1` tolerates that state when
  it finds it, and this is the seam that stops it from being created; and a
  column another column is materialized from (`Smolquery.Schema.Materialized`),
  since the expression would then read a column that is gone — drop the
  materialized column first.
  """
  @spec drop_field(t(), String.t()) :: {:ok, t()} | {:error, term()}
  def drop_field(%__MODULE__{fields: fields, clustering: clustering} = schema, name) do
    cond do
      name not in names(schema) -> {:error, {:unknown_column, name}}
      match?([_only], fields) -> {:error, :last_column}
      name in clustering -> {:error, {:clustering_column, name}}
      true -> drop_unless_source(schema, name)
    end
  end

  defp drop_unless_source(%__MODULE__{fields: fields} = schema, name) do
    {:ok, %Field{id: id}} = field(schema, name)

    schema
    |> materialized_fields()
    |> Enum.find(fn %Field{materialized: %{sources: sources}} ->
      id in sources or name in sources
    end)
    |> case do
      nil -> {:ok, %{schema | fields: Enum.reject(fields, &(&1.name == name))}}
      %Field{name: dependent} -> {:error, {:materialized_source, name, dependent}}
    end
  end

  @doc """
  Returns `type` when it is a supported logical type.
  """
  @spec validate_type(term()) :: {:ok, logical_type()} | {:error, {:unsupported_type, term()}}
  def validate_type(type) when type in @scalar_types, do: {:ok, type}

  def validate_type({:numeric, precision, scale} = type)
      when is_integer(precision) and is_integer(scale) and
             precision > 0 and precision <= 38 and scale >= 0 and scale <= precision do
    {:ok, type}
  end

  def validate_type(@map_type), do: {:ok, @map_type}
  def validate_type({:array, element} = type) when element in @scalar_types, do: {:ok, type}
  def validate_type(:variant), do: {:ok, :variant}

  def validate_type(type), do: {:error, {:unsupported_type, type}}

  @doc """
  The Explorer dtype for a logical type.

  A map, an array and a variant have none — see "A map has no Explorer
  dtype" above — so this answers `{:error, {:unsupported_type, _}}` for
  them, which is what the Explorer-side paths fall back on.
  """
  @spec explorer_dtype(logical_type()) :: {:ok, term()} | {:error, {:unsupported_type, term()}}
  def explorer_dtype({:numeric, precision, scale}), do: {:ok, {:decimal, precision, scale}}

  def explorer_dtype(type) do
    case Map.fetch(@logical_to_explorer, type) do
      {:ok, dtype} -> {:ok, dtype}
      :error -> {:error, {:unsupported_type, type}}
    end
  end

  @doc """
  The logical type for an Explorer dtype.
  """
  @spec logical_from_explorer(term()) ::
          {:ok, logical_type()} | {:error, {:unsupported_type, term()}}
  def logical_from_explorer({:decimal, precision, scale}), do: {:ok, {:numeric, precision, scale}}

  def logical_from_explorer(dtype) do
    case Map.fetch(@explorer_to_logical, dtype) do
      {:ok, type} -> {:ok, type}
      :error -> {:error, {:unsupported_type, dtype}}
    end
  end

  @doc """
  The DuckDB type name for a logical type.
  """
  @spec duckdb_type(logical_type()) :: {:ok, String.t()} | {:error, {:unsupported_type, term()}}
  def duckdb_type({:numeric, precision, scale}), do: {:ok, "DECIMAL(#{precision},#{scale})"}
  def duckdb_type(@map_type), do: {:ok, @map_duckdb}

  def duckdb_type({:array, element}) do
    with {:ok, name} <- duckdb_type(element), do: {:ok, name <> "[]"}
  end

  def duckdb_type(type) do
    case Map.fetch(@logical_to_duckdb, type) do
      {:ok, name} -> {:ok, name}
      :error -> {:error, {:unsupported_type, type}}
    end
  end

  @doc """
  The DuckDB type a table view casts the column to, or `:none` when a query
  sees the stored type as it is.

  `VARIANT` for a variant, whatever a given table stores it as — `JSON`
  today, and `VARIANT` once DuckLake registers a variant file (T-394). A table
  created before that flip keeps its `JSON` column, so the rule is on the
  logical type, not on what `duckdb_type/1` says now: old and new tables then
  read alike, and a `VARIANT` to `VARIANT` cast costs nothing.
  `Smolquery.QueryService.Views` renders the cast.
  """
  @spec view_cast(logical_type()) :: {:cast, String.t()} | :none
  def view_cast(:variant), do: {:cast, "VARIANT"}
  def view_cast(_type), do: :none

  @doc """
  The DuckDB type a query sees a column of `type` as: the `view_cast/1` where
  there is one, the stored type otherwise.
  """
  @spec queried_type(logical_type()) :: {:ok, String.t()} | {:error, term()}
  def queried_type(type) do
    case view_cast(type) do
      {:cast, queried} -> {:ok, queried}
      :none -> duckdb_type(type)
    end
  end

  @doc """
  The logical type for a DuckDB type name, as `information_schema` reports it.
  """
  @spec logical_from_duckdb(String.t()) ::
          {:ok, logical_type()} | {:error, {:unsupported_type, term()}}
  def logical_from_duckdb(name) when is_binary(name) do
    case Map.fetch(@duckdb_to_logical, String.upcase(name)) do
      {:ok, type} -> {:ok, type}
      :error -> compound_from_duckdb(name)
    end
  end

  @doc """
  The API name for a logical type — what table-schema JSON says.
  """
  @spec api_type(logical_type()) :: {:ok, String.t()} | {:error, {:unsupported_type, term()}}
  def api_type({:numeric, precision, scale}), do: {:ok, "NUMERIC(#{precision},#{scale})"}
  def api_type(@map_type), do: {:ok, @map_api}

  def api_type({:array, element}) do
    with {:ok, name} <- api_type(element), do: {:ok, "ARRAY<#{name}>"}
  end

  def api_type(type) do
    case Map.fetch(@logical_to_api, type) do
      {:ok, name} -> {:ok, name}
      :error -> {:error, {:unsupported_type, type}}
    end
  end

  @doc """
  The logical type for an API name, case-insensitively.
  """
  @spec type_from_api(term()) :: {:ok, logical_type()} | {:error, {:unsupported_type, term()}}
  def type_from_api(name) when is_binary(name) do
    case Map.fetch(@api_to_logical, String.upcase(name)) do
      {:ok, type} -> {:ok, type}
      :error -> compound_from_api(name)
    end
  end

  def type_from_api(name), do: {:error, {:unsupported_type, name}}

  @doc """
  The Elixir term a JSON-decoded value becomes for a logical type — what a
  streaming insert's rows pass through on the way to the segment writer.

  One table, like the type names:

  | logical | accepted JSON | becomes |
  |---|---|---|
  | `:int64` | integer, or a string of digits (JS clients lose precision past 2^53) | integer |
  | `:float64` | number, or a string that parses as one | float |
  | `:string` | string; valid UTF-8, since the flush re-encodes it as JSON | binary |
  | `:bool` | boolean | boolean |
  | `:timestamp` | ISO 8601 string; an offset is converted to UTC | `NaiveDateTime` |
  | `:timestamp_ns` | ISO 8601 string, up to nine fractional digits; an offset is converted to UTC | the normalized string, `YYYY-MM-DD HH:MM:SS.fffffffff` |
  | `:date` | ISO 8601 string | `Date` |
  | `{:numeric, p, s}` | string (preferred — floats round), integer, or number | `Decimal` |
  | `{:map, :string, :string}` | object; a non-string value becomes its JSON text | map of binaries |
  | `{:array, element}` | array; each element as the element type takes it, or `null` | list |
  | `:variant` | any JSON value | the decoded term, unchanged |

  A map takes an object and nothing else — the passthrough path's `read_json`
  refuses an array or a scalar, and this path must agree with it. A map value
  that is `null` stays `nil`; a key must be a string, which JSON guarantees.

  `nil` passes through for every type; whether a column may be null is the
  validator's question, not a value question. A value already in its native
  Elixir representation (`NaiveDateTime`, `Date`, `Decimal`) also passes
  through — batch loads parse files into natives before taking the same
  validation path streaming inserts do.
  """
  @spec value_from_json(logical_type(), term()) ::
          {:ok, term()} | {:error, {:invalid_value, logical_type(), term()}}
  def value_from_json(_type, nil), do: {:ok, nil}

  def value_from_json(:int64, value) when is_integer(value), do: {:ok, value}

  def value_from_json(:int64, value) when is_binary(value) do
    case Integer.parse(value) do
      {integer, ""} -> {:ok, integer}
      _partial_or_error -> invalid(:int64, value)
    end
  end

  def value_from_json(:float64, value) when is_float(value), do: {:ok, value}
  def value_from_json(:float64, value) when is_integer(value), do: {:ok, value * 1.0}

  def value_from_json(:float64, value) when is_binary(value) do
    case Float.parse(value) do
      {float, ""} -> {:ok, float}
      _partial_or_error -> invalid(:float64, value)
    end
  end

  def value_from_json(:string, value) when is_binary(value) do
    if String.valid?(value), do: {:ok, value}, else: invalid(:string, value)
  end

  def value_from_json(:bool, value) when is_boolean(value), do: {:ok, value}

  def value_from_json(:timestamp, %NaiveDateTime{} = value), do: {:ok, value}

  def value_from_json(:timestamp, value) when is_binary(value) do
    case DateTime.from_iso8601(value) do
      {:ok, datetime, _offset} ->
        {:ok, DateTime.to_naive(DateTime.shift_zone!(datetime, "Etc/UTC"))}

      {:error, :missing_offset} ->
        case NaiveDateTime.from_iso8601(value) do
          {:ok, naive} -> {:ok, naive}
          {:error, _reason} -> invalid(:timestamp, value)
        end

      {:error, _reason} ->
        invalid(:timestamp, value)
    end
  end

  def value_from_json(:timestamp_ns, %NaiveDateTime{} = value),
    do: {:ok, NaiveDateTime.to_string(value)}

  def value_from_json(:timestamp_ns, value) when is_binary(value) do
    case Regex.run(@timestamp_ns_text, value, capture: :all_but_first) do
      [date, time | rest] -> timestamp_ns_text(value, date, time, rest)
      nil -> invalid(:timestamp_ns, value)
    end
  end

  def value_from_json(:date, %Date{} = value), do: {:ok, value}

  def value_from_json(:date, value) when is_binary(value) do
    case Date.from_iso8601(value) do
      {:ok, date} -> {:ok, date}
      {:error, _reason} -> invalid(:date, value)
    end
  end

  def value_from_json({:numeric, _p, _s}, %Decimal{} = value), do: {:ok, value}

  def value_from_json({:numeric, _p, _s} = type, value) when is_binary(value) do
    case Decimal.parse(value) do
      {decimal, ""} -> {:ok, decimal}
      _partial_or_error -> invalid(type, value)
    end
  end

  def value_from_json({:numeric, _p, _s}, value) when is_integer(value),
    do: {:ok, Decimal.new(value)}

  def value_from_json({:numeric, _p, _s}, value) when is_float(value),
    do: {:ok, Decimal.from_float(value)}

  def value_from_json(@map_type, value) when is_map(value) and not is_struct(value) do
    if Enum.all?(value, fn {key, _value} -> is_binary(key) end),
      do: {:ok, Map.new(value, fn {key, entry} -> {key, map_value_text(entry)} end)},
      else: invalid(@map_type, value)
  end

  def value_from_json({:array, element} = type, value) when is_list(value) do
    case map_fields(value, &value_from_json(element, &1)) do
      {:ok, elements} -> {:ok, elements}
      {:error, _reason} -> invalid(type, value)
    end
  end

  def value_from_json(:variant, value) when not is_struct(value), do: {:ok, value}

  def value_from_json(type, value), do: invalid(type, value)

  defp map_value_text(nil), do: nil
  defp map_value_text(value) when is_binary(value), do: value
  defp map_value_text(value), do: JSON.encode!(value)

  defp invalid(type, value), do: {:error, {:invalid_value, type, value}}

  defp timestamp_ns_text(value, date, time, rest) do
    fraction = Enum.at(rest, 0, "")

    case utc_seconds(date, time, Enum.at(rest, 1, "")) do
      {:ok, utc} -> {:ok, NaiveDateTime.to_string(utc) <> fraction_suffix(fraction)}
      {:error, _reason} -> invalid(:timestamp_ns, value)
    end
  end

  defp utc_seconds(date, time, zone) when zone in ["", "Z"],
    do: NaiveDateTime.from_iso8601("#{date}T#{time}")

  defp utc_seconds(date, time, zone) do
    with {:ok, datetime, _offset} <- DateTime.from_iso8601("#{date}T#{time}#{zone}") do
      {:ok, DateTime.to_naive(DateTime.shift_zone!(datetime, "Etc/UTC"))}
    end
  end

  defp fraction_suffix(""), do: ""
  defp fraction_suffix(digits), do: "." <> digits

  @doc """
  The `column_name dtype` pairs Explorer needs to build a DataFrame.
  """
  @spec explorer_dtypes(t()) :: {:ok, [{String.t(), term()}]} | {:error, term()}
  def explorer_dtypes(%__MODULE__{fields: fields}) do
    map_fields(fields, fn field ->
      with {:ok, dtype} <- explorer_dtype(field.type), do: {:ok, {field.name, dtype}}
    end)
  end

  @doc """
  The first field Explorer cannot write, if any.
  """
  @spec explorer_unwritable(t()) :: {:ok, Field.t()} | :none
  def explorer_unwritable(%__MODULE__{fields: fields}) do
    case Enum.find(fields, &match?({:error, _no_dtype}, explorer_dtype(&1.type))) do
      nil -> :none
      field -> {:ok, field}
    end
  end

  @doc """
  Whether a column of this type can serve in a clustering key.

  A map, an array or a variant sorts, but no stats bound it, so the pruner
  could never use the key — the sort would be a tax with no return. Refused
  up front.
  """
  @spec clustering_type?(logical_type()) :: boolean()
  def clustering_type?(@map_type), do: false
  def clustering_type?({:array, _element}), do: false
  def clustering_type?(:variant), do: false
  def clustering_type?(_type), do: true

  @doc """
  The column definitions for a `CREATE TABLE` statement, quoted and ordered.
  """
  @spec column_definitions(t()) :: {:ok, String.t()} | {:error, term()}
  def column_definitions(%__MODULE__{fields: fields}) do
    with {:ok, definitions} <- map_fields(fields, &column_definition/1) do
      {:ok, Enum.join(definitions, ", ")}
    end
  end

  @doc """
  One column's definition — name, DuckDB type, and nullability — as
  `CREATE TABLE` and `ALTER TABLE ... ADD COLUMN` both spell it.
  """
  @spec column_definition(Field.t()) :: {:ok, String.t()} | {:error, term()}
  def column_definition(%Field{} = field) do
    with {:ok, type} <- duckdb_type(field.type) do
      null = if field.nullable or materialized?(field), do: "", else: " NOT NULL"
      {:ok, "#{Identifier.quote_name!(field.name)} #{type}#{null}"}
    end
  end

  @doc """
  The `SELECT` that writes this schema from `from`, a relation already
  carrying its regular columns under their own names: every column in schema
  order, a regular one by name and a materialized one recomputed from its
  expression (`Smolquery.Schema.Materialized`, PL-61 L5).

  Every writer renders through it — the buffer's `COPY` over a spooled body,
  the sealer's and the compactor's `COPY` over their projected inputs — so a
  materialized value is `expr(row)` wherever a file is written, and a row
  that predates its column carries the value after its first rewrite. The
  expression is wrapped in `TRY`: a row the expression cannot take stores
  `NULL`, never fails the file. A definition the catalog has not
  canonicalised evaluates as written.

  The expression reads the row as a query does (`queried/2`), so
  `attrs['host']::VARCHAR` over a variant stores the scalar a query answers,
  not the JSON text of it (T-508). The stored column still reaches the file
  untouched: it rides beside the queried one under a name no identifier can
  take, and is written back under its own.
  """
  @spec computed_select(t(), String.t(), :stored | :inserted) :: String.t()
  def computed_select(%__MODULE__{fields: fields} = schema, from, rows \\ :stored) do
    retyped = retyped_fields(schema)
    stored = Enum.map(retyped, & &1.name)

    columns =
      Enum.map_join(fields, ", ", fn %Field{} = field ->
        name = Identifier.quote_name!(field.name)

        cond do
          field.materialized != nil ->
            "#{computed_expression(field, rows)} AS #{name}"

          field.name in stored ->
            "#{stored_name(field)} AS #{name}"

          true ->
            name
        end
      end)

    beside = Enum.map_join(retyped, &", #{Identifier.quote_name!(&1.name)} AS #{stored_name(&1)}")

    "SELECT #{columns} FROM #{replaced(from, retyped, beside)}"
  end

  @doc """
  A materialized column's value, as every evaluation renders it: the
  expression cast to the column's type under `TRY`, so a row it cannot take
  gives `NULL` rather than failing the file.

  A column declared `nullable: false` never holds `NULL`, and what happens
  where the expression gives nothing depends on which rows are being
  written (T-515, T-516):

    * `:inserted`, the buffer's write of rows a client just sent: DuckDB's
      `error/1` is raised, the `COPY` fails, and the buffer's salvage hands
      the row back to its caller as refused — what a regular
      `nullable: false` column with no value gets.
    * `:stored`, a seal, a compaction, or the view's fill: the type's
      default (`default_literal/1`), ClickHouse's value for a column that
      is not `Nullable`. Those rows are already in the table — written
      before the column existed — so there is no insert to refuse, and a
      rewrite that raised would wedge the table's sealing for good.
  """
  @spec computed_expression(Field.t(), :stored | :inserted) :: String.t()
  def computed_expression(%Field{materialized: %{}} = field, rows \\ :stored) do
    tried = tried_expression(field)

    with false <- field.nullable,
         {:ok, default} <- default_literal(field.type) do
      case rows do
        :stored ->
          "coalesce(#{tried}, #{default})"

        :inserted ->
          "coalesce(#{tried}, error(#{Identifier.sql_string(no_value_message(field))}))"
      end
    else
      _nullable_or_no_default -> tried
    end
  end

  @doc """
  A materialized column's expression cast to its type under `TRY`: `NULL`
  where it gives nothing. What `computed_expression/2` wraps, and what a
  check for the rows an insert must refuse counts
  (`Smolquery.Segments.Writer.ndjson_problem/3`).
  """
  @spec tried_expression(Field.t()) :: String.t()
  def tried_expression(%Field{materialized: %{} = definition} = field) do
    {:ok, type} = duckdb_type(field.type)

    "TRY(CAST((#{definition.canonical || definition.expression}) AS #{type}))"
  end

  @doc """
  What an insert is told when a `nullable: false` materialized column would
  have no value for one of its rows.
  """
  @spec no_value_message(Field.t()) :: String.t()
  def no_value_message(%Field{name: name}),
    do: "column #{name} is NOT NULL and its expression gave no value for the row"

  @doc """
  The materialized columns declared `nullable: false`: the ones an insert
  must have a value for.
  """
  @spec required_materialized(t()) :: [Field.t()]
  def required_materialized(%__MODULE__{} = schema),
    do: schema |> materialized_fields() |> Enum.reject(& &1.nullable)

  @doc """
  The value a non-nullable materialized column holds where its expression
  gives nothing, as a DuckDB literal: zero, the empty string, `false`, the
  epoch. A map or a variant has none.
  """
  @spec default_literal(logical_type()) :: {:ok, String.t()} | :error
  def default_literal(:int64), do: {:ok, "CAST(0 AS BIGINT)"}
  def default_literal(:float64), do: {:ok, "CAST(0 AS DOUBLE)"}
  def default_literal(:string), do: {:ok, "''"}
  def default_literal(:bool), do: {:ok, "false"}
  def default_literal(:timestamp), do: {:ok, "TIMESTAMP '1970-01-01 00:00:00'"}
  def default_literal(:timestamp_ns), do: {:ok, "TIMESTAMP_NS '1970-01-01 00:00:00'"}
  def default_literal(:date), do: {:ok, "DATE '1970-01-01'"}

  def default_literal({:numeric, precision, scale}),
    do: {:ok, "CAST(0 AS DECIMAL(#{precision},#{scale}))"}

  def default_literal({:array, _element} = type) do
    with {:ok, duckdb} <- duckdb_type(type), do: {:ok, "CAST([] AS #{duckdb})"}
  end

  def default_literal(_type), do: :error

  @doc """
  `from` as a query sees it: every column of `retyped/1` cast to the type it
  is queried as, the rest as they are. It is the relation a materialized
  expression is evaluated over, on the write path (`computed_select/2`) and
  in a view that fills the column for a file that predates it
  (`Smolquery.QueryService.Views`), so the two agree with each other and
  with the same expression in a query.
  """
  @spec queried(t(), String.t()) :: String.t()
  def queried(%__MODULE__{} = schema, from), do: replaced(from, retyped_fields(schema), "")

  @doc """
  The columns `queried/2` casts, by name: a regular column with a
  `view_cast/1` that some materialized expression reads
  (`Smolquery.Schema.Materialized` `sources`). A definition the catalog has
  not validated names no sources, and is taken to read them all. A table
  whose expressions read no such column has none, and its writes and views
  render as they would without the cast.
  """
  @spec retyped(t()) :: [String.t()]
  def retyped(%__MODULE__{} = schema), do: schema |> retyped_fields() |> Enum.map(& &1.name)

  defp retyped_fields(%__MODULE__{fields: fields} = schema) do
    definitions = schema |> materialized_fields() |> Enum.map(& &1.materialized)

    for %Field{materialized: nil} = field <- fields,
        view_cast(field.type) != :none,
        Enum.any?(definitions, &reads?(&1, field)),
        do: field
  end

  defp reads?(%{sources: []}, _field), do: true

  defp reads?(%{sources: sources}, %Field{id: id, name: name}),
    do: id in sources or name in sources

  defp replaced(from, [], _beside), do: from

  defp replaced(from, retyped, beside) do
    casts =
      Enum.map_join(retyped, ", ", fn %Field{name: name, type: type} ->
        {:cast, queried} = view_cast(type)
        "#{Identifier.quote_name!(name)}::#{queried} AS #{Identifier.quote_name!(name)}"
      end)

    "(SELECT * REPLACE (#{casts})#{beside} FROM #{from})"
  end

  defp stored_name(%Field{name: name}), do: ~s|"stored:#{name}"|

  @doc """
  The `SELECT` list that projects a relation carrying `columns` onto this schema.

  Every declared column appears, in the schema's own order and cast to the type
  the schema declares; a declared column `columns` does not carry becomes a typed
  `NULL`. A column not declared here is dropped, so callers that must not lose one
  check `names/1` first.

  This is what lets a writer produce a file matching a schema it does not control
  — the merge projects a claim's inputs onto the catalog's declared columns, so a
  claim whose micro-segments all predate an added column still seals to a file
  the catalog accepts.
  """
  @spec projection(t(), [String.t()]) :: {:ok, String.t()} | {:error, term()}
  def projection(%__MODULE__{fields: fields}, columns) do
    available = MapSet.new(columns)

    with {:ok, expressions} <- map_fields(fields, &projected_column(&1, available)) do
      {:ok, Enum.join(expressions, ", ")}
    end
  end

  defp projected_column(%Field{} = field, available) do
    with {:ok, type} <- duckdb_type(field.type) do
      name = Identifier.quote_name!(field.name)
      source = if MapSet.member?(available, field.name), do: name, else: "NULL"

      {:ok, "CAST(#{source} AS #{type}) AS #{name}"}
    end
  end

  @doc """
  `projection/2` for a file that carries no column ids and was registered at
  `snapshot` (PL-62).

  Such a file can only hold columns that existed when it was registered. A
  declared column that began after `snapshot` (`Field.since`) is therefore a
  typed `NULL` whatever the file names its columns — a column of that name in
  the file is a dropped column that had the name before, and reading it as the
  new one is exactly the leak ids exist to close. A column with no `since`, from
  a catalog that assigns none, is matched by name as `projection/2` would.
  """
  @spec projection_as_of(t(), [String.t()], non_neg_integer()) ::
          {:ok, String.t()} | {:error, term()}
  def projection_as_of(%__MODULE__{fields: fields}, columns, snapshot)
      when is_integer(snapshot) do
    available = MapSet.new(columns)

    with {:ok, expressions} <- map_fields(fields, &projected_as_of(&1, available, snapshot)) do
      {:ok, Enum.join(expressions, ", ")}
    end
  end

  defp projected_as_of(%Field{since: since} = field, _available, snapshot)
       when is_integer(since) and since > snapshot,
       do: projected_column(field, MapSet.new())

  defp projected_as_of(%Field{} = field, available, _snapshot),
    do: projected_column(field, available)

  @doc """
  The `SELECT` list that projects a relation whose columns were written under
  `field_ids` — the file's column names to the ids they carried — onto this
  schema, matching by id (PL-62).

  Every declared column appears, in the schema's own order and cast to its
  declared type. A declared column is sourced from the input column that
  carries its id, *whatever that column is named in the input*; a declared
  column whose id no input column carries becomes a typed `NULL` — including
  when the input has a column of the same name under a different id, because
  that is a dropped column's data and the reason ids exist. An input column
  whose id nothing declares is dropped. A declared column with no id of its
  own — a schema from a catalog that assigns none — falls back to its name.
  """
  @spec projection_by_id(t(), %{String.t() => pos_integer()}) ::
          {:ok, String.t()} | {:error, term()}
  def projection_by_id(%__MODULE__{fields: fields}, field_ids) when is_map(field_ids) do
    by_id = Map.new(field_ids, fn {name, id} -> {id, name} end)

    with {:ok, expressions} <- map_fields(fields, &projected_by_id(&1, by_id, field_ids)) do
      {:ok, Enum.join(expressions, ", ")}
    end
  end

  defp projected_by_id(%Field{} = field, by_id, field_ids) do
    with {:ok, type} <- duckdb_type(field.type) do
      source =
        case source_for(field, by_id, field_ids) do
          nil -> "NULL"
          input -> Identifier.quote_name!(input)
        end

      {:ok, "CAST(#{source} AS #{type}) AS #{Identifier.quote_name!(field.name)}"}
    end
  end

  defp source_for(%Field{id: nil, name: name}, _by_id, field_ids),
    do: if(Map.has_key?(field_ids, name), do: name, else: nil)

  defp source_for(%Field{id: id}, by_id, _field_ids), do: Map.get(by_id, id)

  defp build_fields(specs) do
    map_fields(specs, fn
      %Field{} = field -> {:ok, field}
      {name, type} -> Field.new(name, type)
      {name, type, opts} -> Field.new(name, type, opts)
      other -> {:error, {:invalid_field_spec, other}}
    end)
  end

  defp map_fields(specs, fun) do
    Enum.reduce_while(specs, {:ok, []}, fn spec, {:ok, acc} ->
      case fun.(spec) do
        {:ok, value} -> {:cont, {:ok, [value | acc]}}
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
    |> case do
      {:ok, values} -> {:ok, Enum.reverse(values)}
      {:error, reason} -> {:error, reason}
    end
  end

  defp duplicate_names(fields) do
    fields
    |> Enum.frequencies_by(& &1.name)
    |> Enum.filter(fn {_name, count} -> count > 1 end)
    |> Enum.map(fn {name, _count} -> name end)
  end

  defp compound_from_api(name) do
    name = String.trim(name)

    cond do
      Regex.match?(~r/^MAP\(\s*STRING\s*,\s*STRING\s*\)$/i, name) ->
        {:ok, @map_type}

      match = Regex.run(~r/^NUMERIC\((\d+),\s*(\d+)\)$/i, name) ->
        [_match, precision, scale] = match
        validate_type({:numeric, String.to_integer(precision), String.to_integer(scale)})

      match = Regex.run(~r/^ARRAY\s*<\s*([A-Z0-9_]+)\s*>$/i, name) ->
        [_match, element] = match
        array_of(Map.fetch(@api_to_logical, String.upcase(element)), name)

      true ->
        {:error, {:unsupported_type, name}}
    end
  end

  defp array_of({:ok, element}, _name), do: validate_type({:array, element})
  defp array_of(:error, name), do: {:error, {:unsupported_type, name}}

  defp compound_from_duckdb(name) do
    name = String.trim(name)

    cond do
      Regex.match?(~r/^MAP\(\s*VARCHAR\s*,\s*VARCHAR\s*\)$/i, name) ->
        {:ok, @map_type}

      match = Regex.run(~r/^DECIMAL\((\d+),\s*(\d+)\)$/i, name) ->
        [_match, precision, scale] = match
        validate_type({:numeric, String.to_integer(precision), String.to_integer(scale)})

      match = Regex.run(~r/^([A-Z0-9_]+)\[\]$/i, name) ->
        [_match, element] = match
        array_of(Map.fetch(@duckdb_to_logical, String.upcase(element)), name)

      true ->
        {:error, {:unsupported_type, name}}
    end
  end
end
