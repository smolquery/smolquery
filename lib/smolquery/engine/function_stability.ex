defmodule Smolquery.Engine.FunctionStability do
  @moduledoc """
  How still a function's answers hold, as a SQL expression over a row of
  `duckdb_functions()`.

  DuckDB 2.0.1 reports every overload that reads the session's `TimeZone` as
  `CONSISTENT_WITHIN_QUERY`, where 2.0.0 reported `CONSISTENT`:
  `TIMESTAMPTZ + INTERVAL`, `date_trunc` over a `TIMESTAMPTZ`, `timezone`.
  The readers of the catalog here ask about a function by name, so one such
  overload made `+`, `-` and `date_trunc` look as if they read the clock.

  Every session is in UTC (`Smolquery.Engine.Connection`), and a query cannot
  change that, so the zone is not something that moves between two
  statements. `sql/0` answers `CONSISTENT` for an overload that only the zone
  moves: one that takes a time-zoned argument, and `timezone` and
  `make_timestamptz`, which make one. Any other overload keeps the stability
  DuckDB reports.

  `age` is the exception among those that take a time-zoned argument: with
  one argument it reads the clock, so it keeps what DuckDB reports.
  """

  @zoned ["TIMESTAMP WITH TIME ZONE", "TIMESTAMPTZ_NS", "TIME WITH TIME ZONE"]
  @zone_makers ["timezone", "make_timestamptz"]
  @clock_readers ["age"]

  @doc """
  A scalar SQL expression over a row of `duckdb_functions()`: its stability,
  with an overload that only the session's time zone moves as `CONSISTENT`.
  `NULL` where DuckDB reports none, as for a macro.
  """
  @spec sql() :: String.t()
  def sql do
    "(CASE WHEN stability = 'CONSISTENT_WITHIN_QUERY' AND (#{moved_by_zone()}) " <>
      "THEN 'CONSISTENT' ELSE stability END)"
  end

  defp moved_by_zone do
    "lower(function_name) IN (#{quoted(@zone_makers)}) OR " <>
      "(list_has_any(parameter_types, [#{quoted(@zoned)}]) " <>
      "AND lower(function_name) NOT IN (#{quoted(@clock_readers)}))"
  end

  defp quoted(names), do: Enum.map_join(names, ", ", &Smolquery.Identifier.sql_string/1)
end
