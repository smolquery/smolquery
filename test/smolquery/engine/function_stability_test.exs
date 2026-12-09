defmodule Smolquery.Engine.FunctionStabilityTest do
  use ExUnit.Case, async: true

  alias Smolquery.Engine
  alias Smolquery.Engine.FunctionStability

  @engine __MODULE__.Engine

  setup_all do
    start_supervised!({Engine, name: @engine, extensions: []})

    :ok
  end

  defp stabilities(name) do
    sql =
      "SELECT DISTINCT #{FunctionStability.sql()} AS s FROM duckdb_functions() " <>
        "WHERE function_name = $1 ORDER BY s"

    {:ok, result} = Engine.query(@engine, sql, [name])

    List.flatten(result.rows)
  end

  describe "sql/0" do
    test "an overload that only the session's time zone moves is consistent" do
      for name <- ~w(+ - date_trunc date_part strftime time_bucket year timezone make_timestamptz) do
        assert {name, stabilities(name)} == {name, ["CONSISTENT"]}
      end
    end

    test "what reads the clock or the session keeps what DuckDB reports" do
      for name <- ~w(now today current_date current_localtimestamp current_setting getvariable) do
        assert {name, stabilities(name)} == {name, ["CONSISTENT_WITHIN_QUERY"]}
      end

      assert "CONSISTENT_WITHIN_QUERY" in stabilities("age")
    end

    test "a volatile function stays volatile" do
      assert stabilities("random") == ["VOLATILE"]
    end
  end
end
