defmodule Smolquery.Test.ExtensionsCheckedOnceTest do
  use ExUnit.Case, async: false

  alias Smolquery.QueryService.JobEngine

  @load [:smolquery, :engine, :extension_load]

  setup_all {Smolquery.Test.ExtensionsCheckedOnce, :start}

  defp start_and_stop do
    {:ok, engine} = JobEngine.start(extensions: [:sqlite])
    JobEngine.stop(engine)
  end

  test "an engine loads the files DuckDB checked for the engines before it" do
    for _engine <- 1..2, do: start_and_stop()
    :telemetry_test.attach_event_handlers(self(), [@load])

    start_and_stop()

    assert_receive {@load, _ref, %{extensions: 1}, %{check: :once, result: :ok}}
  end
end
