defmodule Smolquery.RuntimeConfigTest do
  use ExUnit.Case, async: false

  alias Smolquery.RuntimeConfig

  doctest RuntimeConfig

  test "parses an object-store key prefix and refuses one a store would reject" do
    assert RuntimeConfig.key_prefix!("X", "burst-partials") == "burst-partials"
    assert RuntimeConfig.key_prefix!("X", "/scratch/burst/") == "scratch/burst"

    for bad <- ["", "/", "a//b", "a/../b", ".hidden", "a/./b"] do
      assert_raise ArgumentError, ~r/X has invalid value/, fn ->
        RuntimeConfig.key_prefix!("X", bad)
      end
    end
  end

  test "parses positive integers" do
    assert RuntimeConfig.positive_integer!("VALUE", "42") == 42
  end

  test "rejects malformed, zero, and negative integers" do
    for value <- ["nope", "0", "-1", "1.5"] do
      assert_raise ArgumentError, ~r/VALUE.*#{Regex.escape(value)}.*at least 1/, fn ->
        RuntimeConfig.positive_integer!("VALUE", value)
      end
    end
  end

  test "parses integers with an explicit lower bound" do
    assert RuntimeConfig.integer_at_least!("REPLICATION", "2", 2) == 2

    for value <- ["0", "1"] do
      assert_raise ArgumentError, ~r/REPLICATION.*#{value}.*at least 2/, fn ->
        RuntimeConfig.integer_at_least!("REPLICATION", value, 2)
      end
    end
  end

  test "parses non-negative integers" do
    assert RuntimeConfig.non_negative_integer!("COUNT", "0") == 0
    assert RuntimeConfig.non_negative_integer!("COUNT", "42") == 42

    assert_raise ArgumentError, ~r/COUNT.*-1.*at least 0/, fn ->
      RuntimeConfig.non_negative_integer!("COUNT", "-1")
    end
  end

  test "parses explicitly bounded integers" do
    assert RuntimeConfig.integer_in_range!("POOL", "1", 1, 32) == 1
    assert RuntimeConfig.integer_in_range!("POOL", "32", 1, 32) == 32

    assert_raise ArgumentError, ~r/POOL.*33.*1\.\.32/, fn ->
      RuntimeConfig.integer_in_range!("POOL", "33", 1, 32)
    end
  end

  test "parses bounded ports" do
    assert RuntimeConfig.port!("PORT", "1") == 1
    assert RuntimeConfig.port!("PORT", "65535") == 65_535
  end

  test "rejects ports outside the valid range" do
    for value <- ["0", "65536", "bad"] do
      assert_raise ArgumentError, ~r/PORT.*#{Regex.escape(value)}.*1\.\.65535/, fn ->
        RuntimeConfig.port!("PORT", value)
      end
    end
  end

  test "parses IP addresses" do
    assert RuntimeConfig.ip!("IP", "127.0.0.1") == {127, 0, 0, 1}
    assert RuntimeConfig.ip!("IP", "::1") == {0, 0, 0, 0, 0, 0, 0, 1}
  end

  test "rejects malformed IP addresses" do
    assert_raise ArgumentError, ~r/IP.*not-an-ip.*IPv4 or IPv6 address/, fn ->
      RuntimeConfig.ip!("IP", "not-an-ip")
    end
  end

  test "parses positive integers or infinity" do
    assert RuntimeConfig.positive_integer_or_infinity!("ROWS", "12") == 12
    assert RuntimeConfig.positive_integer_or_infinity!("ROWS", "infinity") == :infinity

    assert_raise ArgumentError, ~r/ROWS.*0.*at least 1/, fn ->
      RuntimeConfig.positive_integer_or_infinity!("ROWS", "0")
    end
  end

  test "parses release booleans" do
    assert RuntimeConfig.boolean!("TLS", "true")
    assert RuntimeConfig.boolean!("TLS", "1")
    refute RuntimeConfig.boolean!("TLS", "false")
    refute RuntimeConfig.boolean!("TLS", "0")

    assert_raise ArgumentError, ~r/TLS.*maybe.*true, 1, false, or 0/, fn ->
      RuntimeConfig.boolean!("TLS", "maybe")
    end
  end

  test "maps supported enum values without creating atoms" do
    choices = [{"zstd", :zstd}, {"snappy", :snappy}]

    assert RuntimeConfig.enum!("CODEC", "snappy", choices) == :snappy

    assert_raise ArgumentError, ~r/CODEC.*other.*zstd, snappy/, fn ->
      RuntimeConfig.enum!("CODEC", "other", choices)
    end
  end

  test "accepts a size string and refuses what can never be one" do
    for size <- ["4GB", "512 MiB", "1.5GB", "1000000"],
        do: assert(RuntimeConfig.size!("LIMIT", size) == size)

    for bad <- ["", "  ", "lots", "-1GB", "GB"] do
      assert_raise ArgumentError, ~r/LIMIT.*a size such as 4GB/, fn ->
        RuntimeConfig.size!("LIMIT", bad)
      end
    end
  end

  test "parses bounded node names without creating atoms" do
    assert RuntimeConfig.node_names!(
             "NODES",
             "smolquery@buffer-0.example, smolquery@buffer-1.example"
           ) == ["smolquery@buffer-0.example", "smolquery@buffer-1.example"]

    assert_raise ArgumentError, ~r/NODES.*name@host/, fn ->
      RuntimeConfig.node_names!("NODES", "not-a-node")
    end
  end

  test "parses comma-separated directory roots" do
    assert RuntimeConfig.directory_roots!("ROOTS", "/data/ducklake, /srv/lakes,") ==
             ["/data/ducklake", "/srv/lakes"]

    assert RuntimeConfig.directory_roots!("ROOTS", "") == []
    assert RuntimeConfig.directory_roots!("ROOTS", " , ") == []

    assert_raise ArgumentError, ~r/ROOTS.*relative\/lake.*absolute directories/, fn ->
      RuntimeConfig.directory_roots!("ROOTS", "/data/ducklake,relative/lake")
    end

    assert_raise ArgumentError, ~r|ROOTS.*"/".*below /|, fn ->
      RuntimeConfig.directory_roots!("ROOTS", "/data/ducklake,/")
    end
  end

  test "runtime config applies parsed values without creating node atoms" do
    with_env(
      %{
        "SMOLQUERY_API_PORT" => "65535",
        "SMOLQUERY_BUFFER_NODES" => "smolquery@buffer-0.example",
        "SMOLQUERY_BUFFER_REPLICATION" => "2"
      },
      fn ->
        runtime = Config.Reader.read!("config/runtime.exs", env: :prod, target: :host)
        smolquery = Keyword.fetch!(runtime, :smolquery)

        assert get_in(smolquery, [SmolqueryApi.Endpoint, :http, :port]) == 65_535

        buffer = Keyword.fetch!(smolquery, Smolquery.BufferService)
        assert buffer[:expected_node_names] == ["smolquery@buffer-0.example"]

        assert buffer[:replicator] ==
                 {Smolquery.BufferService.Replicator.SegmentShipping, replication_factor: 2}
      end
    )
  end

  test "SMOLQUERY_BATCH_ID_KEEP_MS limits how long the buffer remembers a batch id" do
    read = fn ->
      "config/runtime.exs"
      |> Config.Reader.read!(env: :prod, target: :host)
      |> get_in([:smolquery, Smolquery.BufferService, :batch_id_keep_ms])
    end

    assert read.() == nil
    with_env(%{"SMOLQUERY_BATCH_ID_KEEP_MS" => "15000"}, fn -> assert read.() == 15_000 end)

    with_env(%{"SMOLQUERY_BATCH_ID_KEEP_MS" => "0"}, fn ->
      assert_raise ArgumentError, ~r/SMOLQUERY_BATCH_ID_KEEP_MS/, read
    end)
  end

  test "SMOLQUERY_JOB_MEMORY_LIMIT sizes each query job engine (T-631)" do
    read = fn ->
      "config/runtime.exs"
      |> Config.Reader.read!(env: :prod, target: :host)
      |> get_in([:smolquery, Smolquery.QueryService, :job_memory_limit])
    end

    with_env(%{"SMOLQUERY_JOB_MEMORY_LIMIT" => "4GB"}, fn -> assert read.() == "4GB" end)

    with_env(%{"SMOLQUERY_JOB_MEMORY_LIMIT" => ""}, fn ->
      assert_raise ArgumentError, ~r/SMOLQUERY_JOB_MEMORY_LIMIT/, read
    end)
  end

  test "SMOLQUERY_VICTORIAMETRICS_MAX_CONCURRENT_FETCHES bounds one query's concurrent reads (T-633)" do
    read = fn ->
      "config/runtime.exs"
      |> Config.Reader.read!(env: :prod, target: :host)
      |> get_in([:smolquery, SmolqueryVictoriaMetrics, :max_concurrent_fetches])
    end

    with_env(%{"SMOLQUERY_VICTORIAMETRICS_MAX_CONCURRENT_FETCHES" => "2"}, fn ->
      assert read.() == 2
    end)

    with_env(%{"SMOLQUERY_VICTORIAMETRICS_MAX_CONCURRENT_FETCHES" => "0"}, fn ->
      assert_raise ArgumentError, ~r/SMOLQUERY_VICTORIAMETRICS_MAX_CONCURRENT_FETCHES/, read
    end)
  end

  test "SMOLQUERY_VICTORIAMETRICS_LABEL_CHECK_INTERVAL_MS sets how often the labels are checked" do
    read = fn ->
      "config/runtime.exs"
      |> Config.Reader.read!(env: :prod, target: :host)
      |> get_in([:smolquery, SmolqueryVictoriaMetrics, :label_check_interval_ms])
    end

    with_env(%{"SMOLQUERY_VICTORIAMETRICS_LABEL_CHECK_INTERVAL_MS" => "5000"}, fn ->
      assert read.() == 5_000
    end)

    with_env(%{"SMOLQUERY_VICTORIAMETRICS_LABEL_CHECK_INTERVAL_MS" => "0"}, fn ->
      assert_raise ArgumentError, ~r/LABEL_CHECK_INTERVAL_MS/, read
    end)
  end

  test "the bounds of what the VictoriaMetrics edge remembers of its series are positive integers" do
    for {variable, key} <- [
          {"SMOLQUERY_VICTORIAMETRICS_SERIES_CACHE_BYTES", :series_cache_bytes},
          {"SMOLQUERY_VICTORIAMETRICS_DESCRIBED_SERIES_ENTRIES", :described_series_entries}
        ] do
      read = fn ->
        "config/runtime.exs"
        |> Config.Reader.read!(env: :prod, target: :host)
        |> get_in([:smolquery, SmolqueryVictoriaMetrics, key])
      end

      with_env(%{variable => "5000"}, fn -> assert read.() == 5_000 end)
      with_env(%{variable => "0"}, fn -> assert_raise ArgumentError, ~r/#{variable}/, read end)
    end
  end

  test "SMOLQUERY_FEDERATION_LOCAL_ROOTS names the local DuckLake data roots (T-650)" do
    read = fn ->
      "config/runtime.exs"
      |> Config.Reader.read!(env: :prod, target: :host)
      |> get_in([:smolquery, Smolquery.Federation, :local_roots])
    end

    with_env(%{"SMOLQUERY_FEDERATION_LOCAL_ROOTS" => "/data/ducklake, /srv/lakes"}, fn ->
      assert read.() == ["/data/ducklake", "/srv/lakes"]
    end)

    with_env(%{"SMOLQUERY_FEDERATION_LOCAL_ROOTS" => ""}, fn -> assert read.() == [] end)

    with_env(%{"SMOLQUERY_FEDERATION_LOCAL_ROOTS" => "/"}, fn ->
      assert_raise ArgumentError, ~r/SMOLQUERY_FEDERATION_LOCAL_ROOTS/, read
    end)
  end

  test "runtime config reports the actual replication and port bounds" do
    with_env(%{"SMOLQUERY_BUFFER_REPLICATION" => "1"}, fn ->
      assert_raise ArgumentError, ~r/SMOLQUERY_BUFFER_REPLICATION.*at least 2/, fn ->
        Config.Reader.read!("config/runtime.exs", env: :prod, target: :host)
      end
    end)

    with_env(%{"SMOLQUERY_API_PORT" => "0"}, fn ->
      assert_raise ArgumentError, ~r/SMOLQUERY_API_PORT.*1\.\.65535/, fn ->
        Config.Reader.read!("config/runtime.exs", env: :prod, target: :host)
      end
    end)
  end

  defp with_env(values, function) do
    previous = Map.new(values, fn {name, _value} -> {name, System.get_env(name)} end)
    Enum.each(values, fn {name, value} -> System.put_env(name, value) end)

    try do
      function.()
    after
      Enum.each(previous, fn
        {name, nil} -> System.delete_env(name)
        {name, value} -> System.put_env(name, value)
      end)
    end
  end
end
