defmodule ColumnsBench do
  @moduledoc """
  CPU and wall time of a remote write body, in milliseconds, best and median of
  the rounds.

      mix run --no-start bench/remote_write_columns.exs <group> <tsbs> <shapes>

  `group` is `tsbs`, `shapes`, `million` or `elixir`. `tsbs` is a folder with
  the bodies of a TSBS load, `0000.bin` and up, 10,000 samples each and snappy
  compressed. `shapes` is the folder `bench/remote_write_shapes.py` wrote.
  """

  @rounds 11

  @spec measure(String.t(), pos_integer(), [term()], (term() -> term())) :: :ok
  def measure(name, processes, bodies, fun) do
    round(processes, bodies, fun)
    rounds = for _round <- 1..@rounds, do: round(processes, bodies, fun)
    total = processes * length(bodies)
    cpu = rounds |> Enum.map(&(&1.cpu_ms / total)) |> Enum.sort()
    wall = rounds |> Enum.map(&(&1.wall_us / 1_000 / total)) |> Enum.sort()
    calls = rounds |> Enum.flat_map(& &1.calls) |> Enum.sort()

    IO.puts(
      String.pad_trailing(name, 46) <>
        " p#{processes} | cpu/body #{ms(hd(cpu))} #{ms(median(cpu))}" <>
        " | wall/body #{ms(hd(wall))} #{ms(median(wall))}" <>
        " | Msamples/s #{Float.round(10 / hd(wall), 1)} #{Float.round(10 / median(wall), 1)}" <>
        " | call min #{ms(hd(calls) / 1_000)} med #{ms(median(calls) / 1_000)}" <>
        " p99 #{ms(Enum.at(calls, floor(length(calls) * 0.99)) / 1_000)}"
    )
  end

  @spec round(pos_integer(), [term()], (term() -> term())) :: map()
  defp round(processes, bodies, fun) do
    parent = self()
    :erlang.garbage_collect()
    {cpu_before, _since} = :erlang.statistics(:runtime)
    started = System.monotonic_time(:microsecond)

    for index <- 1..processes do
      {front, back} = Enum.split(bodies, div(length(bodies) * (index - 1), processes))
      order = back ++ front
      spawn_link(fn -> send(parent, {:calls, Enum.map(order, &timed(fun, &1))}) end)
    end

    calls =
      for _index <- 1..processes do
        receive do
          {:calls, calls} -> calls
        end
      end

    wall_us = System.monotonic_time(:microsecond) - started
    {cpu_after, _since} = :erlang.statistics(:runtime)
    %{cpu_ms: cpu_after - cpu_before, wall_us: wall_us, calls: Enum.concat(calls)}
  end

  @spec timed((term() -> term()), term()) :: float()
  defp timed(fun, body) do
    started = System.monotonic_time(:nanosecond)
    fun.(body)
    (System.monotonic_time(:nanosecond) - started) / 1_000
  end

  @spec median([number()]) :: number()
  defp median(sorted), do: Enum.at(sorted, div(length(sorted), 2))

  @spec ms(number()) :: String.t()
  defp ms(value), do: :erlang.float_to_binary(value / 1, decimals: 3)
end

alias Smolquery.Snappy
alias SmolqueryVictoriaMetrics.RemoteWrite
alias SmolqueryVictoriaMetrics.RemoteWriteColumns
alias SmolqueryVictoriaMetrics.Write

[group, tsbs_folder, shapes_folder] = System.argv()
limit = [max_bytes: 33_554_432]

read = fn folder, count ->
  for i <- 0..(count - 1),
      do: File.read!(Path.join(folder, String.pad_leading("#{i}", 4, "0") <> ".bin"))
end

inflate = fn body ->
  {:ok, protobuf} = Snappy.decode(body)
  protobuf
end

zstd = fn body ->
  body |> inflate.() |> :zstd.compress(%{compressionLevel: 3}) |> IO.iodata_to_binary()
end

with_runs = fn max_runs ->
  RemoteWriteColumns.new_memory(
    max_runs: max_runs,
    max_run_bytes: 4_000_000_000,
    max_described: 4_000_000
  )
end

roomy = fn -> with_runs.(4_000_000) end

write = fn memory, body, encoding ->
  {:ok, columns} = RemoteWriteColumns.decode(memory, body, encoding, limit)
  :ok = RemoteWriteColumns.describe(memory, columns)
  columns
end

warm = fn bodies, encoding ->
  memory = roomy.()
  Enum.each(bodies, &write.(memory, &1, encoding))
  memory
end

seen = fn name, processes, bodies, encoding ->
  memory = warm.(bodies, encoding)
  ColumnsBench.measure(name, processes, bodies, &write.(memory, &1, encoding))
end

case group do
  "tsbs" ->
    bodies = read.(tsbs_folder, 100)
    for processes <- [1, 4, 8], do: seen.("tsbs, snappy, seen", processes, bodies, :snappy)
    frames = Enum.map(bodies, zstd)
    for processes <- [1, 4, 8], do: seen.("tsbs, zstd by OTP, seen", processes, frames, :zstd)
    seen.("tsbs, protobuf, walk only, seen", 1, Enum.map(bodies, inflate), :identity)

    ColumnsBench.measure(
      "tsbs, OTP zstd inflate alone",
      1,
      frames,
      &Smolquery.Zstd.decode(&1, limit)
    )

    ColumnsBench.measure(
      "tsbs, snappy, 1,000 new series",
      1,
      bodies,
      &write.(roomy.(), &1, :snappy)
    )

  "shapes" ->
    for shape <- ["one_scrape", "shuffled_targets", "many_samples"] do
      bodies = read.(Path.join(shapes_folder, shape), 20)
      bodies = bodies ++ bodies
      for processes <- [1, 8], do: seen.("#{shape}, snappy, seen", processes, bodies, :snappy)
      seen.("#{shape}, zstd by OTP, seen", 1, Enum.map(bodies, zstd), :zstd)
      ColumnsBench.measure("#{shape}, snappy, all new", 1, bodies, &write.(roomy.(), &1, :snappy))
    end

  "million" ->
    bodies = read.(Path.join(shapes_folder, "million_series"), 100)

    resident = fn ->
      {text, 0} = System.cmd("ps", ["-o", "rss=", "-p", System.pid()])
      String.to_integer(String.trim(text))
    end

    before = resident.()
    memory = roomy.()
    {first_us, _} = :timer.tc(fn -> Enum.each(bodies, &write.(memory, &1, :snappy)) end)

    IO.inspect(
      {RemoteWriteColumns.memory_stats(memory),
       rss_grew_mb: (resident.() - before) / 1024, first_pass_ms_a_body: first_us / 100_000}
    )

    for processes <- [1, 4, 8],
        do:
          ColumnsBench.measure(
            "1M series, snappy, seen",
            processes,
            bodies,
            &write.(memory, &1, :snappy)
          )

    small = with_runs.(500_000)

    ColumnsBench.measure(
      "1M series, cache of 500,000, thrashing",
      1,
      Enum.take(bodies, 60),
      &write.(small, &1, :snappy)
    )

    IO.inspect(RemoteWriteColumns.memory_stats(small))

  "elixir" ->
    bodies = read.(tsbs_folder, 20)
    ColumnsBench.measure("Elixir, snappy inflate alone", 1, bodies, inflate)

    ColumnsBench.measure(
      "Elixir, no cache (the fallback)",
      1,
      Enum.take(bodies, 4),
      &RemoteWriteColumns.decode_in_elixir(&1, :snappy, limit)
    )

    ColumnsBench.measure("Elixir, to NDJSON", 1, bodies, fn body ->
      RemoteWrite.reduce_body(body, :snappy, Write.lines(), &Write.lines/2, limit)
    end)
end
