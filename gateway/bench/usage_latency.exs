# Latency of Gateway.Usage.incr (what every request/signal pays), store on a real disk.
#   USAGE_BENCH_DIR=/path/on/disk mix run bench/usage_latency.exs
dir = System.get_env("USAGE_BENCH_DIR") || raise "set USAGE_BENCH_DIR"
path = Path.join(dir, "usage-bench-#{System.unique_integer([:positive])}.dets")
:ok = Supervisor.terminate_child(Gateway.Supervisor, Gateway.Usage)
Application.put_env(:gateway, :usage_store_path, path)
{:ok, _} = Supervisor.restart_child(Gateway.Supervisor, Gateway.Usage)

{procs, per} = {20, 100}
t0 = System.monotonic_time(:microsecond)

lat =
  1..procs
  |> Task.async_stream(
    fn p ->
      for _ <- 1..per do
        t = System.monotonic_time(:microsecond)
        Gateway.Usage.incr("bench-#{p}", :requests)
        System.monotonic_time(:microsecond) - t
      end
    end,
    max_concurrency: procs,
    timeout: :infinity
  )
  |> Enum.flat_map(fn {:ok, l} -> l end)
  |> Enum.sort()

wall = System.monotonic_time(:microsecond) - t0
q = fn f -> Enum.at(lat, min(length(lat) - 1, trunc(f * length(lat)))) end

IO.puts(
  "calls=#{length(lat)} wall=#{div(wall, 1000)}ms p50=#{q.(0.5)}us p99=#{q.(0.99)}us max=#{List.last(lat)}us"
)

:ok = Supervisor.terminate_child(Gateway.Supervisor, Gateway.Usage)
File.rm(path)
