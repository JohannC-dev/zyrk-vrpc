defmodule Gateway.RateLimit do
  @moduledoc "Per-key admission limits for a single gateway node."
  @table :gateway_ratelimit
  def init_table do
    if :ets.whereis(@table) == :undefined,
      do: :ets.new(@table, [:named_table, :public, write_concurrency: true])

    :ok
  end

  def limit(key, name), do: Map.fetch!(key["limits"], name)

  def hit(key, now_ms \\ System.system_time(:millisecond)) do
    id = key["keyId"]

    :global.trans({{__MODULE__, id}, self()}, fn ->
      minute = div(now_ms, 60_000)
      day = Gateway.Usage.day(now_ms)

      rpm =
        case :ets.lookup(@table, {:rpm, id}) do
          [{{:rpm, ^id}, ^minute, n}] -> n + 1
          _ -> 1
        end

      :ets.insert(@table, {{:rpm, id}, minute, rpm})
      local = Gateway.Usage.today(id, :requests, day)
      remote = if key["usageDay"] == day, do: key["usageToday"] || 0, else: 0
      baseline_key = {:daily, id}

      previous =
        case :ets.lookup(@table, baseline_key) do
          [{_, ^day, n}] -> n
          _ -> 0
        end

      baseline = max(previous, max(0, remote - (key["usageSessionToday"] || 0)))
      :ets.insert(@table, {baseline_key, day, baseline})

      cond do
        rpm > limit(key, "rpm") ->
          {:error, :rate_limited, 60 - rem(div(now_ms, 1000), 60)}

        baseline + local >= limit(key, "daily") ->
          {:error, :daily_quota, 86_400 - rem(div(now_ms, 1000), 86_400)}

        true ->
          Gateway.Usage.incr(id, :requests, 1, day)
          :ok
      end
    end)
  end

  def forget(id) do
    :ets.delete(@table, {:rpm, id})
    :ets.delete(@table, {:daily, id})
    :ok
  end
end
