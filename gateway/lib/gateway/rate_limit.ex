defmodule Gateway.RateLimit do
  @moduledoc """
  Admission limits for a single gateway node: requests per minute per key,
  and the daily quota **per account** (all its keys, revoked ones included,
  over the UTC day: revoking or regenerating a key never resets it). The
  account's total is its count on this node (`Gateway.Usage`, account row)
  plus what other sessions reported to Convex (`accountUsageToday` minus
  this session's share, `accountUsageSessionToday`). A key without account
  keeps its own quota.
  """
  @table :gateway_ratelimit
  def init_table do
    if :ets.whereis(@table) == :undefined,
      do: :ets.new(@table, [:named_table, :public, write_concurrency: true])

    :ok
  end

  def limit(key, name), do: Map.fetch!(key["limits"], name)

  def hit(key, now_ms \\ System.system_time(:millisecond)) do
    id = key["keyId"]

    # One admission at a time per account (its keys share the quota).
    lock = if is_binary(key["accountId"]), do: {:account, key["accountId"]}, else: id

    :global.trans({{__MODULE__, lock}, self()}, fn ->
      minute = div(now_ms, 60_000)
      day = Gateway.Usage.day(now_ms)

      rpm =
        case :ets.lookup(@table, {:rpm, id}) do
          [{{:rpm, ^id}, ^minute, n}] -> n + 1
          _ -> 1
        end

      :ets.insert(@table, {{:rpm, id}, minute, rpm})

      {counter, remote, remote_session} =
        case key["accountId"] do
          account when is_binary(account) ->
            {{:account, account}, key["accountUsageToday"], key["accountUsageSessionToday"]}

          _ ->
            {id, key["usageToday"], key["usageSessionToday"]}
        end

      local = Gateway.Usage.today(counter, :requests, day)
      remote = if key["usageDay"] == day, do: remote || 0, else: 0
      baseline_key = {:daily, counter}

      previous =
        case :ets.lookup(@table, baseline_key) do
          [{_, ^day, n}] -> n
          _ -> 0
        end

      baseline =
        max(
          previous,
          max(0, remote - if(key["usageDay"] == day, do: remote_session || 0, else: 0))
        )

      :ets.insert(@table, {baseline_key, day, baseline})

      cond do
        rpm > limit(key, "rpm") ->
          {:error, :rate_limited, 60 - rem(div(now_ms, 1000), 60)}

        baseline + local >= limit(key, "daily") ->
          {:error, :daily_quota, 86_400 - rem(div(now_ms, 1000), 86_400)}

        true ->
          Gateway.Usage.incr_request(key, 1, day)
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
