defmodule Gateway.RateLimit do
  @moduledoc """
  The one admission limit of the HTTP API, on a single gateway node:
  30 requests per second **per account** (all its keys, revoked ones
  included: revoking or regenerating a key never resets it), with a burst
  of one second (a token bucket of 30 tokens, refilled at 30 per second).
  A key without account has its own bucket. Every admitted request costs
  1, whatever its size or how long it waits (long-polls included). There
  is no daily quota.

  The bucket is kept as a GCRA "theoretical arrival time" in units of
  1/30 ms (integers only): a request moves it 1 000 units forward, and is
  refused when that would put it more than one second (30 000 units) ahead
  of now. A refusal is `{:error, :rate_limited, retry_after_s}`, rounded
  up, at least 1.
  """
  @table :gateway_ratelimit
  @per_second 30

  def init_table do
    if :ets.whereis(@table) == :undefined,
      do: :ets.new(@table, [:named_table, :public, write_concurrency: true])

    :ok
  end

  @doc "Requests per second (and burst) allowed per account: 30."
  def default_per_second, do: @per_second

  # `:rate_per_second` only for tests (a low rate checked over HTTP).
  defp per_second, do: Application.get_env(:gateway, :rate_per_second, @per_second)

  def limit(key, name), do: Map.fetch!(key["limits"], name)

  def hit(key, now_ms \\ System.system_time(:millisecond)) do
    bucket = bucket(key)

    # One admission at a time per bucket (an account's keys share it).
    :global.trans({{__MODULE__, bucket}, self()}, fn ->
      rate = per_second()
      now = now_ms * rate
      burst = rate * 1000

      tat =
        case :ets.lookup(@table, {:bucket, bucket}) do
          [{_, ^rate, t}] -> max(t, now)
          _ -> now
        end

      next = tat + 1000

      if next - now > burst do
        wait_ms = div(next - now - burst + rate - 1, rate)
        {:error, :rate_limited, max(1, div(wait_ms + 999, 1000))}
      else
        :ets.insert(@table, {{:bucket, bucket}, rate, next})
        Gateway.Usage.incr_request(key, 1)
        :ok
      end
    end)
  end

  defp bucket(key) do
    case key["accountId"] do
      account when is_binary(account) -> {:account, account}
      _ -> key["keyId"]
    end
  end

  @doc "Drops the bucket of a key without account (it left the snapshot)."
  def forget(id) do
    :ets.delete(@table, {:bucket, id})
    :ok
  end

  @doc "Drops every bucket (tests)."
  def reset do
    :ets.match_delete(@table, {{:bucket, :_}, :_, :_})
    :ok
  end
end
