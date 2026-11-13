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
  # One admitted request in this many sweeps the buckets that are full.
  @sweep_every 1024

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

  # `now_ms` only for tests; otherwise a monotonic clock (a wall clock
  # moved back would refuse every active account for that long).
  def hit(key, at_ms \\ nil) do
    now_ms = at_ms || System.monotonic_time(:millisecond)

    # Lock-free: a compare-and-swap on the bucket's row, retried when another
    # request of the account changed it meanwhile (a lock would make a burst
    # of the account's requests sleep on it, up to hundreds of ms).
    case admit({:bucket, bucket(key)}, per_second(), now_ms) do
      :ok ->
        # Not with a test's clock: it would not compare with the real one.
        if at_ms == nil and :rand.uniform(@sweep_every) == 1, do: sweep(now_ms)
        Gateway.Usage.incr_request(key, 1)
        :ok

      refused ->
        refused
    end
  end

  defp admit(id, rate, now_ms) do
    now = now_ms * rate
    burst = rate * 1000

    case :ets.lookup(@table, id) do
      [] ->
        if :ets.insert_new(@table, {id, rate, now + 1000}),
          do: :ok,
          else: admit(id, rate, now_ms)

      [{^id, r, t} = old] ->
        tat = if r == rate, do: max(t, now), else: now
        next = tat + 1000

        if next - now > burst do
          wait_ms = div(next - now - burst + rate - 1, rate)
          {:error, :rate_limited, max(1, div(wait_ms + 999, 1000))}
        else
          swap = [{old, [], [{:const, {id, rate, next}}]}]

          if :ets.select_replace(@table, swap) == 1,
            do: :ok,
            else: admit(id, rate, now_ms)
        end
    end
  end

  # A bucket whose time is past is full: dropping it changes nothing, and
  # buckets of accounts gone or idle do not pile up.
  @doc false
  def sweep(now_ms) do
    :ets.select_delete(@table, [
      {{{:bucket, :_}, :"$1", :"$2"}, [{:<, :"$2", {:*, now_ms, :"$1"}}], [true]}
    ])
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
