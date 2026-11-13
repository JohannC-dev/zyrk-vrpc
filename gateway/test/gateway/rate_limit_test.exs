defmodule Gateway.RateLimitTest do
  use ExUnit.Case, async: false
  alias Gateway.{RateLimit, Usage}

  @t0 1_800_000_000_000

  defp id, do: Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)

  defp key(extra \\ %{}),
    do: Map.merge(%{"keyId" => id(), "limits" => %{"ws" => 1, "subs" => 1}}, extra)

  defp account_key(account), do: key(%{"accountId" => account})

  defp account, do: "acct-#{System.unique_integer([:positive])}"

  test "30 per second with a burst of one second, then refused with a Retry-After of 1 s" do
    k = key()
    for _ <- 1..30, do: assert(:ok = RateLimit.hit(k, @t0))
    assert {:error, :rate_limited, 1} = RateLimit.hit(k, @t0)
    assert {:error, :rate_limited, 1} = RateLimit.hit(k, @t0 + 20)
    # One more every 1/30 s.
    assert :ok = RateLimit.hit(k, @t0 + 34)
    assert {:error, :rate_limited, 1} = RateLimit.hit(k, @t0 + 34)
    # A full second later the bucket is full again.
    for _ <- 1..30, do: assert(:ok = RateLimit.hit(k, @t0 + 2_000))
    assert {:error, :rate_limited, _} = RateLimit.hit(k, @t0 + 2_000)
    # Refusals are not counted as requests.
    assert Usage.today(k["keyId"], :requests) == 61
  end

  test "a steady 30 per second is never refused" do
    k = key()

    for i <- 0..299 do
      assert :ok = RateLimit.hit(k, @t0 + div(i * 1000, 30)), "request #{i}"
    end
  end

  test "admission is atomic under concurrency" do
    k = key()

    results =
      1..60
      |> Task.async_stream(fn _ -> RateLimit.hit(k, @t0) end, max_concurrency: 60)
      |> Enum.map(fn {:ok, result} -> result end)

    assert Enum.count(results, &(&1 == :ok)) == 30
    assert Usage.today(k["keyId"], :requests) == 30
  end

  test "the keys of one account share its limit; usage stays per key" do
    acct = account()
    a = account_key(acct)
    b = account_key(acct)
    for _ <- 1..20, do: assert(:ok = RateLimit.hit(a, @t0))
    for _ <- 1..10, do: assert(:ok = RateLimit.hit(b, @t0))
    assert {:error, :rate_limited, _} = RateLimit.hit(b, @t0)
    assert {:error, :rate_limited, _} = RateLimit.hit(a, @t0)
    # Another account and a key without account have their own.
    assert :ok = RateLimit.hit(account_key(account()), @t0)
    assert :ok = RateLimit.hit(key(), @t0)
    assert Usage.today(a["keyId"], :requests) == 20
    assert Usage.today(b["keyId"], :requests) == 10
  end

  test "revoking a key and making a new one never resets the account's limit" do
    acct = account()
    old = account_key(acct)
    for _ <- 1..30, do: assert(:ok = RateLimit.hit(old, @t0))
    # Revoked: the key leaves the snapshot (Keys.replace forgets it).
    RateLimit.forget(old["keyId"])
    assert {:error, :rate_limited, _} = RateLimit.hit(account_key(acct), @t0)
  end

  test "no daily quota: far more than the old 10 000 a day pass" do
    k = key()
    # 20 000 requests over ~11 minutes, at 30 per second.
    for i <- 0..19_999, do: :ok = RateLimit.hit(k, @t0 + div(i * 1000, 30))
    assert Usage.today(k["keyId"], :requests) == 20_000
  end

  test "the old limits a snapshot may still carry change nothing" do
    k = key(%{"limits" => %{"ws" => 1, "subs" => 1}})
    for _ <- 1..30, do: assert(:ok = RateLimit.hit(k, @t0))
    assert {:error, :rate_limited, _} = RateLimit.hit(k, @t0)
  end

  test "usage and session survive worker restart" do
    id = id()
    session = Usage.session()
    Usage.incr(id, :requests, 3)
    :ok = Supervisor.terminate_child(Gateway.Supervisor, Usage)
    {:ok, _} = Supervisor.restart_child(Gateway.Supervisor, Usage)
    assert Usage.session() == session
    assert Usage.today(id, :requests) == 3
  end

  test "a burst of 30 concurrent requests of an account is admitted at once" do
    k = account_key(account())
    started = System.monotonic_time(:millisecond)

    results =
      1..30
      |> Task.async_stream(fn _ -> RateLimit.hit(k) end, max_concurrency: 30)
      |> Enum.map(fn {:ok, result} -> result end)

    assert Enum.all?(results, &(&1 == :ok))
    # No lock to sleep on (a global lock made such a burst wait 100-400 ms).
    assert System.monotonic_time(:millisecond) - started < 100
  end

  test "the sweep drops full buckets only" do
    idle = account_key(account())
    busy = account_key(account())
    assert :ok = RateLimit.hit(idle, @t0)
    for _ <- 1..30, do: assert(:ok = RateLimit.hit(busy, @t0 + 5_000))
    RateLimit.sweep(@t0 + 5_000)
    assert :ets.lookup(:gateway_ratelimit, {:bucket, {:account, idle["accountId"]}}) == []
    # The busy one is still empty: still refused.
    assert {:error, :rate_limited, _} = RateLimit.hit(busy, @t0 + 5_000)
  end

  test "the rate is the one the dashboard shows" do
    ts = File.read!(Path.expand("../../../dashboard/convex/lib.ts", __DIR__))
    assert ts =~ "RATE_LIMIT_PER_SECOND = #{RateLimit.default_per_second()};"
  end
end
