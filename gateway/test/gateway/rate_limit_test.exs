defmodule Gateway.RateLimitTest do
  use ExUnit.Case, async: false
  alias Gateway.{RateLimit, Usage}

  test "daily admission is atomic and remains consumed after a flush boundary" do
    id = Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)

    key = %{
      "keyId" => id,
      "limits" => %{"rpm" => 100, "daily" => 5},
      "usageDay" => Usage.day(),
      "usageToday" => 0
    }

    results =
      1..20
      |> Task.async_stream(fn _ -> RateLimit.hit(key) end, max_concurrency: 20, timeout: 30_000)
      |> Enum.map(fn {:ok, result} -> result end)

    assert Enum.count(results, &(&1 == :ok)) == 5
    assert Usage.today(id, :requests) == 5
    assert {:error, :daily_quota, _} = RateLimit.hit(%{key | "usageToday" => 5})
  end

  test "quota uses the session count from the same remote snapshot" do
    id = Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)

    key = %{
      "keyId" => id,
      "limits" => %{"rpm" => 100, "daily" => 10},
      "usageDay" => Usage.day(),
      "usageToday" => 4,
      "usageSessionToday" => 2
    }

    Usage.incr(id, :requests, 5)
    assert :ok = RateLimit.hit(key)
    assert :ok = RateLimit.hit(key)
    assert :ok = RateLimit.hit(key)
    assert {:error, :daily_quota, _} = RateLimit.hit(key)
  end

  test "usage and session survive worker restart" do
    id = Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)
    session = Usage.session()
    Usage.incr(id, :requests, 3)
    :ok = Supervisor.terminate_child(Gateway.Supervisor, Usage)
    {:ok, _} = Supervisor.restart_child(Gateway.Supervisor, Usage)
    assert Usage.session() == session
    assert Usage.today(id, :requests) == 3
  end

  test "stale snapshots cannot lower the remote baseline and rollover resets it" do
    id = Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)
    now = System.system_time(:millisecond)

    key = %{
      "keyId" => id,
      "limits" => %{"rpm" => 100, "daily" => 4},
      "usageDay" => Usage.day(now),
      "usageToday" => 3,
      "usageSessionToday" => 0
    }

    assert :ok = RateLimit.hit(key, now)
    assert {:error, :daily_quota, _} = RateLimit.hit(%{key | "usageToday" => 0}, now)
    assert :ok = RateLimit.hit(key, now + 86_400_000)
  end

  defp account_key(account, id, extra \\ %{}) do
    Map.merge(
      %{
        "keyId" => id,
        "accountId" => account,
        "limits" => %{"rpm" => 100, "daily" => 6},
        "usageDay" => Usage.day(),
        "usageToday" => 0,
        "accountUsageToday" => 0,
        "accountUsageSessionToday" => 0
      },
      extra
    )
  end

  test "two keys of one account share its daily quota" do
    account = "acct-#{System.unique_integer([:positive])}"
    a = account_key(account, Base.encode16(:crypto.strong_rand_bytes(8), case: :lower))
    b = account_key(account, Base.encode16(:crypto.strong_rand_bytes(8), case: :lower))
    for _ <- 1..4, do: assert(:ok = RateLimit.hit(a))
    assert :ok = RateLimit.hit(b)
    assert :ok = RateLimit.hit(b)
    assert {:error, :daily_quota, _} = RateLimit.hit(b)
    assert {:error, :daily_quota, _} = RateLimit.hit(a)
    # Usage per key is kept for display.
    assert Usage.today(a["keyId"], :requests) == 4
    assert Usage.today(b["keyId"], :requests) == 2
  end

  test "a revoked key then a new one never reset the account's quota" do
    account = "acct-#{System.unique_integer([:positive])}"
    old = account_key(account, Base.encode16(:crypto.strong_rand_bytes(8), case: :lower))
    for _ <- 1..5, do: assert(:ok = RateLimit.hit(old))
    # Revoked: the key leaves the snapshot (Keys.replace forgets it).
    RateLimit.forget(old["keyId"])
    new = account_key(account, Base.encode16(:crypto.strong_rand_bytes(8), case: :lower))
    assert :ok = RateLimit.hit(new)
    assert {:error, :daily_quota, _} = RateLimit.hit(new)
  end

  test "the account's usage reported by other sessions counts" do
    account = "acct-#{System.unique_integer([:positive])}"
    # 7 today in Convex for the account, 2 of them from this session.
    key =
      account_key(account, Base.encode16(:crypto.strong_rand_bytes(8), case: :lower), %{
        "accountUsageToday" => 7,
        "accountUsageSessionToday" => 2,
        "limits" => %{"rpm" => 100, "daily" => 8}
      })

    for _ <- 1..3, do: assert(:ok = RateLimit.hit(key))
    assert {:error, :daily_quota, _} = RateLimit.hit(key)
  end
end
