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
end
