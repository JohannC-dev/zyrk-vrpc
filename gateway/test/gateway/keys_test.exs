defmodule Gateway.KeysTest do
  use ExUnit.Case, async: false
  alias Gateway.{Keys, RateLimit}

  @raw "thk_k1_" <> String.duplicate("s", 40)

  setup do
    Keys.put_all([
      %{
        "keyId" => "k1",
        "hash" => Keys.hash(@raw),
        "status" => "active",
        "accountStatus" => "active",
        "limits" => %{"rpm" => 2, "daily" => 1000, "ws" => 1}
      }
    ])

    :ok
  end

  test "valid key, wrong secret, unknown id" do
    assert {:ok, %{"keyId" => "k1"}} = Keys.verify(@raw)
    assert {:error, :invalid_key} = Keys.verify("thk_k1_" <> String.duplicate("x", 40))
    assert {:error, :invalid_key} = Keys.verify("thk_k2_" <> String.duplicate("s", 40))
  end

  test "revocation applies at next sync" do
    Keys.put_all([])
    assert {:error, :invalid_key} = Keys.verify(@raw)
  end

  test "fail closed when sync is stale" do
    old = System.system_time(:millisecond) - 3_600_000

    Keys.put_all(
      [
        %{
          "keyId" => "k1",
          "hash" => Keys.hash(@raw),
          "status" => "active",
          "accountStatus" => "active"
        }
      ],
      old
    )

    assert {:error, :auth_unavailable} = Keys.verify(@raw)
  end

  test "rpm and ws limits" do
    {:ok, key} = Keys.verify(@raw)
    now = 1_800_000_000_000
    assert :ok = RateLimit.hit(key, now)
    assert :ok = RateLimit.hit(key, now)
    assert {:error, :rate_limited, _} = RateLimit.hit(key, now)
    assert :ok = RateLimit.ws_open(key)
    assert {:error, :too_many_connections} = RateLimit.ws_open(key)
    RateLimit.ws_close(key)
    assert :ok = RateLimit.ws_open(key)
  end
end
