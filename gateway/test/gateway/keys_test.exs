defmodule Gateway.KeysTest do
  use ExUnit.Case, async: false
  alias Gateway.{Keys, RateLimit}

  @id "0123456789abcdef"
  @raw "thk_" <> @id <> "_" <> String.duplicate("a", 64)

  setup do
    Keys.put_all([
      %{
        "keyId" => @id,
        "hash" => Keys.hash(@raw),
        "status" => "active",
        "accountStatus" => "active",
        "limits" => %{"ws" => 1, "subs" => 5}
      }
    ])

    :ok
  end

  test "valid key, wrong secret, unknown id" do
    assert {:ok, %Gateway.Key{key_id: @id}} = Keys.verify(@raw)
    assert {:error, :invalid_key} = Keys.verify("thk_" <> @id <> "_" <> String.duplicate("b", 64))

    assert {:error, :invalid_key} =
             Keys.verify("thk_1111111111111111_" <> String.duplicate("a", 64))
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
          "keyId" => @id,
          "hash" => Keys.hash(@raw),
          "status" => "active",
          "accountStatus" => "active",
          "limits" => %{"ws" => 1, "subs" => 5}
        }
      ],
      old
    )

    assert {:error, :auth_unavailable} = Keys.verify(@raw)
  end

  test "rate limit of a verified key" do
    {:ok, key} = Keys.verify(@raw)
    now = 1_800_000_000_000
    for _ <- 1..30, do: assert(:ok = RateLimit.hit(key, now))
    assert {:error, :rate_limited, 1} = RateLimit.hit(key, now)
  end

  test "limits: ws and subs required, the old rpm and daily optional and ignored" do
    row = fn limits ->
      %{
        "keyId" => @id,
        "hash" => Keys.hash(@raw),
        "status" => "active",
        "accountStatus" => "active",
        "limits" => limits
      }
    end

    assert {:ok, _} = Gateway.Key.parse(row.(%{"ws" => 1, "subs" => 5}))
    assert {:ok, _} = Gateway.Key.parse(row.(%{"rpm" => 2, "daily" => 9, "ws" => 1, "subs" => 5}))
    assert :error = Gateway.Key.parse(row.(%{"rpm" => 2, "daily" => 9, "ws" => 1}))
  end

  test "shared key format fixture" do
    fixture =
      Path.join([__DIR__, "../fixtures/key_format.json"]) |> File.read!() |> Jason.decode!()

    assert Keys.hash(fixture["key"]) == fixture["hash"]
    assert {:ok, %Gateway.Key{key_id: id}} = Keys.verify(fixture["key"])
    assert id == fixture["keyId"]
    for key <- fixture["invalid"], do: assert({:error, :invalid_key} = Keys.verify(key))
  end

  test "invalid snapshots do not replace the last valid snapshot" do
    assert {:error, :invalid_snapshot} = Keys.put_all([%{"keyId" => @id}])
    assert {:ok, _} = Keys.verify(@raw)
  end

  test "connected sockets disconnect on revocation and when failed sync becomes stale" do
    Application.put_env(:gateway, :convex_site_url, "http://stub")
    Application.put_env(:gateway, :gateway_sync_secret, "test")
    Application.put_env(:gateway, :key_max_staleness_ms, 150)
    Application.put_env(:gateway, :key_sync_interval_ms, 20)

    Application.put_env(:gateway, :key_req_options,
      plug: fn conn -> Plug.Conn.resp(conn, 500, "failure") end
    )

    on_exit(fn ->
      for key <- [
            :convex_site_url,
            :gateway_sync_secret,
            :key_max_staleness_ms,
            :key_sync_interval_ms,
            :key_req_options
          ],
          do: Application.delete_env(:gateway, key)
    end)

    start_supervised!(Gateway.Keys)
    socket = connected_socket()
    Keys.put_all([])
    assert_receive {:disconnected, ^socket}, 5_000

    row = %{
      "keyId" => @id,
      "hash" => Keys.hash(@raw),
      "status" => "active",
      "accountStatus" => "active",
      "limits" => %{"ws" => 1, "subs" => 5}
    }

    Keys.put_all([row])
    socket = connected_socket()
    assert_receive {:disconnected, ^socket}, 5_000
    assert {:error, :auth_unavailable} = Keys.verify(@raw)
  end

  defp connected_socket do
    parent = self()

    pid =
      spawn(fn ->
        {:ok, state} =
          GatewayWeb.StreamSocket.connect(%{
            endpoint: GatewayWeb.Endpoint,
            transport: :websocket,
            options: [serializer: [{Phoenix.Socket.V2.JSONSerializer, "~> 2.0.0"}]],
            params: %{"api_key" => @raw, "vsn" => "2.0.0"},
            connect_info: %{}
          })

        {:ok, state} = GatewayWeb.StreamSocket.init(state)
        send(parent, {:connected, self()})

        receive do
          message ->
            {:stop, {:shutdown, :disconnected}, _} =
              GatewayWeb.StreamSocket.handle_info(message, state)

            send(parent, {:disconnected, self()})
        end
      end)

    assert_receive {:connected, ^pid}, 5_000
    pid
  end

  test "key synchronization recovers after a worker exception" do
    parent = self()
    attempts = :atomics.new(1, [])

    settings = [
      convex_site_url: "http://stub",
      gateway_sync_secret: "test",
      key_sync_interval_ms: 10
    ]

    saved = for {key, _} <- settings, do: {key, Application.get_env(:gateway, key)}
    saved = [{:key_req_options, Application.get_env(:gateway, :key_req_options)} | saved]
    for {key, value} <- settings, do: Application.put_env(:gateway, key, value)

    Application.put_env(:gateway, :key_req_options,
      plug: fn conn ->
        attempt = :atomics.add_get(attempts, 1, 1)
        send(parent, {:sync_attempt, attempt})
        if attempt == 1, do: raise("transient worker failure")

        conn
        |> Plug.Conn.put_resp_header("content-type", "application/json")
        |> Plug.Conn.resp(200, Jason.encode!(%{"keys" => []}))
      end
    )

    on_exit(fn ->
      for {key, value} <- saved do
        if is_nil(value),
          do: Application.delete_env(:gateway, key),
          else: Application.put_env(:gateway, key, value)
      end
    end)

    start_supervised!(Keys)
    assert_receive {:sync_attempt, 1}, 5_000
    assert_receive {:sync_attempt, 2}, 5_000
  end

  test "functions_enabled is kept per account by every snapshot" do
    row = fn id, account, enabled, status, account_status ->
      %{
        "keyId" => id,
        "hash" => Keys.hash(id),
        "status" => status,
        "accountStatus" => account_status,
        "accountId" => account,
        "functionsEnabled" => enabled,
        "limits" => %{"ws" => 1, "subs" => 5}
      }
    end

    a1 = "1111111111111111"
    a2 = "2222222222222222"
    b1 = "3333333333333333"
    enabled = fn account -> Keys.functions_enabled(account) end

    Keys.put_all([
      row.(a1, "acct-a", true, "active", "active"),
      row.(a2, "acct-a", false, "active", "active"),
      row.(b1, "acct-b", true, "active", "active")
    ])

    assert {enabled.("acct-a"), enabled.("acct-b"), enabled.("acct-c")} ==
             {{:ok, true}, {:ok, true}, {:ok, false}}

    # The only enabled key of acct-a is revoked: its other key does not count.
    Keys.put_all([
      row.(a1, "acct-a", true, "revoked", "active"),
      row.(a2, "acct-a", false, "active", "active"),
      row.(b1, "acct-b", true, "active", "active")
    ])

    assert {enabled.("acct-a"), enabled.("acct-b")} == {{:ok, false}, {:ok, true}}

    Keys.put_all([
      row.(a1, "acct-a", true, "active", "suspended"),
      row.(b1, "acct-b", true, "active", "active")
    ])

    assert enabled.("acct-a") == {:ok, false}

    # A key moved to another account; acct-b's key removed.
    Keys.put_all([row.(a1, "acct-c", true, "active", "active")])

    assert {enabled.("acct-a"), enabled.("acct-b"), enabled.("acct-c")} ==
             {{:ok, false}, {:ok, false}, {:ok, true}}

    # An invalid snapshot changes nothing.
    assert {:error, :invalid_snapshot} = Keys.put_all([%{"keyId" => "bad"}])
    assert enabled.("acct-c") == {:ok, true}
    Keys.put_all([])
    assert enabled.("acct-c") == {:ok, false}
  end
end
