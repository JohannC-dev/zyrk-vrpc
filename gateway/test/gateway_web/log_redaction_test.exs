defmodule GatewayWeb.LogRedactionTest do
  use ExUnit.Case, async: false
  import ExUnit.CaptureLog
  import Phoenix.ChannelTest
  import Plug.Test
  import Plug.Conn, only: [put_req_header: 3]
  @endpoint GatewayWeb.Endpoint

  @id "1a2b3c4d5e6f7a8b"
  @raw "thk_" <> @id <> "_" <> String.duplicate("d", 64)

  setup do
    level = Logger.level()
    Logger.configure(level: :debug)
    on_exit(fn -> Logger.configure(level: level) end)

    Gateway.Keys.put_all([
      %{
        "keyId" => @id,
        "hash" => Gateway.Keys.hash(@raw),
        "status" => "active",
        "accountStatus" => "active",
        "accountId" => "account-log",
        "limits" => %{"rpm" => 100, "daily" => 1000, "ws" => 2, "subs" => 5}
      }
    ])

    :ok
  end

  test "the API key of a WebSocket connection is never logged" do
    log =
      capture_log([level: :debug], fn ->
        assert {:ok, _socket} = connect(GatewayWeb.StreamSocket, %{"api_key" => @raw})
        # A wrong key too (it may be a real key of another service).
        assert :error = connect(GatewayWeb.StreamSocket, %{"api_key" => @raw <> "x"})
      end)

    refute log =~ "thk_"
  end

  test "an API key in a query string is filtered from request logs" do
    log =
      capture_log([level: :debug], fn ->
        conn(
          :get,
          "/v1/tokens/So11111111111111111111111111111111111111112/info?api_key=#{@raw}&token=#{@raw}"
        )
        |> put_req_header("authorization", "Bearer " <> @raw)
        |> GatewayWeb.Endpoint.call(GatewayWeb.Endpoint.init([]))
      end)

    refute log =~ "thk_"
  end
end
