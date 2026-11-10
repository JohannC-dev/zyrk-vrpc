defmodule Gateway.FunctionsTest do
  use ExUnit.Case, async: false
  import Plug.Test
  import Plug.Conn
  alias Gateway.Keys

  @id "fedcba9876543210"
  @raw "thk_" <> @id <> "_" <> String.duplicate("b", 64)
  @token String.duplicate("t", 32)

  defp snapshot(enabled) do
    [
      %{
        "keyId" => @id,
        "hash" => Keys.hash(@raw),
        "status" => "active",
        "accountStatus" => "active",
        "accountId" => "account1",
        "functionsEnabled" => enabled,
        "limits" => %{"rpm" => 100, "daily" => 1000, "ws" => 1, "subs" => 5}
      }
    ]
  end

  setup do
    Keys.put_all(snapshot(true))
    Gateway.RateLimit.forget(@id)
    Application.put_env(:gateway, :functions_token, @token)
    Application.put_env(:gateway, :functions_url, "http://runtime")

    on_exit(fn ->
      for key <- [:functions_token, :functions_url, :functions_req_options],
          do: Application.delete_env(:gateway, key)
    end)

    :ok
  end

  test "flag changes and stale authorization deny background executions" do
    assert {:ok, true} = Keys.functions_enabled("account1")
    assert {:ok, false} = Keys.functions_enabled("another")
    Keys.put_all(snapshot(false))
    assert {:ok, false} = Keys.functions_enabled("account1")
    Keys.put_all(snapshot(true), System.system_time(:millisecond) - 3_600_000)
    assert {:error, :auth_unavailable} = Keys.functions_enabled("account1")
  end

  test "private account endpoint requires the runtime secret" do
    opts = GatewayWeb.Router.init([])
    denied = conn(:get, "/internal/functions/accounts/account1") |> GatewayWeb.Router.call(opts)
    assert denied.status == 401

    allowed =
      conn(:get, "/internal/functions/accounts/account1")
      |> put_req_header("authorization", "Bearer " <> @token)
      |> GatewayWeb.Router.call(opts)

    assert Jason.decode!(allowed.resp_body) == %{"enabled" => true}
  end

  test "public proxy replaces caller account and authorization headers" do
    Application.put_env(:gateway, :functions_req_options,
      plug: fn req ->
        assert get_req_header(req, "x-functions-account") == ["account1"]
        assert get_req_header(req, "authorization") == ["Bearer " <> @token]
        assert req.request_path == "/v1/programs"
        req |> put_resp_content_type("application/json") |> resp(200, "[]")
      end
    )

    result =
      conn(:get, "/v1/functions/programs")
      |> put_req_header("authorization", "Bearer " <> @raw)
      |> put_req_header("x-functions-account", "someone-else")
      |> GatewayWeb.Router.call(GatewayWeb.Router.init([]))

    assert result.status == 200
    Keys.put_all(snapshot(false))

    denied =
      conn(:get, "/v1/functions/programs")
      |> put_req_header("authorization", "Bearer " <> @raw)
      |> GatewayWeb.Router.call(GatewayWeb.Router.init([]))

    assert denied.status == 403
  end

  test "history exports pass through undecoded and cost one request per MiB" do
    body = "ZXH1" <> <<0, 0, 0, 0>> <> :binary.copy(<<7>>, 3 * 1_048_576 + 10)

    Application.put_env(:gateway, :functions_req_options,
      plug: fn req ->
        assert req.request_path ==
                 "/v1/history/token/3pc8Smp5Cg6xbAPe4NfBhQgE6dJe77DTFBJEJPiRpump"

        assert req.query_string =~ "since_ms=0"

        req
        |> put_resp_header("content-type", "application/vnd.zyrk.hour")
        |> put_resp_header("x-zyrk-export-usage", "bytes=1")
        |> resp(200, body)
      end
    )

    before = Gateway.Usage.today(@id, :requests)

    result =
      conn(
        :get,
        "/v1/functions/history/token/3pc8Smp5Cg6xbAPe4NfBhQgE6dJe77DTFBJEJPiRpump?since_ms=0&until_ms=1"
      )
      |> put_req_header("authorization", "Bearer " <> @raw)
      |> GatewayWeb.Router.call(GatewayWeb.Router.init([]))

    assert result.status == 200
    assert result.resp_body == body
    assert get_resp_header(result, "content-type") == ["application/vnd.zyrk.hour"]
    assert get_resp_header(result, "x-zyrk-export-usage") == ["bytes=1"]
    # The request itself, plus 3 MiB.
    assert Gateway.Usage.today(@id, :requests) == before + 4
  end

  test "JSON errors of the export route stay JSON" do
    Application.put_env(:gateway, :functions_req_options,
      plug: fn req ->
        req
        |> put_resp_content_type("application/json")
        |> resp(429, ~s({"error":{"code":"export_busy"},"retryAfterMs":1000}))
      end
    )

    result =
      conn(:get, "/v1/functions/history/token/3pc8Smp5Cg6xbAPe4NfBhQgE6dJe77DTFBJEJPiRpump")
      |> put_req_header("authorization", "Bearer " <> @raw)
      |> GatewayWeb.Router.call(GatewayWeb.Router.init([]))

    assert result.status == 429
    assert Jason.decode!(result.resp_body)["error"]["code"] == "export_busy"
    assert GatewayWeb.FunctionsController.export_cost(1_048_575) == 0
    assert GatewayWeb.FunctionsController.export_cost(2 * 1_048_576) == 2
  end
end
