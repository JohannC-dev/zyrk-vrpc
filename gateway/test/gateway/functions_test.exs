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

  test "the user proxy cannot reach funrun's admin snapshot" do
    parent = self()

    Application.put_env(:gateway, :functions_req_options,
      plug: fn req ->
        send(parent, {:forwarded, req.request_path, get_req_header(req, "x-functions-account")})
        req |> put_resp_content_type("application/json") |> resp(404, ~s({"error":"not_found"}))
      end
    )

    call = fn path ->
      conn(:get, path)
      |> put_req_header("authorization", "Bearer " <> @raw)
      |> GatewayWeb.Router.call(GatewayWeb.Router.init([]))
    end

    # Always under /v1/ and with the caller's account: funrun answers 404.
    assert call.("/v1/functions/admin/snapshot").status == 404
    assert_receive {:forwarded, "/v1/admin/snapshot", ["account1"]}
    # No way out of /v1/.
    assert call.("/v1/functions/..%2Fadmin/snapshot").status == 400
    assert call.("/v1/functions/%2E%2E/admin/snapshot").status == 400
    refute_received {:forwarded, _, _}
  end
end
