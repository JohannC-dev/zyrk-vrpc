defmodule GatewayWeb.FunrunAdminTest do
  use ExUnit.Case, async: false
  import Plug.Test
  import Plug.Conn

  @secret String.duplicate("s", 32)
  @token String.duplicate("t", 32)
  @raw "thk_fedcba9876543210_" <> String.duplicate("b", 64)

  setup do
    for {k, v} <- [
          funrun_admin_secret: @secret,
          gateway_sync_secret: String.duplicate("g", 32),
          functions_url: "http://funrun",
          functions_token: @token
        ],
        do: Application.put_env(:gateway, k, v)

    on_exit(fn ->
      for k <- [
            :funrun_admin_secret,
            :gateway_sync_secret,
            :functions_url,
            :functions_token,
            :funrun_admin_req_options
          ],
          do: Application.delete_env(:gateway, k)
    end)
  end

  defp call(authorization) do
    conn(:get, "/internal/funrun/snapshot")
    |> then(&if(authorization, do: put_req_header(&1, "authorization", authorization), else: &1))
    |> GatewayWeb.Router.call(GatewayWeb.Router.init([]))
  end

  defp funrun(answer) do
    parent = self()

    Application.put_env(:gateway, :funrun_admin_req_options,
      plug: fn req ->
        send(
          parent,
          {:asked, req.request_path, get_req_header(req, "authorization"),
           get_req_header(req, "x-functions-account")}
        )

        answer.(req)
      end
    )
  end

  test "relays the snapshot to the sync secret only" do
    funrun(fn req ->
      req |> put_resp_content_type("application/json") |> resp(200, ~s({"schema":1}))
    end)

    assert call(nil).status == 401
    assert call("Bearer " <> @raw).status == 401
    assert call("Bearer " <> String.duplicate("x", 32)).status == 401
    # The key sync secret does not open the admin view.
    assert call("Bearer " <> String.duplicate("g", 32)).status == 401
    refute_received {:asked, _, _, _}
    ok = call("Bearer " <> @secret)
    assert ok.status == 200
    assert Jason.decode!(ok.resp_body) == %{"schema" => 1}
    assert get_resp_header(ok, "cache-control") == ["no-store"]
    assert_received {:asked, "/admin/snapshot", ["Bearer " <> @token], []}
  end

  test "a funrun that does not answer is reported as such" do
    funrun(fn req -> resp(req, 502, "") end)
    down = call("Bearer " <> @secret)
    assert down.status == 503

    assert Jason.decode!(down.resp_body) == %{
             "error" => "funrun_unreachable",
             "reason" => "http_502"
           }

    funrun(fn req -> resp(req, 200, String.duplicate("x", 1_048_577)) end)
    assert Jason.decode!(call("Bearer " <> @secret).resp_body)["reason"] == "snapshot_too_large"
  end
end
