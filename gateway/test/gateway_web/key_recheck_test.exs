defmodule GatewayWeb.KeyRecheckTest do
  @moduledoc """
  Every authenticated answer is decided against the key table as it is when
  it goes out: here the history data API, whose upstream call changes the
  key while the request runs.
  """
  use ExUnit.Case, async: false
  import Plug.Test
  import Plug.Conn
  alias Gateway.Keys

  @id "4ec4ec4ec4ec4ec1"
  @raw "thk_" <> @id <> "_" <> String.duplicate("a", 64)
  @mint "3pc8Smp5Cg6xbAPe4NfBhQgE6dJe77DTFBJEJPiRpump"

  defp rows(changes \\ %{}) do
    [
      Map.merge(
        %{
          "keyId" => @id,
          "hash" => Keys.hash(@raw),
          "status" => "active",
          "accountStatus" => "active",
          "accountId" => "account-recheck",
          "limits" => %{"rpm" => 1000, "daily" => 10_000, "ws" => 1, "subs" => 5}
        },
        changes
      )
    ]
  end

  setup do
    previous =
      {Application.get_env(:gateway, :rust_url), Application.get_env(:gateway, :rust_req_options)}

    Application.put_env(:gateway, :rust_url, "http://rust")

    on_exit(fn ->
      {url, options} = previous

      for {key, value} <- [rust_url: url, rust_req_options: options] do
        if value,
          do: Application.put_env(:gateway, key, value),
          else: Application.delete_env(:gateway, key)
      end
    end)

    Keys.put_all(rows())
    Gateway.RateLimit.forget(@id)
    :ok
  end

  defp totals(sync) do
    Application.put_env(:gateway, :rust_req_options,
      plug: fn conn ->
        sync.()

        conn
        |> put_resp_header("x-contract-version", "3")
        |> put_resp_content_type("application/json")
        |> resp(200, ~s({"cumulativeRaw":"1"}))
      end
    )

    conn(:get, "/v1/tokens/#{@mint}/totals")
    |> put_req_header("authorization", "Bearer " <> @raw)
    |> GatewayWeb.Router.call(GatewayWeb.Router.init([]))
  end

  test "a history answer is refused when the key changed while it ran" do
    for {sync, status, code} <- [
          {fn -> Keys.put_all([]) end, 401, "invalid_key"},
          {fn -> Keys.put_all(rows(%{"status" => "revoked"})) end, 401, "invalid_key"},
          {fn -> Keys.put_all(rows(%{"accountStatus" => "suspended"})) end, 401, "key_suspended"},
          {fn -> Keys.put_all(rows(%{"accountId" => "another"})) end, 409, "key_changed"},
          {fn -> Keys.put_all(rows(), System.system_time(:millisecond) - 3_600_000) end, 503,
           "auth_unavailable"}
        ] do
      Keys.put_all(rows())
      result = totals(sync)
      assert result.status == status
      assert Jason.decode!(result.resp_body) == %{"error" => code}
      assert get_resp_header(result, "cache-control") == ["no-store"]
    end
  end

  test "a history answer goes out unchanged when the key's rights did not change" do
    result =
      totals(fn ->
        Keys.put_all(rows(%{"limits" => %{"rpm" => 1, "daily" => 1, "ws" => 0, "subs" => 0}}))
      end)

    assert result.status == 200
    assert Jason.decode!(result.resp_body) == %{"cumulativeRaw" => "1"}
  end
end
