defmodule GatewayWeb.FunctionsController do
  use Phoenix.Controller, formats: [:json]
  import Plug.Conn

  def account(conn, %{"account" => account}) do
    secret = Application.get_env(:gateway, :functions_token)
    supplied = List.first(get_req_header(conn, "authorization")) || ""

    if is_binary(secret) and byte_size(secret) >= 32 and
         Plug.Crypto.secure_compare(supplied, "Bearer " <> secret) do
      case Gateway.Keys.functions_enabled(account) do
        {:ok, enabled} ->
          json(conn, %{enabled: enabled})

        {:error, :auth_unavailable} ->
          conn |> put_status(503) |> json(%{error: "auth_unavailable"})
      end
    else
      conn |> put_status(401) |> json(%{error: "unauthorized"})
    end
  end

  def proxy(conn, %{"path" => segments}) do
    conn = fetch_query_params(conn)
    key = conn.assigns.api_key
    base = Application.get_env(:gateway, :functions_url)
    secret = Application.get_env(:gateway, :functions_token)

    cond do
      key.functions_enabled != true or not is_binary(key.account_id) ->
        conn |> put_status(403) |> json(%{error: "functions_disabled"})

      not is_binary(base) or not is_binary(secret) ->
        conn |> put_status(503) |> json(%{error: "functions_unavailable"})

      Enum.any?(segments, &(not Regex.match?(~r/^[A-Za-z0-9_:-]{1,128}$/, &1))) ->
        conn |> put_status(400) |> json(%{error: "invalid_path"})

      true ->
        request = [
          method: conn.method,
          url: base <> "/v1/" <> Enum.join(segments, "/"),
          auth: {:bearer, secret},
          headers: [{"x-functions-account", key.account_id}],
          params: conn.query_params,
          receive_timeout: 30_000,
          retry: false,
          redirect: false
        ]

        request =
          if conn.method in ["POST", "PUT", "PATCH"],
            do: Keyword.put(request, :json, conn.body_params),
            else: request

        case Req.request(
               Keyword.merge(request, Application.get_env(:gateway, :functions_req_options, []))
             ) do
          {:ok, %{status: status, body: body}} -> conn |> put_status(status) |> json(body)
          {:error, _} -> conn |> put_status(503) |> json(%{error: "functions_unavailable"})
        end
    end
  end
end
