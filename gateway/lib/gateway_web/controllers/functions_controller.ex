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
          {:ok, %{status: status, body: body} = response} when is_binary(body) ->
            if binary_type?(response) do
              # History exports (`/functions/history/...`): passed through
              # undecoded, and charged by size on top of the request.
              charge_export(key, segments, byte_size(body))

              conn
              |> put_resp_header("cache-control", "no-store")
              |> pass_header(response, "x-zyrk-export-usage")
              |> put_resp_content_type(content_type(response), nil)
              |> send_resp(status, body)
            else
              conn |> put_status(status) |> json(decode(body))
            end

          {:ok, %{status: status, body: body}} ->
            conn |> put_status(status) |> json(body)

          {:error, _} ->
            conn |> put_status(503) |> json(%{error: "functions_unavailable"})
        end
    end
  end

  # One extra request per started MiB of an export answer: an hour of a busy
  # token costs what it weighs, not a single request.
  @export_unit 1_048_576

  @doc false
  def export_cost(bytes), do: div(bytes, @export_unit)

  defp charge_export(key, ["history" | _], bytes) do
    extra = export_cost(bytes)
    id = key["keyId"]
    if extra > 0 and is_binary(id), do: Gateway.Usage.incr(id, :requests, extra)
    :ok
  end

  defp charge_export(_, _, _), do: :ok

  defp content_type(response) do
    case Req.Response.get_header(response, "content-type") do
      [ct | _] -> ct
      _ -> "application/octet-stream"
    end
  end

  defp binary_type?(response) do
    ct = content_type(response)

    String.starts_with?(ct, "application/vnd.zyrk.") or
      String.starts_with?(ct, "application/octet-stream")
  end

  defp pass_header(conn, response, name) do
    case Req.Response.get_header(response, name) do
      [v | _] -> put_resp_header(conn, name, v)
      _ -> conn
    end
  end

  defp decode(body) do
    case Jason.decode(body) do
      {:ok, v} -> v
      _ -> %{error: "upstream_error"}
    end
  end
end
