defmodule GatewayWeb.Plugs.ApiKey do
  @moduledoc "Authentifie la clé (cache local) puis applique les quotas."
  import Plug.Conn

  def init(o), do: o

  def call(conn, _) do
    raw =
      case get_req_header(conn, "authorization") do
        ["Bearer " <> k | _] -> k
        _ -> List.first(get_req_header(conn, "x-api-key")) || ""
      end

    with {:ok, key} <- Gateway.Keys.verify(raw),
         :ok <- Gateway.RateLimit.hit(key) do
      Gateway.Usage.incr(key["keyId"], :requests)
      assign(conn, :api_key, key)
    else
      {:error, code, retry} ->
        conn |> put_resp_header("retry-after", Integer.to_string(retry)) |> deny(429, code, raw)

      {:error, :auth_unavailable} ->
        conn |> put_resp_header("retry-after", "15") |> deny(503, :auth_unavailable, raw)

      {:error, code} ->
        deny(conn, 401, code, raw)
    end
  end

  defp deny(conn, status, code, raw) do
    case String.split(raw, "_", parts: 3) do
      ["thk", id, _] -> if status == 429, do: Gateway.Usage.incr(id, :rejected)
      _ -> :ok
    end

    conn
    |> put_resp_content_type("application/json")
    |> send_resp(status, Jason.encode!(%{error: code}))
    |> halt()
  end
end
