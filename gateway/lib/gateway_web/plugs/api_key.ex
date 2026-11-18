defmodule GatewayWeb.Plugs.ApiKey do
  @moduledoc """
  Authentifie la clé (cache local) puis applique la limite de débit
  (`Gateway.RateLimit` : 30 requêtes par seconde par compte).

  A response is decided against the key table as it is when the response
  goes out, not only when the request came in: `recheck/1` runs before
  every response head (`register_before_send`) and, for streamed bodies,
  before every chunk (`GatewayWeb.FunctionsController`). A request whose key
  was revoked, moved to another account, or lost Functions (on the
  Functions routes) meanwhile is answered with the refusal instead
  (`refuse/2`).
  """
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
      conn
      |> assign(:api_key, key)
      |> register_before_send(&recheck_head/1)
    else
      {:error, code, retry} ->
        Gateway.Usage.incr(key_id(raw), :rejected)
        conn |> put_resp_header("retry-after", Integer.to_string(retry)) |> deny(429, code, raw)

      {:error, :auth_unavailable} ->
        conn |> put_resp_header("retry-after", "15") |> deny(503, :auth_unavailable, raw)

      {:error, code} ->
        deny(conn, 401, code, raw)
    end
  end

  @doc """
  Marks `conn` as a Functions route: `recheck/1` then also requires the
  key's Functions access (`functions_enabled` and an account).
  """
  def functions_route(conn), do: put_private(conn, __MODULE__, :functions)

  @doc """
  Whether the request's key, as the table has it now, still grants what the
  request was admitted for: `:ok` or `{:refused, code}`. A keyed lookup
  (`Gateway.Keys.check/1`).
  """
  def recheck(conn) do
    case Gateway.Keys.check(conn.assigns.api_key) do
      {:ok, key} ->
        if conn.private[__MODULE__] != :functions or
             (key.functions_enabled == true and is_binary(key.account_id)),
           do: :ok,
           else: {:refused, :functions_disabled}

      {:error, code} ->
        {:refused, code}
    end
  end

  @doc """
  The refusal of a request whose key changed while it ran, in place of its
  answer: what a new request with the key would be told (`401 invalid_key`,
  `401 key_suspended`, `503 auth_unavailable`, `403 functions_disabled`),
  or `409 key_changed` when the key now belongs to another account.
  Funrun's headers set on the answer (etag, metadata, …) are dropped.
  """
  def refuse(conn, code) do
    conn
    |> Map.put(
      :resp_headers,
      Enum.filter(conn.resp_headers, &(elem(&1, 0) in ["x-request-id", "connection"]))
    )
    |> put_resp_header("cache-control", "no-store")
    |> then(
      &if(code == :auth_unavailable, do: put_resp_header(&1, "retry-after", "15"), else: &1)
    )
    |> put_resp_content_type("application/json")
    |> resp(status(code), Jason.encode!(%{error: code}))
  end

  defp status(:auth_unavailable), do: 503
  defp status(:functions_disabled), do: 403
  defp status(:key_changed), do: 409
  defp status(_), do: 401

  # Before the head of every authenticated response. A streamed body
  # (`send_chunked`) is checked by its relay before it starts, then at each
  # chunk.
  defp recheck_head(%Plug.Conn{state: :set} = conn) do
    case recheck(conn) do
      :ok -> conn
      {:refused, code} -> refuse(conn, code)
    end
  end

  defp recheck_head(conn), do: conn

  defp key_id(raw), do: raw |> String.split("_", parts: 3) |> Enum.at(1)

  defp deny(conn, status, code, _raw) do
    conn
    |> put_resp_content_type("application/json")
    |> send_resp(status, Jason.encode!(%{error: code}))
    |> halt()
  end
end
