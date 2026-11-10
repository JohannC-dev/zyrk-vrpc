defmodule GatewayWeb.FunrunAdminController do
  @moduledoc """
  Relays funrun's admin snapshot (`GET /admin/snapshot` on the internal
  network) to the dashboard's Convex action, only when an admin has the page
  open. Authenticated with `GATEWAY_SYNC_SECRET` (the secret the gateway
  already shares with Convex, here in the other direction); an API key never
  gets in. funrun's snapshot is bounded (top accounts, last incidents); the
  relay refuses anything larger than #{div(1_048_576, 1024)} KiB.
  """
  use Phoenix.Controller, formats: [:json]
  import Plug.Conn

  @max_bytes 1_048_576

  def snapshot(conn, _params) do
    secret = Application.get_env(:gateway, :gateway_sync_secret)
    supplied = List.first(get_req_header(conn, "authorization")) || ""

    cond do
      not (is_binary(secret) and byte_size(secret) >= 32 and
               Plug.Crypto.secure_compare(supplied, "Bearer " <> secret)) ->
        conn |> put_status(401) |> json(%{error: "unauthorized"})

      true ->
        conn = put_resp_header(conn, "cache-control", "no-store")

        case fetch() do
          {:ok, body} ->
            conn |> put_resp_content_type("application/json") |> send_resp(200, body)

          {:error, reason} ->
            conn |> put_status(503) |> json(%{error: "funrun_unreachable", reason: reason})
        end
    end
  end

  defp fetch do
    base = Application.get_env(:gateway, :functions_url)
    token = Application.get_env(:gateway, :functions_token)

    if is_binary(base) and is_binary(token) do
      request(base, token)
    else
      {:error, "functions_not_configured"}
    end
  end

  defp request(base, token) do
    # No account header: funrun serves the snapshot only without one.
    case Req.get(
           [
             url: base <> "/admin/snapshot",
             auth: {:bearer, token},
             receive_timeout: 5_000,
             connect_options: [timeout: 3_000],
             retry: false,
             redirect: false,
             decode_body: false
           ] ++ Application.get_env(:gateway, :funrun_admin_req_options, [])
         ) do
      {:ok, %{status: 200, body: body}} when is_binary(body) and byte_size(body) <= @max_bytes ->
        {:ok, body}

      {:ok, %{status: 200}} ->
        {:error, "snapshot_too_large"}

      {:ok, %{status: status}} ->
        {:error, "http_#{status}"}

      {:error, %{reason: reason}} ->
        {:error, reason |> inspect() |> String.slice(0, 80)}

      {:error, error} ->
        {:error, error |> inspect() |> String.slice(0, 80)}
    end
  rescue
    error -> {:error, error |> Exception.message() |> String.slice(0, 80)}
  end
end
