defmodule GatewayWeb.HistoryController do
  @moduledoc """
  API publique historique. Les paramètres sont filtrés par liste blanche puis
  transmis à l'API privée Rust, qui porte les curseurs, la couverture et le
  plafonnement de taille de page (1000).
  """
  use Phoenix.Controller, formats: [:json]

  @window ~w(since_ms until_ms limit cursor allow_partial)
  @mint ~r/^[1-9A-HJ-NP-Za-km-z]{32,44}$/

  def token_operations(conn, %{"mint" => m} = p),
    do: proxy(conn, m, "/internal/v1/tokens/#{m}/operations", p, @window)

  def token_totals(conn, %{"mint" => m} = p),
    do: proxy(conn, m, "/internal/v1/tokens/#{m}/totals", p, ~w(quote))

  def wallet_buys(conn, %{"wallet" => w} = p),
    do: proxy(conn, w, "/internal/v1/wallets/#{w}/buys", p, @window)

  def volume_search(conn, p),
    do:
      proxy(
        conn,
        nil,
        "/internal/v1/volume/search",
        p,
        ~w(since until min max currency quote limit cursor allow_partial)
      )

  defp proxy(conn, addr, path, params, allowed) do
    if addr && not Regex.match?(@mint, addr) do
      conn |> put_status(400) |> json(%{error: "invalid_address"})
    else
      case Gateway.Rust.get(path, Map.take(params, allowed)) do
        {:ok, status, body} when status in [200, 400, 404, 409, 410] ->
          conn |> put_status(status) |> json(body)

        {:ok, 503, _} ->
          unavailable(conn)

        {:ok, _, _} ->
          conn |> put_status(502) |> json(%{error: "upstream_error"})

        {:error, {:contract_mismatch, v}} ->
          conn |> put_status(502) |> json(%{error: "upstream_contract_mismatch", contract: v})

        {:error, _} ->
          unavailable(conn)
      end
    end
  end

  defp unavailable(conn) do
    conn
    |> put_resp_header("retry-after", "5")
    |> put_status(503)
    |> json(%{
      error: "history_unavailable",
      detail: "history service restarting or unreachable; retry later"
    })
  end
end
