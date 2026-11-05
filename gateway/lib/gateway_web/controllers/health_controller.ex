defmodule GatewayWeb.HealthController do
  @moduledoc """
  Liveness : le processus répond. Readiness : le cache de clés est frais
  (sinon toute requête serait refusée). L'indisponibilité de Rust n'empêche
  pas la readiness : Phoenix reste joignable et répond 503 explicites.
  """
  use Phoenix.Controller, formats: [:json]

  def live(conn, _), do: json(conn, %{status: "alive"})

  def ready(conn, _) do
    keys_fresh =
      match?(
        {:error, :invalid_key},
        Gateway.Keys.verify("thk_probe_" <> String.duplicate("0", 32))
      )

    upstream = Gateway.EventPoller.status()["upstream"]
    body = %{ready: keys_fresh, keysFresh: keys_fresh, upstream: upstream}
    conn |> put_status(if(keys_fresh, do: 200, else: 503)) |> json(body)
  end
end
