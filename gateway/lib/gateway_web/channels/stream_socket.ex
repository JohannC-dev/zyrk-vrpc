defmodule GatewayWeb.StreamSocket do
  @moduledoc """
  WebSocket `/v1/stream?api_key=thk_...` (protocole Phoenix Channels v2).

  * `trades:<mint>` : opérations publiées (finalisées) d'un token explicitement
    demandé. Il n'existe pas de canal « tous les trades ».
  * `signals` : abonnements de seuil (`subscribe` / `unsubscribe`), liés à la
    connexion ; à la reconnexion le client doit les recréer, sans replay.
  * Message `status` `{upstream: available|unavailable}` sur chaque canal.

  Une révocation synchronisée ferme les connexions concernées. Si la dernière
  synchronisation devient trop ancienne, toutes les connexions sont fermées.
  """
  # No connect log: its parameters are the API key (`api_key=thk_…`).
  use Phoenix.Socket, log: false

  channel("trades:*", GatewayWeb.TradesChannel)
  channel("signals", GatewayWeb.SignalsChannel)
  channel("functions", GatewayWeb.FunctionsChannel)

  @impl true
  def connect(%{"api_key" => raw}, socket, _info) do
    with {:ok, key} <- Gateway.Keys.verify(raw),
         :ok <- Gateway.Connections.open(key["keyId"], self(), Gateway.RateLimit.limit(key, "ws")) do
      {:ok, assign(socket, key: key)}
    else
      _ -> :error
    end
  end

  def connect(_, _, _), do: :error

  @impl true
  def id(socket), do: "key:" <> socket.assigns.key["keyId"]
end
