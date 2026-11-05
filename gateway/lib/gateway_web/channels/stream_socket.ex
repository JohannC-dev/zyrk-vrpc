defmodule GatewayWeb.StreamSocket do
  @moduledoc """
  WebSocket `/v1/stream?api_key=thk_...` (protocole Phoenix Channels v2).

  * `trades:<mint>` : opérations publiées (finalisées) d'un token explicitement
    demandé. Il n'existe pas de canal « tous les trades ».
  * `signals` : abonnements de seuil (`subscribe` / `unsubscribe`), liés à la
    connexion ; à la reconnexion le client doit les recréer, sans replay.
  * Message `status` `{upstream: available|unavailable}` sur chaque canal.

  La clé est revérifiée périodiquement ; une clé révoquée ferme la connexion
  au plus tard au contrôle suivant (30 s) après la synchronisation.
  """
  use Phoenix.Socket

  channel("trades:*", GatewayWeb.TradesChannel)
  channel("signals", GatewayWeb.SignalsChannel)

  @impl true
  def connect(%{"api_key" => raw}, socket, _info) do
    with {:ok, key} <- Gateway.Keys.verify(raw),
         :ok <- Gateway.RateLimit.ws_open(key) do
      GatewayWeb.StreamSocket.Guard.watch(key, raw)
      {:ok, assign(socket, key: key, raw_key: raw)}
    else
      _ -> :error
    end
  end

  def connect(_, _, _), do: :error

  @impl true
  def id(socket), do: "key:" <> socket.assigns.key["keyId"]

  defmodule Guard do
    @moduledoc "Libère le compteur WS et coupe la connexion si la clé devient invalide."
    def watch(key, raw) do
      transport = self()

      spawn(fn ->
        ref = Process.monitor(transport)
        loop(ref, transport, key, raw)
      end)
    end

    defp loop(ref, transport, key, raw) do
      receive do
        {:DOWN, ^ref, _, _, _} -> Gateway.RateLimit.ws_close(key)
      after
        30_000 ->
          case Gateway.Keys.verify(raw) do
            {:ok, _} ->
              loop(ref, transport, key, raw)

            _ ->
              Process.exit(transport, :shutdown)
              Gateway.RateLimit.ws_close(key)
          end
      end
    end
  end
end
