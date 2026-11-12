defmodule GatewayWeb.StreamSocket do
  @moduledoc """
  WebSocket `/v1/stream?api_key=thk_...` (protocole Phoenix Channels v2).

  * `trades:<mint>` : opérations publiées (finalisées) d'un token explicitement
    demandé. Il n'existe pas de canal « tous les trades ».
  * `signals` : abonnements de seuil (`subscribe` / `unsubscribe`), liés à la
    connexion ; à la reconnexion le client doit les recréer, sans replay.
  * Message `status` `{upstream: available|unavailable}` sur chaque canal.

  Une révocation synchronisée ferme les connexions concernées (code 1000), de
  même qu'une clé passée à un autre compte (le client se reconnecte avec ses
  droits actuels ; la réponse au join `functions` nomme le compte). Avec
  `on_refusal=close`, une clé invalide est refusée par une fermeture 4401
  (`key_suspended` : 4403) au lieu d'un 403 illisible pour un client
  WebSocket. Une limite `ws`/`subs` abaissée ne ferme que ce qui la dépasse :
  les connexions les plus récentes au-delà de `ws`, celles qui tiennent plus
  de `subs` abonnements. Si la dernière synchronisation devient trop
  ancienne, toutes les connexions sont fermées.
  """
  # No connect log: its parameters are the API key (`api_key=thk_…`).
  use Phoenix.Socket, log: false

  channel("trades:*", GatewayWeb.TradesChannel)
  channel("signals", GatewayWeb.SignalsChannel)
  channel("functions", GatewayWeb.FunctionsChannel)

  # The socket subscribes to its key's topic *before* it verifies the key:
  # a sync that changes the key after the check broadcasts to this process,
  # whose message waits in its mailbox and closes the socket as soon as it
  # runs. Subscribed after the check, a change in between would reach nobody
  # and the socket would hold one of the key's `ws` slots until it joins.
  # `id/1` is nil so that Phoenix does not subscribe a second time; a
  # refused connect unsubscribes (the process goes on serving HTTP).
  #
  # A refused connect is an HTTP 403 on the upgrade, which a WebSocket client
  # cannot read (to it, a 403 is a network failure). With `on_refusal=close`
  # a key known to be invalid (`invalid_key`, `key_suspended`, from an
  # up-to-date key table only) is instead accepted and closed at once by
  # `init/1` with close code 4401 or 4403, holding no slot and joining
  # nothing. Every other refusal stays a 403: a stale or not yet loaded key
  # table (`auth_unavailable`, a starting gateway), the `ws` limit.
  @impl true
  def connect(%{"api_key" => raw} = params, socket, _info) do
    case admit(raw) do
      {:ok, key} ->
        {:ok, assign(socket, key: key)}

      {:error, code} when code in [:invalid_key, :key_suspended] ->
        if params["on_refusal"] == "close", do: {:ok, assign(socket, refused: code)}, else: :error

      _ ->
        :error
    end
  end

  def connect(_, _, _), do: :error

  defp admit(raw) do
    with {:ok, id} <- key_id(raw) do
      topic = topic(id)
      :ok = GatewayWeb.Endpoint.subscribe(topic)

      with {:ok, key} <- Gateway.Keys.verify(raw),
           :ok <-
             Gateway.Connections.open(key["keyId"], self(), Gateway.RateLimit.limit(key, "ws")) do
        {:ok, key}
      else
        refused ->
          GatewayWeb.Endpoint.unsubscribe(topic)
          flush(topic)
          refused
      end
    end
  end

  # A malformed key: `verify/1` refuses it, `auth_unavailable` first while
  # the table is not fresh (no invalid-key close from a starting gateway).
  defp key_id(raw) do
    case Gateway.Keys.key_id(raw) do
      {:ok, id} -> {:ok, id}
      :error -> Gateway.Keys.verify(raw)
    end
  end

  @close_codes %{invalid_key: 4401, key_suspended: 4403}

  # A socket accepted only to be refused (`on_refusal=close`): closed before
  # any frame of the client is read.
  defoverridable init: 1

  @impl true
  def init({_, %Phoenix.Socket{assigns: %{refused: code}}} = state),
    do: {:stop, :normal, Map.fetch!(@close_codes, code), state}

  def init(state), do: super(state)

  defp topic(id), do: "key:" <> id

  defp flush(topic) do
    receive do
      %Phoenix.Socket.Broadcast{topic: ^topic} -> flush(topic)
    after
      0 -> :ok
    end
  end

  # nil: the key's topic is subscribed by `connect/3` (see above).
  @impl true
  def id(_socket), do: nil

  @doc """
  The socket's key as the key table has it now (`Gateway.Keys.current/2`),
  for channel joins and the functions stream. A socket whose key no longer
  covers what it was opened with is closed, as a key sync would close it.
  """
  def current_key(socket) do
    case Gateway.Keys.current(socket.assigns.key) do
      {:ok, key} ->
        {:ok, key}

      :error ->
        close(socket)
        :error
    end
  end

  @doc "Closes the client connection of `socket` (the same close as a revocation)."
  def close(socket),
    do:
      send(socket.transport_pid, %Phoenix.Socket.Broadcast{
        topic: topic(socket.assigns.key["keyId"]),
        event: "disconnect",
        payload: %{}
      })
end
