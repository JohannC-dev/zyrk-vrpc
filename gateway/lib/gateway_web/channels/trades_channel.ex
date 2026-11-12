defmodule GatewayWeb.TradesChannel do
  @moduledoc "Streaming des opérations finalisées d'un token demandé explicitement."
  use Phoenix.Channel

  @impl true
  def join("trades:" <> mint, _params, socket) do
    case GatewayWeb.StreamSocket.current_key(socket) do
      {:ok, key} -> join_token(mint, key, socket)
      :error -> {:error, %{reason: "unauthorized"}}
    end
  end

  defp join_token(mint, key, socket) do
    cond do
      not Gateway.Address.valid?(mint) ->
        {:error, %{reason: "invalid_mint"}}

      Gateway.Connections.subscribe(
        socket.transport_pid,
        self(),
        Gateway.RateLimit.limit(key, "subs")
      ) != :ok ->
        {:error, %{reason: "too_many_subscriptions"}}

      true ->
        Phoenix.PubSub.subscribe(Gateway.PubSub, "token:" <> mint)
        Phoenix.PubSub.subscribe(Gateway.PubSub, "system")

        {:ok, %{mint: mint, upstream: Gateway.EventPoller.status()["upstream"], replay: false},
         assign(socket, :mint, mint)}
    end
  end

  @impl true
  def handle_info({:op, ev}, socket) do
    Gateway.Usage.incr(socket.assigns.key["keyId"], :ws_messages)
    push(socket, "trade", Map.drop(ev.raw, ["signalEligible", "sinceCreationComplete"]))
    {:noreply, socket}
  end

  def handle_info({:upstream, s}, socket) do
    push(socket, "status", %{upstream: s})
    {:noreply, socket}
  end
end
