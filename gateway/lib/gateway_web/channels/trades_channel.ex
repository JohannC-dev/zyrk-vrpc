defmodule GatewayWeb.TradesChannel do
  @moduledoc "Streaming des opérations finalisées d'un token demandé explicitement."
  use Phoenix.Channel

  @mint ~r/^[1-9A-HJ-NP-Za-km-z]{32,44}$/

  @impl true
  def join("trades:" <> mint, _params, socket) do
    cond do
      not Regex.match?(@mint, mint) ->
        {:error, %{reason: "invalid_mint"}}

      true ->
        Phoenix.PubSub.subscribe(Gateway.PubSub, "token:" <> mint)
        Phoenix.PubSub.subscribe(Gateway.PubSub, "system")

        {:ok, %{mint: mint, upstream: Gateway.Rust.status()["upstream"], replay: false},
         assign(socket, :mint, mint)}
    end
  end

  @impl true
  def handle_info({:op, ev}, socket) do
    Gateway.Usage.incr(socket.assigns.key["keyId"], :ws_messages)
    push(socket, "trade", Map.drop(ev, ["signalEligible", "sinceCreationComplete"]))
    {:noreply, socket}
  end

  def handle_info({:upstream, s}, socket) do
    push(socket, "status", %{upstream: s})
    {:noreply, socket}
  end
end
