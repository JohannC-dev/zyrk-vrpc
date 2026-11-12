defmodule GatewayWeb.SignalsChannel do
  @moduledoc """
  Abonnements de volume cumulé et de variations de prix.
  Prix : `subscribe {metric: "price_variation", scope: "global", mode: "both", factor: 11, durationMs: 15000}`.

      push "subscribe", {"scope": "token", "mint": "...", "threshold": "100"}
      push "subscribe", {"scope": "global", "threshold": "500"}
      push "unsubscribe", {"id": "..."}

  Réponse : `{id, state}` avec `state` ∈ `fired` (déjà atteint, ciblé),
  `waiting`, `pending_incomplete` (cumul depuis création non garanti : aucun
  signal ne sera émis pour ce token). Les signaux arrivent en `signal`.
  """
  use Phoenix.Channel
  alias Gateway.Signals

  @impl true
  def join("signals", _p, socket) do
    case GatewayWeb.StreamSocket.current_key(socket) do
      {:ok, _} ->
        Phoenix.PubSub.subscribe(Gateway.PubSub, "system")
        Phoenix.PubSub.subscribe(Gateway.PubSub, "ops")
        {:ok, %{replay: false}, assign(socket, subs: %{}, price_subs: %{}, price_manager: nil)}

      :error ->
        {:error, %{reason: "unauthorized"}}
    end
  end

  @impl true
  def handle_in("subscribe", %{"metric" => "price_variation"} = p, socket) do
    id = Base.url_encode64(:crypto.strong_rand_bytes(18), padding: false)

    with {:ok, sub} <- Gateway.PriceSignals.new(id, p),
         :ok <- admit(socket) do
      case Gateway.PricePoller.subscribe(self(), sub) do
        {:ok, manager} ->
          socket = monitor_prices(socket, manager)
          entry = %{sub: sub, reply: socket_ref(socket)}
          {:noreply, assign(socket, :price_subs, Map.put(socket.assigns.price_subs, id, entry))}

        {:error, reason} ->
          Gateway.Connections.release(socket.transport_pid, self())
          {:reply, {:error, %{reason: reason}}, socket}
      end
    else
      {:error, reason} -> {:reply, {:error, %{reason: reason}}, socket}
    end
  end

  def handle_in("subscribe", p, socket) do
    id = Base.url_encode64(:crypto.strong_rand_bytes(9), padding: false)

    with {:ok, sub} <- Signals.new(id, p),
         :ok <- admit(socket) do
      subscribe(sub, socket)
    else
      {:error, r} -> {:reply, {:error, %{reason: r}}, socket}
    end
  end

  def handle_in("unsubscribe", %{"id" => id}, socket) do
    case Map.pop(socket.assigns.price_subs, id) do
      {nil, _} ->
        unsubscribe_volume(id, socket)

      {sub, rest} ->
        Gateway.PricePoller.unsubscribe(self(), sub.sub.id)
        Gateway.Connections.release(socket.transport_pid, self())
        {:reply, :ok, assign(socket, :price_subs, rest)}
    end
  end

  def handle_in("unsubscribe", _, socket),
    do: {:reply, {:error, %{reason: :unknown_subscription}}, socket}

  defp unsubscribe_volume(id, socket) do
    case Map.pop(socket.assigns.subs, id) do
      {nil, _} ->
        {:reply, {:error, %{reason: :unknown_subscription}}, socket}

      {_sub, rest} ->
        Gateway.Connections.release(socket.transport_pid, self())
        socket = assign(socket, :subs, rest)

        {:reply, :ok, socket}
    end
  end

  defp subscribe(%{scope: :global} = sub, socket) do
    socket = assign(socket, subs: Map.put(socket.assigns.subs, sub.id, sub))

    {:reply, {:ok, %{id: sub.id, state: "waiting", scope: "global"}}, socket}
  end

  defp subscribe(%{scope: :token, mint: mint} = sub, socket) do
    case Gateway.Rust.get("/internal/v1/tokens/#{mint}/totals", %{quote: sub.quote}) do
      {:ok, 200, %{"cumulativeRaw" => raw, "sinceCreation" => %{"complete" => complete}}}
      when is_boolean(complete) ->
        case Gateway.Event.nonnegative(raw) do
          {:ok, cumulative} ->
            totals = %{cumulative: cumulative, complete: complete}
            {state, sub} = Signals.on_subscribe(sub, totals)

            if state == :fire,
              do:
                push_signal(
                  socket,
                  sub,
                  mint,
                  cumulative,
                  "already_reached_at_subscribe"
                )

            socket = assign(socket, :subs, Map.put(socket.assigns.subs, sub.id, sub))

            {:reply,
             {:ok,
              %{
                id: sub.id,
                state: Atom.to_string(if(state == :fire, do: :fired, else: state)),
                scope: "token"
              }}, socket}

          :error ->
            history_unavailable(socket)
        end

      _ ->
        history_unavailable(socket)
    end
  end

  @impl true
  def handle_info({:op, ev}, socket) do
    subs =
      Map.new(socket.assigns.subs, fn {id, sub} ->
        case Signals.on_event(sub, ev) do
          {:fire, sub} ->
            push_signal(
              socket,
              sub,
              ev.mint,
              ev.cumulative,
              "live_crossing"
            )

            {id, sub}

          {:none, sub} ->
            {id, sub}
        end
      end)

    {:noreply, assign(socket, subs: subs)}
  end

  def handle_info({:upstream, s}, socket) do
    push(socket, "status", %{
      upstream: s,
      note: "no replay: signals during unavailability are not delivered later"
    })

    {:noreply, socket}
  end

  def handle_info({:price_reply, id, result}, socket) do
    case socket.assigns.price_subs[id] do
      nil ->
        {:noreply, socket}

      entry ->
        case result do
          {:ok, payload} ->
            if entry.reply, do: reply(entry.reply, {:ok, payload})
            entry = %{entry | reply: nil}
            {:noreply, assign(socket, :price_subs, Map.put(socket.assigns.price_subs, id, entry))}

          {:error, reason} ->
            if entry.reply do
              reply(entry.reply, {:error, %{reason: reason}})
              Gateway.Connections.release(socket.transport_pid, self())
              {:noreply, assign(socket, :price_subs, Map.delete(socket.assigns.price_subs, id))}
            else
              push(socket, "status", %{
                metric: "price_variation",
                subscription: id,
                upstream: "unavailable"
              })

              Process.send_after(self(), :reconnect_prices, 1000)
              {:noreply, socket}
            end
        end
    end
  end

  def handle_info({:price_delivery, id, event, payload}, socket) do
    if Map.has_key?(socket.assigns.price_subs, id) do
      if event == "signal", do: Gateway.Usage.incr(socket.assigns.key["keyId"], :ws_messages)
      push(socket, event, payload)
    end

    {:noreply, socket}
  end

  def handle_info({:DOWN, ref, :process, _, _}, %{assigns: %{price_manager: ref}} = socket) do
    for {id, _} <- socket.assigns.price_subs do
      push(socket, "status", %{
        metric: "price_variation",
        subscription: id,
        upstream: "unavailable",
        reason: "price_manager_restart"
      })
    end

    Process.send_after(self(), :reconnect_prices, 100)
    {:noreply, assign(socket, :price_manager, nil)}
  end

  def handle_info(:reconnect_prices, socket) do
    case Process.whereis(Gateway.PricePoller) do
      nil ->
        if map_size(socket.assigns.price_subs) > 0,
          do: Process.send_after(self(), :reconnect_prices, 250)

        {:noreply, socket}

      manager ->
        for {id, entry} <- socket.assigns.price_subs do
          push(socket, "status", %{
            metric: "price_variation",
            subscription: id,
            state: "gap",
            reason: "price_manager_restart",
            replay: false
          })

          Gateway.PricePoller.subscribe(self(), entry.sub)
        end

        {:noreply, monitor_prices(socket, manager)}
    end
  end

  defp monitor_prices(socket, manager) do
    if socket.assigns.price_manager do
      socket
    else
      assign(socket, :price_manager, Process.monitor(manager))
    end
  end

  # A subscription is admitted under the key's current `subs` limit, as a
  # trades or functions join (a raised limit applies without a reconnect).
  # A key that no longer grants the socket has it closed (`current_key/1`).
  defp admit(socket) do
    case GatewayWeb.StreamSocket.current_key(socket) do
      {:ok, key} ->
        Gateway.Connections.subscribe(
          socket.transport_pid,
          self(),
          Gateway.RateLimit.limit(key, "subs")
        )

      :error ->
        {:error, :unauthorized}
    end
  end

  defp push_signal(socket, sub, mint, cum, basis) do
    Gateway.Usage.incr(socket.assigns.key["keyId"], :ws_messages)
    push(socket, "signal", Signals.payload(sub, mint, cum, basis))
  end

  defp history_unavailable(socket) do
    Gateway.Connections.release(socket.transport_pid, self())
    {:reply, {:error, %{reason: :history_unavailable}}, socket}
  end
end
