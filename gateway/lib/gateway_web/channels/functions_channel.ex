defmodule GatewayWeb.FunctionsChannel do
  @moduledoc """
  Private execution stream; account identity comes exclusively from the
  authenticated socket.

  The account's `Gateway.FunctionsPoller` polls funrun for all of its sockets;
  this channel keeps its own cursor, so if the poller dies it subscribes again
  from where it is, without loss or repetition.
  """
  use Phoenix.Channel
  alias Gateway.FunctionsPoller

  @impl true
  def join("functions", params, socket) do
    key = socket.assigns.key
    cursor = params["after_seq"]

    with true <- is_binary(key.account_id),
         true <- is_nil(cursor) or (is_integer(cursor) and cursor >= 0),
         {:ok, true} <- Gateway.Keys.functions_enabled(key.account_id),
         :ok <-
           Gateway.Connections.subscribe(
             socket.transport_pid,
             self(),
             Gateway.RateLimit.limit(key, "subs")
           ),
         {:ok, poller} <-
           FunctionsPoller.subscribe(key.account_id, socket.transport_pid, cursor) do
      {:ok, %{replay: true},
       assign(socket,
         cursor: cursor,
         failures: 0,
         due: now(),
         poller: Process.monitor(poller),
         restarts: 0
       )}
    else
      _ -> {:error, %{reason: "functions_unavailable"}}
    end
  end

  @impl true
  def handle_info({:functions_page, account, cursor, page}, socket)
      when account == socket.assigns.key.account_id and cursor == socket.assigns.cursor do
    if page.gap, do: push(socket, "gap", %{resumeAfter: page.resume, headSeq: page.head})

    Enum.each(page.items, fn event ->
      Gateway.Usage.incr(socket.assigns.key.key_id, :ws_messages)
      push(socket, "execution", event)
    end)

    if socket.assigns.failures > 0, do: push(socket, "status", %{available: true})
    {next, delay} = FunctionsPoller.advance(page)
    {:noreply, assign(socket, cursor: next, failures: 0, due: now() + delay, restarts: 0)}
  end

  def handle_info({:functions_failed, account, cursor}, socket)
      when account == socket.assigns.key.account_id and cursor == socket.assigns.cursor do
    if socket.assigns.failures == 0, do: push(socket, "status", %{available: false})
    {failures, delay} = FunctionsPoller.failed(socket.assigns.failures)
    {:noreply, assign(socket, failures: failures, due: now() + delay)}
  end

  def handle_info({:functions_stop, account, reason}, socket)
      when account == socket.assigns.key.account_id do
    if reason == :disabled,
      do: push(socket, "status", %{available: false, reason: "functions_disabled"})

    {:stop, :normal, socket}
  end

  # The poller died: subscribe again from our own cursor, after a short and
  # growing pause so that a crashing poller cannot spin.
  def handle_info({:DOWN, ref, :process, _, _}, %{assigns: %{poller: ref}} = socket) do
    Process.send_after(
      self(),
      :resubscribe,
      min(5_000, 50 * Integer.pow(2, socket.assigns.restarts))
    )

    {:noreply, assign(socket, poller: nil, restarts: min(socket.assigns.restarts + 1, 7))}
  end

  def handle_info(:resubscribe, %{assigns: %{poller: nil}} = socket) do
    a = socket.assigns

    case FunctionsPoller.subscribe(
           a.key.account_id,
           socket.transport_pid,
           a.cursor,
           a.failures,
           max(a.due - now(), 0)
         ) do
      {:ok, poller} ->
        {:noreply, assign(socket, poller: Process.monitor(poller))}

      {:error, _} ->
        Process.send_after(self(), :resubscribe, min(5_000, 50 * Integer.pow(2, a.restarts)))
        {:noreply, assign(socket, restarts: min(a.restarts + 1, 7))}
    end
  end

  # A page of our account at another cursor: the poller's view of this
  # socket and ours differ. Never pushed; the socket subscribes again from
  # its own cursor, so that it cannot stay behind unanswered.
  def handle_info({:functions_page, account, _, _}, %{assigns: %{poller: ref}} = socket)
      when account == socket.assigns.key.account_id and is_reference(ref) do
    a = socket.assigns

    case FunctionsPoller.subscribe(
           a.key.account_id,
           socket.transport_pid,
           a.cursor,
           a.failures,
           max(a.due - now(), 0)
         ) do
      {:ok, poller} ->
        Process.demonitor(ref, [:flush])
        {:noreply, assign(socket, poller: Process.monitor(poller))}

      {:error, _} ->
        {:noreply, socket}
    end
  end

  # Anything else (a stale answer, another account's tag) is never pushed.
  def handle_info(_, socket), do: {:noreply, socket}

  defp now, do: System.monotonic_time(:millisecond)
end
