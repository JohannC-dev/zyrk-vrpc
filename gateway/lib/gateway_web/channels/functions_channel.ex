defmodule GatewayWeb.FunctionsChannel do
  @moduledoc """
  Private execution stream; account identity comes exclusively from the
  authenticated socket.

  The account's `Gateway.FunctionsPoller` polls funrun for all of its sockets;
  this channel keeps its own cursor, so if the poller dies it subscribes again
  from where it is, without loss or repetition.

  Access follows the HTTP functions routes (`GatewayWeb.FunctionsController`):
  the key's own `functions_enabled` and an account, read from the key table
  at join and again before every push, so a key sync applies to an open
  stream before its next message:

  * Functions access lost (key or account): `status` `{available: false,
    reason: "functions_disabled"}`, then the channel closes (`phx_close`);
  * the key no longer covers the socket (revoked, moved to another account,
    limits lowered): nothing more is pushed and the socket is closed, as a
    key sync closes it; the client reconnects with its current rights. The
    join's reply names the account (`account`), so that a client tells a
    reconnection that joined another account.
  """
  use Phoenix.Channel
  alias Gateway.FunctionsPoller

  @impl true
  def join("functions", params, socket) do
    cursor = params["after_seq"]

    # `current_key` keeps the account the socket was opened with. Refusals:
    # `unauthorized` when the key no longer grants the socket (as the trades
    # and signals joins), `functions_disabled` when the key lost Functions
    # (as HTTP's 403 and the stream's `status`), `functions_unavailable` for
    # the rest (cursor, subscription limit, poller).
    with {:key, {:ok, key}} <- {:key, GatewayWeb.StreamSocket.current_key(socket)},
         {:functions, true} <- {:functions, functions?(key)},
         true <- is_nil(cursor) or (is_integer(cursor) and cursor >= 0),
         :ok <-
           Gateway.Connections.subscribe(
             socket.transport_pid,
             self(),
             Gateway.RateLimit.limit(key, "subs")
           ),
         {:ok, poller} <-
           FunctionsPoller.subscribe(key.account_id, socket.transport_pid, cursor) do
      # `account`: the key's own account, so that a client can tell that a
      # reconnection joined another account (its key moved meanwhile).
      {:ok, %{replay: true, account: key.account_id},
       assign(socket,
         cursor: cursor,
         failures: 0,
         due: now(),
         poller: Process.monitor(poller),
         restarts: 0
       )}
    else
      {:key, :error} -> {:error, %{reason: "unauthorized"}}
      {:functions, false} -> {:error, %{reason: "functions_disabled"}}
      _ -> {:error, %{reason: "functions_unavailable"}}
    end
  end

  defp functions?(key), do: key.functions_enabled == true and is_binary(key.account_id)

  @impl true
  def handle_info({:functions_page, account, cursor, page}, socket)
      when account == socket.assigns.key.account_id and cursor == socket.assigns.cursor do
    with :ok <- allowed(socket), do: deliver(page, socket)
  end

  def handle_info({:functions_failed, account, cursor}, socket)
      when account == socket.assigns.key.account_id and cursor == socket.assigns.cursor do
    with :ok <- allowed(socket) do
      if socket.assigns.failures == 0, do: push(socket, "status", %{available: false})
      {failures, delay} = FunctionsPoller.failed(socket.assigns.failures)
      {:noreply, assign(socket, failures: failures, due: now() + delay)}
    end
  end

  def handle_info({:functions_stop, account, reason}, socket)
      when account == socket.assigns.key.account_id do
    # A key cut meanwhile gets its socket closed, not this channel.
    with :ok <- allowed(socket) do
      if reason == :disabled, do: disabled(socket), else: {:stop, :normal, socket}
    end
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
    with :ok <- allowed(socket) do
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
  end

  # A page of our account at another cursor: the poller's view of this
  # socket and ours differ. Never pushed; the socket subscribes again from
  # its own cursor, so that it cannot stay behind unanswered.
  def handle_info({:functions_page, account, _, _}, %{assigns: %{poller: ref}} = socket)
      when account == socket.assigns.key.account_id and is_reference(ref) do
    with :ok <- allowed(socket) do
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
  end

  # Anything else (a stale answer, another account's tag) is never pushed.
  def handle_info(_, socket), do: {:noreply, socket}

  # The join's rule, with the key as the table has it now. A key that no
  # longer covers the socket has had its socket closed (`current_key`):
  # nothing is pushed until the channel goes down with it.
  #
  # Delivery rule: the decision to send a page is made here, against the
  # current key table, before any of its events is pushed. What it does not
  # cover is what has already left this process: a page whose events are
  # being pushed when the table changes (it is pushed whole), and messages
  # already queued for a slow client in the socket process (up to about 100).
  # Those can reach the client just after a key change (measured: 59 of
  # about 60,000 events, all from one page in flight, at most 1.3 ms after
  # the change). That is accepted: eliminating it would mean a check per
  # event inside the socket process, for a window of a few milliseconds.
  defp allowed(socket) do
    case GatewayWeb.StreamSocket.current_key(socket) do
      {:ok, key} -> if functions?(key), do: :ok, else: disabled(socket)
      :error -> {:noreply, socket}
    end
  end

  defp disabled(socket) do
    push(socket, "status", %{available: false, reason: "functions_disabled"})
    {:stop, :normal, socket}
  end

  defp deliver(page, socket) do
    if page.gap, do: push(socket, "gap", %{resumeAfter: page.resume, headSeq: page.head})

    Enum.each(page.items, fn event ->
      Gateway.Usage.incr(socket.assigns.key.key_id, :ws_messages)
      push(socket, "execution", event)
    end)

    if socket.assigns.failures > 0, do: push(socket, "status", %{available: true})
    {next, delay} = FunctionsPoller.advance(page)
    {:noreply, assign(socket, cursor: next, failures: 0, due: now() + delay, restarts: 0)}
  end

  defp now, do: System.monotonic_time(:millisecond)
end
