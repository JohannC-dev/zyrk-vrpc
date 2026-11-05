defmodule GatewayWeb.FunctionsChannel do
  @moduledoc "Private execution stream; account identity comes exclusively from the authenticated socket."
  use Phoenix.Channel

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
           ) do
      send(self(), :poll)
      {:ok, %{replay: true}, assign(socket, cursor: cursor, failures: 0)}
    else
      _ -> {:error, %{reason: "functions_unavailable"}}
    end
  end

  @impl true
  def handle_info(:poll, socket) do
    case {Process.info(socket.transport_pid, :message_queue_len),
          Gateway.Keys.functions_enabled(socket.assigns.key.account_id)} do
      {{:message_queue_len, queued}, _} when queued > 100 ->
        {:stop, :normal, socket}

      {_, {:ok, true}} ->
        poll(socket)

      _ ->
        push(socket, "status", %{available: false, reason: "functions_disabled"})
        {:stop, :normal, socket}
    end
  end

  defp poll(socket) do
    base = Application.get_env(:gateway, :functions_url)
    token = Application.get_env(:gateway, :functions_token)
    params = if is_nil(socket.assigns.cursor), do: [], else: [after_seq: socket.assigns.cursor]
    opts = Application.get_env(:gateway, :functions_req_options, [])

    result =
      if is_binary(base) and is_binary(token) do
        Req.get(
          base <> "/v1/events",
          Keyword.merge(
            [
              params: params,
              auth: {:bearer, token},
              headers: [{"x-functions-account", socket.assigns.key.account_id}],
              receive_timeout: 5000,
              retry: false,
              redirect: false
            ],
            opts
          )
        )
      else
        {:error, :not_configured}
      end

    case result do
      {:ok,
       %{
         status: 200,
         body: %{"items" => items, "headSeq" => head, "resumeAfter" => resume, "gap" => gap}
       }}
      when is_list(items) and is_integer(head) and is_integer(resume) and is_boolean(gap) ->
        if gap, do: push(socket, "gap", %{resumeAfter: resume, headSeq: head})

        Enum.each(items, fn event ->
          Gateway.Usage.incr(socket.assigns.key.key_id, :ws_messages)
          push(socket, "execution", event)
        end)

        cursor =
          case List.last(items) do
            %{"seq" => seq} -> seq
            _ -> resume
          end

        if socket.assigns.failures > 0, do: push(socket, "status", %{available: true})
        Process.send_after(self(), :poll, if(length(items) >= 50, do: 10, else: 500))
        {:noreply, assign(socket, cursor: cursor, failures: 0)}

      _ ->
        if socket.assigns.failures == 0, do: push(socket, "status", %{available: false})
        failures = min(socket.assigns.failures + 1, 6)
        Process.send_after(self(), :poll, min(30000, 500 * Integer.pow(2, failures)))
        {:noreply, assign(socket, :failures, failures)}
    end
  end
end
