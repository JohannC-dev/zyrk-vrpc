defmodule Gateway.Webhooks.Worker do
  @moduledoc """
  Delivers the webhooks funrun queues (funrun never calls user URLs: it sits
  on the internal network). A loop long-polls `POST /internal/webhooks/lease`
  on funrun, delivers each leased message in its own task
  (`Gateway.Webhooks.Deliver`, with the SSRF guard) and reports it on
  `POST /internal/webhooks/result`.

  funrun leases at most one message per account at a time (the oldest
  pending one): order per account holds however many tasks run. Each
  account is also rate limited here (`:webhook_rate_per_sec`, default 20,
  burst 40); beyond, the attempt is reported `rate_limited` and retried.
  """
  use GenServer
  require Logger

  @table :gateway_webhook_rate
  @max_in_flight 64

  def start_link(opts \\ []), do: GenServer.start_link(__MODULE__, opts, name: __MODULE__)

  def init_table do
    if :ets.whereis(@table) == :undefined,
      do: :ets.new(@table, [:named_table, :public, write_concurrency: true])

    :ok
  end

  @impl true
  def init(opts) do
    init_table()
    {:ok, sup} = Task.Supervisor.start_link()
    state = %{sup: sup, in_flight: 0, opts: opts, poll: nil}
    {:ok, poll(state)}
  end

  @impl true
  def handle_info({ref, result}, %{poll: {ref, _}} = state) do
    Process.demonitor(ref, [:flush])
    state = %{state | poll: nil}

    case result do
      {:ok, messages} ->
        state = Enum.reduce(messages, state, &start_delivery/2)
        {:noreply, poll(state)}

      {:error, reason} ->
        Logger.warning("webhook lease failed: #{inspect(reason)}")
        Process.send_after(self(), :poll, 1_000)
        {:noreply, state}
    end
  end

  def handle_info({ref, :delivered}, state) when is_reference(ref) do
    Process.demonitor(ref, [:flush])
    {:noreply, poll(%{state | in_flight: state.in_flight - 1})}
  end

  def handle_info({:DOWN, ref, :process, _, _}, %{poll: {ref, _}} = state) do
    Process.send_after(self(), :poll, 1_000)
    {:noreply, %{state | poll: nil}}
  end

  def handle_info({:DOWN, _, :process, _, _}, state),
    do: {:noreply, poll(%{state | in_flight: state.in_flight - 1})}

  def handle_info(:poll, state), do: {:noreply, poll(state)}
  def handle_info(_, state), do: {:noreply, state}

  defp poll(%{poll: nil, in_flight: n} = state) when n < @max_in_flight do
    max = @max_in_flight - n
    task = Task.Supervisor.async_nolink(state.sup, fn -> lease(max) end)
    %{state | poll: {task.ref, max}}
  end

  defp poll(state), do: state

  defp start_delivery(message, state) do
    opts = state.opts

    Task.Supervisor.async_nolink(state.sup, fn ->
      report =
        case admit(message["account"]) do
          :ok ->
            Gateway.Webhooks.Deliver.run(message, opts)

          {:error, retry_ms} ->
            %{
              "id" => message["id"],
              "attempt" => message["attempt"],
              "error" => "rate_limited",
              "retryAfterMs" => retry_ms
            }
        end

      result(report)
      :delivered
    end)

    %{state | in_flight: state.in_flight + 1}
  end

  @doc "Token bucket per account: `rate` per second, burst twice that."
  def admit(account, now_ms \\ System.monotonic_time(:millisecond)) do
    init_table()
    rate = Application.get_env(:gateway, :webhook_rate_per_sec, 20)
    burst = rate * 2

    :global.trans({{__MODULE__, account}, self()}, fn ->
      {tokens, at} =
        case :ets.lookup(@table, account) do
          [{_, tokens, at}] -> {min(burst, tokens + (now_ms - at) * rate / 1000), now_ms}
          [] -> {burst, now_ms}
        end

      if tokens >= 1 do
        :ets.insert(@table, {account, tokens - 1, at})
        :ok
      else
        :ets.insert(@table, {account, tokens, at})
        {:error, ceil((1 - tokens) * 1000 / rate)}
      end
    end)
  end

  defp lease(max) do
    case call("lease", %{"waitMs" => 10_000, "max" => max}, 15_000) do
      {:ok, %{"messages" => messages}} when is_list(messages) -> {:ok, messages}
      {:ok, other} -> {:error, {:unexpected, other}}
      error -> error
    end
  end

  defp result(report) do
    case call("result", report, 5_000) do
      {:ok, _} -> :ok
      # Unreported: the lease expires and funrun gives the message again.
      error -> Logger.warning("webhook result not recorded: #{inspect(error)}")
    end
  end

  defp call(route, body, timeout) do
    base = Application.get_env(:gateway, :functions_url)
    secret = Application.get_env(:gateway, :functions_token)

    request =
      [
        method: :post,
        url: base <> "/internal/webhooks/" <> route,
        auth: {:bearer, secret},
        json: body,
        receive_timeout: timeout,
        retry: false,
        redirect: false
      ]
      |> Keyword.merge(Application.get_env(:gateway, :functions_req_options, []))

    case Req.request(request) do
      {:ok, %{status: 200, body: body}} -> {:ok, body}
      {:ok, %{status: status}} -> {:error, {:status, status}}
      {:error, error} -> {:error, error}
    end
  end
end
