defmodule Gateway.Webhooks.Worker do
  @moduledoc """
  Delivers the webhooks funrun queues (funrun never calls user URLs: it sits
  on the internal network). A loop long-polls `POST /internal/webhooks/lease`
  on funrun, delivers each leased message in its own task
  (`Gateway.Webhooks.Deliver`, with the SSRF guard) and reports it on
  `POST /internal/webhooks/result`.

  funrun leases at most one message per account at a time (the oldest
  pending one): order per account holds however many tasks run.

  Capacity: `:webhook_slots` deliveries at once (default 256). Accounts
  whose receiver recently timed out are "slow" (funrun marks them): they
  share at most `:webhook_slow_slots` of them (default 32), so slow
  receivers cannot starve healthy accounts (224 healthy slots at 5 s worst
  case is still about 45 deliveries/s, and a healthy receiver answers in
  milliseconds).

  Each account is also rate limited on this node (`:webhook_rate_per_sec`,
  default 20 per second, a local ETS counter); beyond, the attempt is
  reported `rate_limited` and retried.
  """
  use GenServer
  require Logger

  @table :gateway_webhook_rate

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

    state = %{
      sup: sup,
      tasks: %{},
      slow: 0,
      opts: opts,
      poll: nil,
      slots: Application.get_env(:gateway, :webhook_slots, 256),
      slow_slots: Application.get_env(:gateway, :webhook_slow_slots, 32)
    }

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
    {:noreply, poll(finish(state, ref))}
  end

  def handle_info({:DOWN, ref, :process, _, _}, %{poll: {ref, _}} = state) do
    Process.send_after(self(), :poll, 1_000)
    {:noreply, %{state | poll: nil}}
  end

  def handle_info({:DOWN, ref, :process, _, _}, state),
    do: {:noreply, poll(finish(state, ref))}

  def handle_info(:poll, state), do: {:noreply, poll(state)}
  def handle_info(_, state), do: {:noreply, state}

  @impl true
  def handle_call(:stats, _from, state),
    do: {:reply, %{in_flight: map_size(state.tasks), slow: state.slow}, state}

  defp finish(state, ref) do
    case Map.pop(state.tasks, ref) do
      {nil, _} -> state
      {slow, tasks} -> %{state | tasks: tasks, slow: state.slow - if(slow, do: 1, else: 0)}
    end
  end

  defp poll(%{poll: nil} = state) do
    max = state.slots - map_size(state.tasks)

    if max > 0 do
      max_slow = max(min(state.slow_slots - state.slow, max), 0)
      task = Task.Supervisor.async_nolink(state.sup, fn -> lease(max, max_slow) end)
      %{state | poll: {task.ref, max}}
    else
      state
    end
  end

  defp poll(state), do: state

  defp start_delivery(message, state) do
    opts = state.opts
    slow = message["slow"] == true

    task =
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

    %{
      state
      | tasks: Map.put(state.tasks, task.ref, slow),
        slow: state.slow + if(slow, do: 1, else: 0)
    }
  end

  @doc """
  At most `:webhook_rate_per_sec` deliveries per account and second on this
  node: one `:ets.update_counter/4` per call, no lock.
  """
  def admit(account, now_ms \\ System.system_time(:millisecond)) do
    init_table()
    rate = Application.get_env(:gateway, :webhook_rate_per_sec, 20)
    second = div(now_ms, 1000)
    key = {account, second}
    count = :ets.update_counter(@table, key, {2, 1}, {key, 0})
    if count == 1, do: :ets.delete(@table, {account, second - 1})

    if count <= rate,
      do: :ok,
      else: {:error, 1000 - rem(now_ms, 1000)}
  end

  defp lease(max, max_slow) do
    case call("lease", %{"waitMs" => 10_000, "max" => max, "maxSlow" => max_slow}, 15_000) do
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
