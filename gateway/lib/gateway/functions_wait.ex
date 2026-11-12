defmodule Gateway.FunctionsWait do
  @moduledoc """
  Held reads of executions (`GET /v1/functions/executions/{id}?waitMs=N`,
  `POST /v1/functions/executions/wait`): funrun answers them when an
  execution settles or after at most 10 s.

  They never take a connection of the other proxied calls: they run on
  their own Finch pool (`#{inspect(__MODULE__)}.Finch`, as many
  connections as `functions_wait_max_held`). Slots are counted here, per
  account and globally, for the processes holding them (monitored: a
  handler that dies gives its slot back). With no slot left the request is
  sent as an ordinary one, without the wait (funrun answers at once, as
  before), never refused.
  """
  use GenServer

  @finch __MODULE__.Finch
  @default_max_held 16
  @default_max_held_per_account 4

  def finch, do: @finch

  def max_held,
    do: Application.get_env(:gateway, :functions_wait_max_held, @default_max_held)

  def max_held_per_account,
    do:
      Application.get_env(
        :gateway,
        :functions_wait_max_held_per_account,
        @default_max_held_per_account
      )

  @doc "Children: the slot counter and the pool of held requests."
  def children do
    [
      # Connections idle 5 s are closed (funrun closes them after 10 s idle:
      # a reused connection is never one funrun is closing).
      {Finch,
       name: @finch,
       pools: %{default: [size: max(max_held(), 1), count: 1, conn_max_idle_time: 5_000]}},
      __MODULE__
    ]
  end

  def start_link(_), do: GenServer.start_link(__MODULE__, :ok, name: __MODULE__)

  @doc "Takes a slot for the calling process: `:ok` or `:full`."
  def acquire(account) do
    GenServer.call(__MODULE__, {:acquire, account, self()})
  catch
    :exit, _ -> :full
  end

  def release, do: GenServer.cast(__MODULE__, {:release, self()})

  @doc "Slots taken now (tests)."
  def held, do: GenServer.call(__MODULE__, :held)

  @impl true
  def init(:ok), do: {:ok, %{holders: %{}, accounts: %{}}}

  @impl true
  def handle_call({:acquire, account, pid}, _from, state) do
    mine = Map.get(state.accounts, account, 0)

    if map_size(state.holders) >= max_held() or mine >= max_held_per_account() or
         Map.has_key?(state.holders, pid) do
      {:reply, :full, state}
    else
      ref = Process.monitor(pid)

      {:reply, :ok,
       %{
         state
         | holders: Map.put(state.holders, pid, {account, ref}),
           accounts: Map.put(state.accounts, account, mine + 1)
       }}
    end
  end

  def handle_call(:held, _from, state), do: {:reply, map_size(state.holders), state}

  @impl true
  def handle_cast({:release, pid}, state), do: {:noreply, drop(state, pid, true)}

  @impl true
  def handle_info({:DOWN, _ref, :process, pid, _}, state), do: {:noreply, drop(state, pid, false)}

  defp drop(state, pid, demonitor?) do
    case Map.pop(state.holders, pid) do
      {nil, _} ->
        state

      {{account, ref}, holders} ->
        if demonitor?, do: Process.demonitor(ref, [:flush])

        accounts =
          case Map.fetch!(state.accounts, account) do
            1 -> Map.delete(state.accounts, account)
            n -> Map.put(state.accounts, account, n - 1)
          end

        %{state | holders: holders, accounts: accounts}
    end
  end
end
