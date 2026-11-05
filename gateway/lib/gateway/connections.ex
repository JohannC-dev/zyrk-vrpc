defmodule Gateway.Connections do
  @moduledoc "Tracks connections and subscriptions by their owning processes."
  use GenServer
  def start_link(_), do: GenServer.start_link(__MODULE__, %{}, name: __MODULE__)
  def open(id, owner, limit), do: GenServer.call(__MODULE__, {:open, id, owner, limit})

  def subscribe(transport, owner, limit),
    do: GenServer.call(__MODULE__, {:subscribe, transport, owner, limit})

  def release(transport, owner), do: GenServer.call(__MODULE__, {:release, transport, owner})

  @impl true
  def init(_), do: {:ok, %{connections: %{}, subscriptions: %{}, transports: %{}}}
  @impl true
  def handle_call({:open, id, owner, limit}, _, s) do
    if Map.has_key?(s.connections, owner) or
         Enum.count(s.connections, fn {_, {key, _}} -> key == id end) >= limit do
      {:reply, {:error, :too_many_connections}, s}
    else
      ref = Process.monitor(owner)
      {:reply, :ok, put_in(s.connections[owner], {id, ref})}
    end
  end

  def handle_call({:subscribe, transport, owner, limit}, _, s) do
    subs = Map.get(s.subscriptions, transport, %{})

    if Enum.reduce(subs, 0, fn {_, {count, _}}, n -> n + count end) >= limit do
      {:reply, {:error, :too_many_subscriptions}, s}
    else
      subs =
        case subs do
          %{^owner => {count, ref}} -> Map.put(subs, owner, {count + 1, ref})
          _ -> Map.put(subs, owner, {1, Process.monitor(owner)})
        end

      s =
        if Map.has_key?(s.transports, transport),
          do: s,
          else: put_in(s.transports[transport], Process.monitor(transport))

      {:reply, :ok, put_in(s.subscriptions[transport], subs)}
    end
  end

  def handle_call({:release, transport, owner}, _, s) do
    subs = Map.get(s.subscriptions, transport, %{})

    subs =
      case Map.get(subs, owner) do
        {n, ref} when n > 1 ->
          Map.put(subs, owner, {n - 1, ref})

        {1, ref} ->
          Process.demonitor(ref, [:flush])
          Map.delete(subs, owner)

        _ ->
          subs
      end

    subscriptions =
      if map_size(subs) == 0,
        do: Map.delete(s.subscriptions, transport),
        else: Map.put(s.subscriptions, transport, subs)

    transports =
      if map_size(subs) == 0 do
        {ref, transports} = Map.pop(s.transports, transport)
        if ref, do: Process.demonitor(ref, [:flush])
        transports
      else
        s.transports
      end

    {:reply, :ok, %{s | subscriptions: subscriptions, transports: transports}}
  end

  @impl true
  def handle_info({:DOWN, _, :process, owner, _}, s) do
    connections = Map.delete(s.connections, owner)

    for {_pid, {_count, ref}} <- Map.get(s.subscriptions, owner, %{}),
        do: Process.demonitor(ref, [:flush])

    subscriptions =
      s.subscriptions
      |> Map.delete(owner)
      |> Enum.reduce(%{}, fn {transport, subs}, acc ->
        remaining = Map.delete(subs, owner)
        if map_size(remaining) == 0, do: acc, else: Map.put(acc, transport, remaining)
      end)

    transports =
      Enum.reduce(s.transports, %{}, fn {transport, ref}, acc ->
        if Map.has_key?(subscriptions, transport) do
          Map.put(acc, transport, ref)
        else
          Process.demonitor(ref, [:flush])
          acc
        end
      end)

    {:noreply,
     %{s | connections: connections, subscriptions: subscriptions, transports: transports}}
  end
end
