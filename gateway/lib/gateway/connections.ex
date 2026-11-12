defmodule Gateway.Connections do
  @moduledoc """
  Tracks connections and subscriptions by their owning processes.

  A connection is admitted against its key's `ws` limit, a subscription
  against `subs` (per connection). For a connection of a known key, both
  limits are read from the key table when the admission is decided (the
  caller's limit serves for a transport that was never opened here), so an
  admission that races a key sync is either refused under the new limit or
  counted by the `trim/3` that sync sends next.
  """
  use GenServer
  def start_link(_), do: GenServer.start_link(__MODULE__, %{}, name: __MODULE__)
  def open(id, owner, limit), do: GenServer.call(__MODULE__, {:open, id, owner, limit})

  def subscribe(transport, owner, limit),
    do: GenServer.call(__MODULE__, {:subscribe, transport, owner, limit})

  def release(transport, owner), do: GenServer.call(__MODULE__, {:release, transport, owner})

  @doc """
  After key `id`'s limits were lowered to `ws` and `subs`: closes its newest
  connections beyond `ws`, and its connections holding more than `subs`
  subscriptions. The others stay open (their next admissions use the new
  limits). Only key `id`'s connections are looked at. Returns once the
  closes are sent, as a key sync's broadcasts.
  """
  def trim(id, ws, subs) do
    GenServer.call(__MODULE__, {:trim, id, ws, subs})
  catch
    :exit, _ -> :ok
  end

  @impl true
  def init(_),
    do:
      {:ok,
       %{
         connections: %{},
         by_key: %{},
         seq: 0,
         subscriptions: %{},
         transports: %{}
       }}

  @impl true
  def handle_call({:open, id, owner, limit}, _, s) do
    mine = Map.get(s.by_key, id, %{})

    if Map.has_key?(s.connections, owner) or
         map_size(mine) >= (Gateway.Keys.limit(id, "ws") || limit) do
      {:reply, {:error, :too_many_connections}, s}
    else
      ref = Process.monitor(owner)

      {:reply, :ok,
       %{
         s
         | connections: Map.put(s.connections, owner, {id, ref}),
           by_key: Map.put(s.by_key, id, Map.put(mine, owner, s.seq)),
           seq: s.seq + 1
       }}
    end
  end

  def handle_call({:subscribe, transport, owner, limit}, _, s) do
    subs = Map.get(s.subscriptions, transport, %{})

    limit =
      case s.connections do
        %{^transport => {id, _}} -> Gateway.Keys.limit(id, "subs") || limit
        _ -> limit
      end

    if count(subs) >= limit do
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

  def handle_call({:trim, id, ws, subs}, _, s) do
    mine = Map.get(s.by_key, id, %{})

    # The newest connections beyond `ws` (opened last, so the ones a
    # client would have been refused had the limit been there first).
    excess =
      mine
      |> Enum.sort_by(fn {_owner, seq} -> seq end, :desc)
      |> Enum.take(max(map_size(mine) - ws, 0))
      |> Enum.map(fn {owner, _} -> owner end)

    over = for {owner, _} <- mine, count(Map.get(s.subscriptions, owner, %{})) > subs, do: owner

    # The close a key sync sends (`Phoenix.Socket` stops on this broadcast).
    for owner <- Enum.uniq(excess ++ over),
        do:
          send(owner, %Phoenix.Socket.Broadcast{
            topic: "key:" <> id,
            event: "disconnect",
            payload: %{}
          })

    {:reply, :ok, s}
  end

  @impl true
  def handle_info({:DOWN, _, :process, owner, _}, s) do
    {connection, connections} = Map.pop(s.connections, owner)

    by_key =
      case connection do
        {id, _ref} ->
          case Map.delete(Map.get(s.by_key, id, %{}), owner) do
            empty when map_size(empty) == 0 -> Map.delete(s.by_key, id)
            rest -> Map.put(s.by_key, id, rest)
          end

        nil ->
          s.by_key
      end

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
     %{
       s
       | connections: connections,
         by_key: by_key,
         subscriptions: subscriptions,
         transports: transports
     }}
  end

  defp count(subs), do: Enum.reduce(subs, 0, fn {_, {count, _}}, n -> n + count end)
end
