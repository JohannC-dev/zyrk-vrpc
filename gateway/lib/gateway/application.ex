defmodule Gateway.Application do
  @moduledoc false
  use Application

  @impl true
  def start(_type, _args) do
    Gateway.Keys.init_table()
    Gateway.Usage.init_table()
    Gateway.RateLimit.init_table()

    workers =
      if Application.get_env(:gateway, :start_workers, true) do
        [Gateway.Keys] ++
          if(Application.get_env(:gateway, :key_source) == :subscription,
            do: [Gateway.ConvexSync],
            else: []
          ) ++ [Gateway.EventPoller, Gateway.PricePoller]
      else
        []
      end

    children =
      [
        {Phoenix.PubSub, name: Gateway.PubSub},
        {Task.Supervisor, name: Gateway.PriceTasks},
        Gateway.Connections,
        Gateway.Usage
      ] ++
        workers ++ [GatewayWeb.Endpoint]

    Supervisor.start_link(children, strategy: :one_for_one, name: Gateway.Supervisor)
  end
end
