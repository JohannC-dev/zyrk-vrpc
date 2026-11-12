defmodule Gateway.Application do
  @moduledoc false
  use Application

  @impl true
  def start(_type, _args) do
    Gateway.Keys.init_table()
    Gateway.Usage.init_table()
    Gateway.RateLimit.init_table()
    # A wrong WEBHOOK_BLOCKED_CIDRS stops the start, never a delivery.
    Gateway.Webhooks.Guard.cidrs!(Application.get_env(:gateway, :webhook_blocked_cidrs, []))

    workers =
      if Application.get_env(:gateway, :start_workers, true) do
        [Gateway.Keys] ++
          if(Application.get_env(:gateway, :key_source) == :subscription,
            do: [Gateway.ConvexSync],
            else: []
          ) ++
          [Gateway.EventPoller, Gateway.PricePoller] ++
          if(
            is_binary(Application.get_env(:gateway, :functions_url)) and
              Application.get_env(:gateway, :webhooks_enabled, true),
            do: [Gateway.Webhooks.Worker],
            else: []
          )
      else
        []
      end

    children =
      [
        {Phoenix.PubSub, name: Gateway.PubSub},
        {Task.Supervisor, name: Gateway.PriceTasks},
        Gateway.Connections,
        Gateway.Usage,
        # One funrun poller per account with Functions subscribers.
        {Registry, keys: :unique, name: Gateway.FunctionsPollers},
        {Task.Supervisor, name: Gateway.FunctionsTasks},
        {DynamicSupervisor, name: Gateway.FunctionsPollerSupervisor, strategy: :one_for_one}
      ] ++
        Gateway.FunctionsWait.children() ++
        workers ++ [GatewayWeb.Endpoint]

    Supervisor.start_link(children, strategy: :one_for_one, name: Gateway.Supervisor)
  end
end
