defmodule GatewayWeb.Router do
  use Phoenix.Router

  pipeline :api do
    plug(:accepts, ["json"])
    plug(GatewayWeb.Plugs.ApiKey)
  end

  scope "/", GatewayWeb do
    get("/", DocsController, :index)
    get("/llms.txt", DocsController, :index)
  end

  scope "/health", GatewayWeb do
    get("/live", HealthController, :live)
    get("/ready", HealthController, :ready)
  end

  scope "/internal/functions", GatewayWeb do
    get("/accounts/:account", FunctionsController, :account)
  end

  scope "/v1", GatewayWeb do
    pipe_through(:api)
    get("/tokens/:mint/operations", HistoryController, :token_operations)
    get("/tokens/:mint/totals", HistoryController, :token_totals)
    get("/tokens/:mint/info", HistoryController, :token_info)
    get("/wallets/:wallet/buys", HistoryController, :wallet_buys)
    get("/volume/search", HistoryController, :volume_search)
    match(:*, "/functions/*path", FunctionsController, :proxy)
  end
end
