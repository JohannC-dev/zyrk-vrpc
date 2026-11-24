defmodule GatewayWeb.Router do
  use Phoenix.Router

  pipeline :api do
    plug(:accepts, ["json"])
    plug(GatewayWeb.Plugs.ApiKey)
  end

  scope "/", GatewayWeb do
    get("/", DocsController, :index)
    get("/llms.txt", DocsController, :llms)
    get("/llms-full.txt", DocsController, :full)
    get("/docs/search.json", DocsController, :search)
    get("/docs/:page", DocsController, :page)
  end

  scope "/health", GatewayWeb do
    get("/live", HealthController, :live)
    get("/ready", HealthController, :ready)
  end

  scope "/internal/functions", GatewayWeb do
    get("/accounts/:account", FunctionsController, :account)
  end

  # Admin page (Convex action, on demand): FUNRUN_ADMIN_SECRET, never an API key.
  scope "/internal/funrun", GatewayWeb do
    get("/snapshot", FunrunAdminController, :snapshot)
  end

  # User storage: any content type in and out (no `accepts`), same API key
  # and rate limit as the other functions routes.
  pipeline :storage do
    plug(GatewayWeb.Plugs.ApiKey)
  end

  scope "/v1/functions/storage", GatewayWeb do
    pipe_through(:storage)
    match(:*, "/*path", FunctionsController, :storage)
  end

  scope "/v1", GatewayWeb do
    pipe_through(:api)
    get("/tokens/:mint/operations", HistoryController, :token_operations)
    get("/tokens/:mint/totals", HistoryController, :token_totals)
    get("/tokens/:mint/info", HistoryController, :token_info)
    get("/tokens/:mint/transfers", HistoryController, :token_transfers)
    get("/wallets/:wallet/buys", HistoryController, :wallet_buys)
    get("/volume/search", HistoryController, :volume_search)
    match(:*, "/functions/*path", FunctionsController, :proxy)
  end
end
