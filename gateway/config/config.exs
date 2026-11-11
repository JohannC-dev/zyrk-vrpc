import Config

config :gateway, GatewayWeb.Endpoint,
  adapter: Bandit.PhoenixAdapter,
  render_errors: [formats: [json: GatewayWeb.ErrorJSON], layout: false],
  pubsub_server: Gateway.PubSub,
  # Fermeture propre des WebSockets à l'arrêt (code 1001 « going away »),
  # étalée sur `shutdown` ms ; les clients se reconnectent avec backoff.
  drainer: [batch_size: 100, batch_interval: 200, shutdown: 10_000]

config :phoenix, :json_library, Jason

# Never an API key (`api_key=` of the WebSocket URL, a query string) nor a
# secret or token in the logs: Phoenix writes "[FILTERED]" for any parameter
# whose name contains one of these.
config :phoenix, :filter_parameters, ["password", "api_key", "secret", "token"]

config :logger, :default_formatter,
  format: "$time $metadata[$level] $message\n",
  metadata: [:request_id]

config :gateway,
  rust_url: "http://127.0.0.1:8787",
  # :subscription (WebSocket Convex, cf. runtime.exs) ou :poll (HTTP, secours).
  key_source: :poll,
  key_sync_interval_ms: 15_000,
  # Au-delà, sans synchronisation réussie, toutes les clés sont refusées (fail closed).
  key_max_staleness_ms: 300_000,
  # Version du client Convex annoncée dans l'URL de synchro (cf. dashboard/package.json).
  convex_client_version: "1.49.0",
  usage_flush_interval_ms: 3_600_000,
  # Counters are written to disk in one batch at this interval: a crash loses at most this much counting.
  usage_persist_interval_ms: 1_000,
  event_poll_interval_ms: 250

import_config "#{config_env()}.exs"
