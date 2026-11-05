import Config

config :gateway, GatewayWeb.Endpoint,
  adapter: Bandit.PhoenixAdapter,
  render_errors: [formats: [json: GatewayWeb.ErrorJSON], layout: false],
  pubsub_server: Gateway.PubSub,
  # Fermeture propre des WebSockets à l'arrêt (code 1001 « going away »),
  # étalée sur `shutdown` ms ; les clients se reconnectent avec backoff.
  drainer: [batch_size: 100, batch_interval: 200, shutdown: 10_000]

config :phoenix, :json_library, Jason

config :logger, :default_formatter,
  format: "$time $metadata[$level] $message\n",
  metadata: [:request_id]

config :gateway,
  rust_url: "http://127.0.0.1:8787",
  key_sync_interval_ms: 15_000,
  # Au-delà, sans synchronisation réussie, toutes les clés sont refusées (fail closed).
  key_max_staleness_ms: 300_000,
  usage_flush_interval_ms: 60_000,
  event_poll_interval_ms: 250

import_config "#{config_env()}.exs"
