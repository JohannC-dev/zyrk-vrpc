import Config

config :gateway, GatewayWeb.Endpoint,
  http: [port: 4002],
  server: false,
  secret_key_base: String.duplicate("test-only-not-secret", 4)

# Les tests démarrent les processus dont ils ont besoin.
config :gateway, start_workers: false, internal_token: "test-internal-token-test-internal-token"
config :logger, level: :warning
