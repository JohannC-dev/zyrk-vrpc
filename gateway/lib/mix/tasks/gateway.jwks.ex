defmodule Mix.Tasks.Gateway.Jwks do
  @shortdoc "Affiche la valeur GATEWAY_JWKS à déclarer dans Convex"
  @moduledoc """
  Lit la clé privée PEM (`GATEWAY_JWT_PRIVATE_KEY`, ou le fichier passé en
  argument) et affiche le data URI JWKS public attendu par Convex :

      mix gateway.jwks gateway_jwt.pem
      npx convex env set GATEWAY_JWKS "<sortie>"

  En production (release) : `bin/gateway eval 'IO.puts(Gateway.ConvexAuth.jwks_data_uri(elem(Gateway.ConvexAuth.private_key(System.fetch_env!("GATEWAY_JWT_PRIVATE_KEY")), 1)))'`.
  """
  use Mix.Task

  @impl true
  def run(args) do
    pem =
      case args do
        [path] ->
          File.read!(path)

        [] ->
          System.get_env("GATEWAY_JWT_PRIVATE_KEY") ||
            Mix.raise("GATEWAY_JWT_PRIVATE_KEY is missing")
      end

    case Gateway.ConvexAuth.private_key(pem) do
      {:ok, key} -> Mix.shell().info(Gateway.ConvexAuth.jwks_data_uri(key))
      {:error, reason} -> Mix.raise("invalid private key: #{inspect(reason)}")
    end
  end
end
