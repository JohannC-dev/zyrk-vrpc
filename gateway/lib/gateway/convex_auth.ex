defmodule Gateway.ConvexAuth do
  @moduledoc """
  Identité de la gateway auprès de Convex : JWT RS256 de courte durée, signés
  avec la clé privée `GATEWAY_JWT_PRIVATE_KEY` (PEM). Convex les vérifie avec
  la clé publique déclarée dans sa variable `GATEWAY_JWKS`, produite par
  `jwks_data_uri/1` (`mix gateway.jwks`, ou `bin/gateway eval` en production).

  Les constantes doivent rester identiques à `dashboard/convex/gatewayAuth.ts`.
  """

  @issuer "https://gateway.token-history.invalid"
  @audience "token-history-gateway"
  @subject "gateway"

  def issuer, do: @issuer
  def audience, do: @audience
  def subject, do: @subject

  @doc "Décode une clé privée RSA PEM (PKCS#1 ou PKCS#8)."
  def private_key(pem) when is_binary(pem) do
    pem = String.replace(pem, "\\n", "\n")

    case :public_key.pem_decode(pem) do
      [entry | _] ->
        case :public_key.pem_entry_decode(entry) do
          {:RSAPrivateKey, _, _, _, _, _, _, _, _, _, _} = key -> {:ok, key}
          _ -> {:error, :not_rsa}
        end

      [] ->
        {:error, :invalid_pem}
    end
  rescue
    _ -> {:error, :invalid_pem}
  end

  @doc "Signe un jeton pour la gateway, valable `ttl_s` secondes."
  def token(key, ttl_s, now_s \\ System.system_time(:second)) do
    header = %{alg: "RS256", typ: "JWT", kid: kid(key)}

    claims = %{
      iss: @issuer,
      sub: @subject,
      aud: @audience,
      iat: now_s,
      exp: now_s + ttl_s
    }

    input = b64(Jason.encode!(header)) <> "." <> b64(Jason.encode!(claims))
    input <> "." <> b64(:public_key.sign(input, :sha256, key))
  end

  @doc "JWKS public au format attendu par Convex (`customJwt.jwks`)."
  def jwks(key),
    do: %{keys: [Map.merge(public_jwk(key), %{kid: kid(key), alg: "RS256", use: "sig"})]}

  def jwks_data_uri(key),
    do: "data:text/plain;charset=utf-8;base64," <> Base.encode64(Jason.encode!(jwks(key)))

  # Empreinte RFC 7638 de la clé publique.
  def kid(key) do
    %{e: e, kty: kty, n: n} = public_jwk(key)
    canonical = ~s({"e":"#{e}","kty":"#{kty}","n":"#{n}"})
    :crypto.hash(:sha256, canonical) |> b64() |> binary_part(0, 16)
  end

  defp public_jwk({:RSAPrivateKey, _, n, e, _, _, _, _, _, _, _}),
    do: %{kty: "RSA", n: b64(:binary.encode_unsigned(n)), e: b64(:binary.encode_unsigned(e))}

  defp b64(data), do: Base.url_encode64(data, padding: false)
end
