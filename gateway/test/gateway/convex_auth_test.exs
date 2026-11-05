defmodule Gateway.ConvexAuthTest do
  use ExUnit.Case, async: true
  alias Gateway.ConvexAuth

  def rsa_pem do
    key = :public_key.generate_key({:rsa, 2048, 65_537})
    :public_key.pem_encode([:public_key.pem_entry_encode(:RSAPrivateKey, key)])
  end

  setup_all do
    pem = rsa_pem()
    {:ok, key} = ConvexAuth.private_key(pem)
    %{pem: pem, key: key}
  end

  test "decodes PEM with escaped newlines and rejects garbage", %{pem: pem, key: key} do
    assert {:ok, ^key} = ConvexAuth.private_key(String.replace(pem, "\n", "\\n"))
    assert {:error, :invalid_pem} = ConvexAuth.private_key("nope")
  end

  test "token is a valid RS256 JWT with the gateway claims", %{key: key} do
    token = ConvexAuth.token(key, 600, 1_000)
    [h, c, sig] = String.split(token, ".")
    decode = &(&1 |> Base.url_decode64!(padding: false) |> Jason.decode!())

    assert %{"alg" => "RS256", "kid" => kid} = decode.(h)
    assert kid == ConvexAuth.kid(key)

    assert %{
             "iss" => "https://gateway.token-history.invalid",
             "sub" => "gateway",
             "aud" => "token-history-gateway",
             "iat" => 1_000,
             "exp" => 1_600
           } = decode.(c)

    {:RSAPrivateKey, _, n, e, _, _, _, _, _, _, _} = key
    public = {:RSAPublicKey, n, e}

    assert :public_key.verify(
             h <> "." <> c,
             :sha256,
             Base.url_decode64!(sig, padding: false),
             public
           )
  end

  test "JWKS data URI exposes only the public key", %{key: key} do
    "data:text/plain;charset=utf-8;base64," <> b64 = ConvexAuth.jwks_data_uri(key)
    assert %{"keys" => [jwk]} = b64 |> Base.decode64!() |> Jason.decode!()
    assert Map.keys(jwk) |> Enum.sort() == ~w(alg e kid kty n use)
    assert jwk["kid"] == ConvexAuth.kid(key)
  end

  test "constants match the Convex side" do
    ts = File.read!(Path.expand("../../../dashboard/convex/gatewayAuth.ts", __DIR__))
    assert ts =~ ~s(GATEWAY_JWT_ISSUER = "#{ConvexAuth.issuer()}")
    assert ts =~ ~s(GATEWAY_JWT_AUDIENCE = "#{ConvexAuth.audience()}")
    assert ts =~ ~s(GATEWAY_JWT_SUBJECT = "#{ConvexAuth.subject()}")
  end
end
