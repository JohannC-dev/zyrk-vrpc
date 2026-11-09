defmodule GatewayWeb.DocsTest do
  use ExUnit.Case, async: true
  import Plug.Test

  @doc_md File.read!(Path.expand("../../priv/llms.txt", __DIR__))

  test "la racine sert la doc IA sans clé" do
    for path <- ["/", "/llms.txt"] do
      conn = conn(:get, path) |> GatewayWeb.Router.call(GatewayWeb.Router.init([]))
      assert conn.status == 200
      assert conn.resp_body == @doc_md
    end
  end

  test "chaque route publique /v1 est documentée" do
    for %{path: "/v1/" <> _ = path} <- Phoenix.Router.routes(GatewayWeb.Router) do
      documented =
        path
        |> String.replace(~r/:(\w+)/, "{\\1}")
        |> String.replace("/*path", "/")

      assert @doc_md =~ documented, "route #{path} absente de priv/llms.txt"
    end
  end

  test "les métriques de signaux et l'accès restreint au SDK sont documentés" do
    assert @doc_md =~ ~s("metric":"price_variation")
    assert @doc_md =~ "Not every account has access today"
    assert @doc_md =~ "functions_disabled"
  end
end
