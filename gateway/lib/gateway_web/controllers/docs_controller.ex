defmodule GatewayWeb.DocsController do
  @moduledoc "Documentation publique destinée aux agents IA, servie à la racine."
  use Phoenix.Controller, formats: []

  @path Path.expand("../../../priv/llms.txt", __DIR__)
  @external_resource @path
  @doc_md File.read!(@path)

  def index(conn, _) do
    conn
    |> put_resp_content_type("text/markdown")
    |> put_resp_header("cache-control", "public, max-age=300")
    |> send_resp(200, @doc_md)
  end
end
