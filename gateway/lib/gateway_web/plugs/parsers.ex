defmodule GatewayWeb.Plugs.Parsers do
  @moduledoc """
  JSON bodies everywhere, except the user storage routes
  (`/v1/functions/storage/*`): their bodies are files of any type, streamed
  to funrun by `GatewayWeb.FunctionsController.storage/2`, never parsed nor
  buffered whole.
  """
  @behaviour Plug

  @impl true
  def init(opts), do: Plug.Parsers.init(opts)

  @impl true
  def call(%Plug.Conn{path_info: ["v1", "functions", "storage" | _]} = conn, _opts), do: conn
  def call(conn, opts), do: Plug.Parsers.call(conn, opts)
end
