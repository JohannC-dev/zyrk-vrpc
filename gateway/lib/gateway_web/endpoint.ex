defmodule GatewayWeb.Endpoint do
  use Phoenix.Endpoint, otp_app: :gateway

  socket("/v1/stream", GatewayWeb.StreamSocket,
    websocket: [connect_info: [:x_headers], timeout: 90_000, max_frame_size: 65_536],
    longpoll: false
  )

  plug(Plug.RequestId)

  plug(GatewayWeb.Plugs.Parsers,
    parsers: [:json],
    pass: ["application/json"],
    json_decoder: Jason
  )

  plug(GatewayWeb.Router)
end
