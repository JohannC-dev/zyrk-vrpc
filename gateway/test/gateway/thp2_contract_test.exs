defmodule Gateway.Thp2ContractTest do
  use ExUnit.Case, async: false

  setup do
    previous = Application.get_env(:gateway, :rust_req_options)
    url = Application.get_env(:gateway, :rust_url)
    Application.put_env(:gateway, :rust_url, "http://stub")

    on_exit(fn ->
      if previous,
        do: Application.put_env(:gateway, :rust_req_options, previous),
        else: Application.delete_env(:gateway, :rust_req_options)

      Application.put_env(:gateway, :rust_url, url)
    end)
  end

  defp upstream(version, body) do
    Application.put_env(:gateway, :rust_req_options,
      plug: fn conn ->
        conn
        |> Plug.Conn.put_resp_header("content-type", "application/json")
        |> Plug.Conn.put_resp_header("x-contract-version", version)
        |> Plug.Conn.resp(200, Jason.encode!(body))
      end
    )
  end

  test "accepts THP2 contract 2 and refuses canonical contract 1" do
    upstream("2", %{storage: "THP2"})
    assert {:ok, 200, %{"storage" => "THP2"}} = Gateway.Rust.get("/internal/v1/contract")
    upstream("1", %{contract: 1})
    assert {:error, {:contract_mismatch, 1}} = Gateway.Rust.get("/internal/v1/contract")
  end

  test "history preparation keeps its explanation and retry delay through the public API" do
    body = %{
      "error" => "history_preparing",
      "detail" => %{
        "message" => "History for the requested period is still being prepared.",
        "retryAfterSeconds" => 30,
        "coverage" => %{"preparing" => true}
      }
    }

    Application.put_env(:gateway, :rust_req_options,
      plug: fn conn ->
        assert conn.query_params["allow_partial"] == "true"

        conn
        |> Plug.Conn.put_resp_header("content-type", "application/json")
        |> Plug.Conn.put_resp_header("x-contract-version", "2")
        |> Plug.Conn.resp(503, Jason.encode!(body))
      end
    )

    mint = "78oUjGKTgHiFGqsKE4BiVdK6CPqB6nm7kZvWdpd2ka7E"

    conn =
      Plug.Test.conn(:get, "/")
      |> Plug.Conn.put_private(:phoenix_format, "json")
      |> GatewayWeb.HistoryController.token_totals(%{"mint" => mint, "allow_partial" => "true"})

    assert conn.status == 503
    assert Jason.decode!(conn.resp_body) == body
    assert Plug.Conn.get_resp_header(conn, "retry-after") == ["30"]
    assert Plug.Conn.get_resp_header(conn, "cache-control") == ["no-store"]
  end

  test "trade lists forward the chain order and market parameters, not unknown ones" do
    Application.put_env(:gateway, :rust_req_options,
      plug: fn conn ->
        assert conn.query_params["order"] == "chain"
        assert conn.query_params["market"] == "true"
        refute Map.has_key?(conn.query_params, "other")

        conn
        |> Plug.Conn.put_resp_header("content-type", "application/json")
        |> Plug.Conn.put_resp_header("x-contract-version", "3")
        |> Plug.Conn.resp(200, Jason.encode!(%{items: [], sort: "chain_within_hour"}))
      end
    )

    mint = "78oUjGKTgHiFGqsKE4BiVdK6CPqB6nm7kZvWdpd2ka7E"

    conn =
      Plug.Test.conn(:get, "/")
      |> Plug.Conn.put_private(:phoenix_format, "json")
      |> GatewayWeb.HistoryController.token_operations(%{
        "mint" => mint,
        "order" => "chain",
        "market" => "true",
        "other" => "x"
      })

    assert conn.status == 200
    assert Jason.decode!(conn.resp_body)["sort"] == "chain_within_hour"
  end

  test "a query work limit reaches the client as 429, not 502" do
    body = %{"error" => "query_work_limit", "detail" => %{"hint" => "narrow the window"}}

    Application.put_env(:gateway, :rust_req_options,
      plug: fn conn ->
        conn
        |> Plug.Conn.put_resp_header("content-type", "application/json")
        |> Plug.Conn.put_resp_header("x-contract-version", "2")
        |> Plug.Conn.resp(429, Jason.encode!(body))
      end
    )

    conn =
      Plug.Test.conn(:get, "/")
      |> Plug.Conn.put_private(:phoenix_format, "json")
      |> GatewayWeb.HistoryController.volume_search(%{"since" => "0", "until" => "3600"})

    assert conn.status == 429
    assert Jason.decode!(conn.resp_body) == body
    assert Plug.Conn.get_resp_header(conn, "retry-after") == ["5"]
  end

  test "an exhausted publication buffer resynchronizes without replay" do
    upstream("2", %{gap: true, headSeq: 50, items: []})

    assert {:noreply, %{after: 50, failures: 0}} =
             Gateway.EventPoller.handle_info(:poll, %{after: 10, failures: 2})

    assert Gateway.EventPoller.status()["upstream"] == "unavailable"
  end

  test "live trades are polled with their market and reach trades: subscribers with it" do
    mint = "78oUjGKTgHiFGqsKE4BiVdK6CPqB6nm7kZvWdpd2ka7E"

    market = %{
      "quoteReserveRaw" => "85000000000",
      "virtualQuoteReserveRaw" => "17582772950",
      "virtualTokenReserveRaw" => nil
    }

    item = %{
      "mint" => mint,
      "quote" => %{"mint" => "So11111111111111111111111111111111111111112", "raw" => "1"},
      "publishSeq" => 11,
      "cumulativeQuoteRawAfter" => nil,
      "signalEligible" => true,
      "sinceCreationComplete" => false,
      "market" => market
    }

    Application.put_env(:gateway, :rust_req_options,
      plug: fn conn ->
        # Without it the internal feed strips `market` from trades.
        assert conn.query_params["market"] == "true"

        conn
        |> Plug.Conn.put_resp_header("content-type", "application/json")
        |> Plug.Conn.put_resp_header("x-contract-version", "2")
        |> Plug.Conn.resp(200, Jason.encode!(%{headSeq: 11, items: [item]}))
      end
    )

    Phoenix.PubSub.subscribe(Gateway.PubSub, "token:" <> mint)

    assert {:noreply, %{after: 11, failures: 0}} =
             Gateway.EventPoller.handle_info(:poll, %{after: 10, failures: 0})

    assert_receive {:op, %Gateway.Event{raw: %{"market" => ^market}}}

    assert {:noreply, %{after: 11}} =
             Gateway.EventPoller.handle_info(:poll, %{after: nil, failures: 0})
  end

  test "nullable signatures and unknown lifetime totals still deliver trades" do
    raw = %{
      "mint" => "78oUjGKTgHiFGqsKE4BiVdK6CPqB6nm7kZvWdpd2ka7E",
      "quote" => %{"mint" => "So11111111111111111111111111111111111111112", "raw" => "1"},
      "signature" => nil,
      "publishSeq" => 1,
      "cumulativeQuoteRawAfter" => nil,
      "signalEligible" => true,
      "sinceCreationComplete" => false
    }

    assert {:ok, event} = Gateway.Event.parse(raw)
    assert {:ok, sub} = Gateway.Signals.new("test", %{"scope" => "global", "threshold" => "1"})
    assert {:none, ^sub} = Gateway.Signals.on_event(sub, event)
    assert event.raw["signature"] == nil
  end
end
