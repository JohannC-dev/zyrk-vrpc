defmodule Gateway.ConvexSync.ProtocolTest do
  use ExUnit.Case, async: true
  alias Gateway.ConvexSync.Protocol

  defp transition(mods) do
    Jason.encode!(%{
      type: "Transition",
      startVersion: %{querySet: 0, ts: "AAAAAAAAAAA=", identity: 0},
      endVersion: %{querySet: 1, ts: "AQAAAAAAAAA=", identity: 1},
      modifications: mods
    })
  end

  test "sync URL follows the deployment scheme" do
    assert Protocol.sync_url("https://x.convex.cloud", "1.49.0") ==
             "wss://x.convex.cloud/api/1.49.0/sync"

    assert Protocol.sync_url("http://127.0.0.1:3210", "1.0.0") ==
             "ws://127.0.0.1:3210/api/1.0.0/sync"
  end

  test "session ids are UUID v4" do
    assert Protocol.session_id() =~
             ~r/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/
  end

  test "QueryUpdated values are normalized (integral floats, $integer)" do
    json =
      transition([
        %{
          type: "QueryUpdated",
          queryId: 0,
          value: %{
            "limits" => %{"rpm" => 60.0, "ratio" => 0.5},
            "big" => %{"$integer" => "BwAAAAAAAAA="}
          },
          logLines: [],
          journal: nil
        },
        %{type: "QueryUpdated", queryId: 7, value: 1, logLines: [], journal: nil}
      ])

    assert {[{:query_updated, value}], nil} = Protocol.decode(json, nil)
    assert value == %{"limits" => %{"rpm" => 60, "ratio" => 0.5}, "big" => 7}
  end

  test "failures, auth errors, pings" do
    failed =
      transition([%{type: "QueryFailed", queryId: 0, errorMessage: "unauthorized", logLines: []}])

    assert {[{:query_failed, "unauthorized"}], nil} = Protocol.decode(failed, nil)
    assert {[:ping], nil} = Protocol.decode(~s({"type":"Ping"}), nil)

    assert {[{:auth_error, "bad"}], nil} =
             Protocol.decode(~s({"type":"AuthError","error":"bad","baseVersion":0}), nil)

    assert {[{:fatal, _}], nil} = Protocol.decode("not json", nil)
  end

  test "transition chunks are assembled in order" do
    json = transition([%{type: "QueryUpdated", queryId: 0, value: %{"keys" => []}, logLines: []}])
    {a, b} = String.split_at(json, div(byte_size(json), 2))

    chunk =
      &Jason.encode!(%{
        type: "TransitionChunk",
        chunk: &1,
        partNumber: &2,
        totalParts: 2,
        transitionId: "t"
      })

    assert {[], buffer} = Protocol.decode(chunk.(a, 0), nil)
    assert {[:ping], ^buffer} = Protocol.decode(~s({"type":"Ping"}), buffer)
    assert {[{:query_updated, %{"keys" => []}}], nil} = Protocol.decode(chunk.(b, 1), buffer)

    assert {[{:fatal, _}], nil} = Protocol.decode(chunk.(b, 1), nil)
  end
end
