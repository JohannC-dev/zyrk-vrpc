defmodule Gateway.SignalsTest do
  use ExUnit.Case, async: true
  alias Gateway.Signals

  @mint "78oUjGKTgHiFGqsKE4BiVdK6CPqB6nm7kZvWdpd2ka7E"
  @sol "So11111111111111111111111111111111111111112"

  defp ev(cum, amount, opts \\ []) do
    {:ok, event} =
      Gateway.Event.parse(%{
        "publishSeq" => 1,
        "mint" => Keyword.get(opts, :mint, @mint),
        "quote" => %{"mint" => @sol, "raw" => Integer.to_string(amount)},
        "cumulativeQuoteRawAfter" => Integer.to_string(cum),
        "signalEligible" => Keyword.get(opts, :live, true),
        "sinceCreationComplete" => Keyword.get(opts, :complete, true)
      })

    event
  end

  test "threshold parsing is exact" do
    assert Signals.parse_threshold("1.5", 9) == {:ok, 1_500_000_000}
    assert Signals.parse_threshold("100", 9) == {:ok, 100_000_000_000}
    assert Signals.parse_threshold("1.0000000001", 9) == :error
    assert Signals.parse_threshold("-1", 9) == :error
  end

  test "targeted: immediate when already reached, then never repeated" do
    {:ok, s} = Signals.new("a", %{"scope" => "token", "mint" => @mint, "threshold" => "1"})
    totals = %{cumulative: 2_000_000_000, complete: true}
    assert {:fire, s} = Signals.on_subscribe(s, totals)
    assert {:none, _} = Signals.on_event(s, ev(3_000_000_000, 1_000_000_000))
  end

  test "targeted: incomplete cumulative stays pending and never fires" do
    {:ok, s} = Signals.new("a", %{"scope" => "token", "mint" => @mint, "threshold" => "1"})
    totals = %{cumulative: 0, complete: false}
    assert {:pending_incomplete, s} = Signals.on_subscribe(s, totals)
    assert {:none, _} = Signals.on_event(s, ev(2_000_000_000, 2_000_000_000, complete: false))
  end

  test "targeted: fires on first live crossing" do
    {:ok, s} = Signals.new("a", %{"scope" => "token", "mint" => @mint, "threshold" => "1"})

    {:wait, s} =
      Signals.on_subscribe(s, %{cumulative: 1, complete: true})

    assert {:none, s} = Signals.on_event(s, ev(500_000_000, 499_999_999))
    assert {:fire, s} = Signals.on_event(s, ev(1_200_000_000, 700_000_000))
    assert {:none, _} = Signals.on_event(s, ev(5_000_000_000, 3_800_000_000))
  end

  test "global: future crossings only, no catch-up, no backfill" do
    {:ok, s} = Signals.new("g", %{"scope" => "global", "threshold" => "1"})
    # déjà au-dessus avant cette opération : pas de signal
    assert {:none, s} = Signals.on_event(s, ev(5_000_000_000, 1_000_000_000))
    # franchissement découvert en rattrapage : pas de signal
    assert {:none, s} = Signals.on_event(s, ev(1_500_000_000, 1_000_000_000, live: false))
    other = "So11111111111111111111111111111111111111113"
    assert {:fire, s} = Signals.on_event(s, ev(1_500_000_000, 1_000_000_000, mint: other))
    assert {:none, _} = Signals.on_event(s, ev(1_600_000_000, 1_000_000_000, mint: other))
  end

  test "rejects invalid mint" do
    assert {:error, :invalid_mint} =
             Signals.new("x", %{"scope" => "token", "mint" => "../x", "threshold" => "1"})
  end

  test "malformed event quantities are rejected and null cumulative is safe" do
    raw = %{
      "publishSeq" => 1,
      "mint" => @mint,
      "quote" => %{"mint" => @sol, "raw" => "bad"},
      "cumulativeQuoteRawAfter" => "1",
      "signalEligible" => true,
      "sinceCreationComplete" => true
    }

    assert :error = Gateway.Event.parse(raw)
    raw = put_in(raw, ["quote", "raw"], "1") |> Map.put("cumulativeQuoteRawAfter", nil)
    assert {:ok, event} = Gateway.Event.parse(raw)
    assert {:ok, sub} = Signals.new("a", %{"scope" => "global", "threshold" => "1"})
    assert {:none, _} = Signals.on_event(sub, event)
  end
end
