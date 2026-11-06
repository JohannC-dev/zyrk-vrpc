defmodule Gateway.PriceSignals do
  @moduledoc "Shared Rust rules with connection-owned, renewable leases."

  def new(id, p) do
    spec = Map.take(p, ["scope", "mint", "mode", "factor", "durationMs"])
    scope = spec["scope"]
    mint = spec["mint"]

    if p["metric"] == "price_variation" and
         ((scope == "global" and is_nil(mint)) or
            (scope == "token" and is_binary(mint) and Gateway.Address.valid?(mint))) and
         spec["mode"] in ["rise", "fall", "both"] and
         is_integer(spec["factor"]) and spec["factor"] in 2..11 and
         is_integer(spec["durationMs"]) and spec["durationMs"] in 15_000..3_600_000 and
         Map.keys(p) -- ["metric", "scope", "mint", "mode", "factor", "durationMs"] == [] do
      {:ok, %{id: id, spec: spec, rule: nil, instance: nil, after: 0, available: false}}
    else
      {:error, :invalid_price_rule}
    end
  end

  def binding(%{
        "ruleId" => rule,
        "instance" => instance,
        "afterSeq" => seq,
        "leaseMs" => 60_000,
        "status" => %{"ruleId" => rule, "state" => state, "epoch" => epoch} = status
      })
      when is_binary(rule) and is_binary(instance) and is_integer(seq) and seq >= 0 and
             state in ["ready", "warming_up", "capacity_limited"] and is_integer(epoch) and
             epoch >= 0 do
    {:ok, %{rule: rule, instance: instance, after: seq}, status}
  end

  def binding(_), do: :error
end
