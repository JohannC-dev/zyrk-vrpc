defmodule Gateway.PriceEvents do
  @moduledoc "Validation of the Rust price event contract."
  def validate(%{
        "instance" => instance,
        "headSeq" => head,
        "gap" => gap,
        "items" => items,
        "rules" => statuses
      })
      when is_binary(instance) and is_integer(head) and head >= 0 and is_boolean(gap) and
             is_list(items) and is_list(statuses) do
    if length(items) <= 1000 and length(statuses) <= 128 and
         Enum.all?(items, &valid_event?(&1, instance)) and Enum.all?(statuses, &valid_status?/1),
       do: {:ok, instance, head, gap, items, statuses},
       else: :error
  end

  def validate(_), do: :error

  defp valid_status?(%{"ruleId" => rule, "state" => state, "epoch" => epoch}) do
    is_binary(rule) and state in ["ready", "warming_up", "capacity_limited"] and
      is_integer(epoch) and epoch >= 0
  end

  defp valid_status?(_), do: false

  defp valid_event?(
         %{
           "type" => "coverage_gap",
           "instance" => instance,
           "publishSeq" => seq,
           "mint" => mint,
           "epoch" => epoch,
           "coverageSinceMs" => since
         },
         expected
       ) do
    instance == expected and is_integer(seq) and seq > 0 and is_binary(mint) and
      is_integer(epoch) and epoch >= 0 and is_integer(since)
  end

  defp valid_event?(
         %{
           "instance" => instance,
           "publishSeq" => seq,
           "ruleId" => rule,
           "metric" => "price_variation",
           "type" => "signal",
           "series" => %{"mint" => mint, "pool" => pool},
           "legs" => legs,
           "epoch" => epoch
         },
         expected
       ) do
    instance == expected and is_integer(seq) and seq > 0 and is_binary(rule) and
      is_binary(mint) and is_binary(pool) and is_integer(epoch) and epoch >= 0 and
      is_list(legs) and length(legs) in 1..2 and Enum.all?(legs, &valid_leg?/1)
  end

  defp valid_event?(_, _), do: false

  defp valid_leg?(%{
         "direction" => dir,
         "proof" => %{"start" => a, "end" => b, "elapsedMs" => elapsed}
       }) do
    dir in ["rise", "fall"] and valid_point?(a) and valid_point?(b) and
      a["timeMs"] <= b["timeMs"] and a["operationSeq"] < b["operationSeq"] and
      elapsed == b["timeMs"] - a["timeMs"] and elapsed in 0..3_600_000
  end

  defp valid_leg?(_), do: false

  defp valid_point?(%{"timeMs" => time, "operationSeq" => seq, "quoteRaw" => q, "tokenRaw" => t}) do
    is_integer(time) and is_integer(seq) and positive?(q) and positive?(t)
  end

  defp valid_point?(_), do: false

  defp positive?(s) when is_binary(s) do
    case Integer.parse(s) do
      {n, ""} when n > 0 -> true
      _ -> false
    end
  end

  defp positive?(_), do: false

  def valid_order?(items, after_seq, head) do
    last =
      Enum.reduce_while(items, after_seq, fn item, prev ->
        seq = item["publishSeq"]
        if seq == prev + 1 and seq <= head, do: {:cont, seq}, else: {:halt, :invalid}
      end)

    last != :invalid and (last == head or length(items) == 1000)
  end
end
