#!/usr/bin/env python3
"""Check the proposed shared monotone queues against an exhaustive oracle.

Design experiment only; neither a production engine nor a performance benchmark.
"""

from fractions import Fraction
from itertools import product
import random


FACTORS = (Fraction(3, 2), Fraction(2), Fraction(3), Fraction(11))
HORIZONS = (15, 30, 60, 3600)


def latest_candidate(queue, price, factor, up):
    lo, hi = 0, len(queue)
    while lo < hi:
        mid = (lo + hi) // 2
        previous = queue[mid][2]
        qualifies = price >= previous * factor if up else previous >= price * factor
        if qualifies:
            lo = mid + 1
        else:
            hi = mid
    return queue[lo - 1] if lo else None


def verify(points, observed=None):
    low, high, history = [], [], []
    # Independent leg durations, thresholds, and shared lookback.
    rules = (
        (Fraction(2), 15, Fraction(3), 30, 60),
        (Fraction(3), 60, Fraction(2), 15, 30),
        (Fraction(11), 3600, Fraction(3, 2), 3600, 3600),
    )
    remembered = [[None, None] for _ in rules]
    all_witnesses = [[[], []] for _ in rules]
    checks = 0
    for index, (time, raw_price) in enumerate(points):
        price = Fraction(raw_price)
        point = (time, index, price)
        low = [p for p in low if p[0] >= time - 3600]
        high = [p for p in high if p[0] >= time - 3600]
        for up, queue in ((True, low), (False, high)):
            for factor in FACTORS:
                candidate = latest_candidate(queue, price, factor, up)
                eligible = [
                    p for p in history
                    if p[0] >= time - 3600
                    and (price >= p[2] * factor if up else p[2] >= price * factor)
                ]
                expected = eligible[-1] if eligible else None
                assert candidate == expected, (points, point, factor, up, candidate, expected)
                for duration in HORIZONS:
                    found = candidate is not None and time - candidate[0] <= duration
                    exhaustive = any(time - p[0] <= duration for p in eligible)
                    assert found == exhaustive
                    checks += 1

        combinations = []
        for rule_index, (rise, rise_time, fall, fall_time, window) in enumerate(rules):
            for leg, (up, factor, duration, queue) in enumerate((
                (True, rise, rise_time, low), (False, fall, fall_time, high)
            )):
                candidate = latest_candidate(queue, price, factor, up)
                previous = remembered[rule_index][leg]
                if candidate is not None and time - candidate[0] <= duration:
                    if previous is None or candidate[:2] > previous[0][:2]:
                        remembered[rule_index][leg] = (candidate, point)
                for start in history:
                    if time - start[0] <= duration and (
                        price >= start[2] * factor if up else start[2] >= price * factor
                    ):
                        all_witnesses[rule_index][leg].append((start, point))
            compact = all(
                w is not None and w[0][0] >= time - window
                for w in remembered[rule_index]
            )
            exhaustive = all(
                any(w[0][0] >= time - window for w in witnesses)
                for witnesses in all_witnesses[rule_index]
            )
            assert compact == exhaustive, (points, point, rules[rule_index])
            combinations.append(compact)
            checks += 1

        if observed is not None:
            observed.append(combinations)

        while low and low[-1][2] >= price:
            low.pop()
        while high and high[-1][2] <= price:
            high.pop()
        low.append(point)
        high.append(point)
        history.append(point)
    return checks


def verify_amount_filter():
    # Fixtures use one series and fixed decimals, so raw quantity ratios suffice.
    minimum = 13
    cases = (
        # A low-notional peak or trough must not provide either leg.
        ([(0, 1200, 1200), (1, 12, 1), (2, 1200, 1200)], False),
        ([(0, 1200, 1200), (1, 1, 12), (2, 1200, 1200)], False),
        # Equality with the minimum is admitted; one eligible peak can qualify.
        ([(0, 1200, 1200), (1, 13, 1), (2, 1200, 1200)], True),
        # Filtering a later dust trade must not remove an earlier valid witness.
        ([(0, 1200, 1200), (1, 1300, 100), (2, 1, 100), (3, 1200, 1200)], True),
    )
    checks = 0
    for operations, expected_both in cases:
        admitted = [(time, Fraction(quote, token)) for time, quote, token in operations
                    if quote >= minimum]
        states = []
        checks += verify(admitted, states)
        assert states[-1][0] == expected_both, (operations, states)
        assert states[-1][2] == expected_both, (operations, states)
        checks += 2
    # Deliberately show that the two dust cases would qualify without filtering.
    for operations, _ in cases[:2]:
        states = []
        checks += verify([(t, Fraction(q, token)) for t, q, token in operations], states)
        assert states[-1][0] and states[-1][2]
        checks += 2
    return checks


def main():
    cases = 0
    checks = 0
    for prices in product((1, 2, 4), repeat=6):
        for times in ((0, 0, 15, 30, 3600, 3601), (0, 14, 15, 16, 29, 30)):
            checks += verify(list(zip(times, prices)))
            cases += 1
    rng = random.Random(20261106)
    for _ in range(100):
        time = 0
        points = []
        for _ in range(60):
            time += rng.choice((0, 1, 14, 15, 16, 30, 60, 3599, 3600, 3601))
            points.append((time, Fraction(rng.randrange(1, 1000), rng.randrange(1, 100))))
        checks += verify(points)
        cases += 1
    for prices in (range(1, 81), range(80, 0, -1), [7] * 80, [1, 11] * 40):
        checks += verify(list(enumerate(prices)))
        cases += 1
    print(f"OK: {cases} curves, {checks} predicate comparisons; exhaustive oracle agrees.")
    filter_checks = verify_amount_filter()
    print(f"OK: 6 amount-filter scenarios, {filter_checks} additional checks.")


if __name__ == "__main__":
    main()
