#!/usr/bin/env python3
"""Writes the `year|month|day|hour|minute|second|nano` cases for TimestampRun.java."""
import random, sys

def main(out):
    r = random.Random(3)
    cases = []
    years = [0, 1, 4, 100, 400, 1582, 1600, 1900, 1969, 1970, 1999, 2000, 2023, 2100, 9999, 10000, -1, -4, -100, -400, -999999999, 999999999,
             -1000000000, 1000000000, 250000000, -250000000, 292277026, -292277026, 292278994, 300000000]
    for y in years:
        for m in (0, 1, 2, 3, 12, 13):
            for d in (0, 1, 28, 29, 30, 31, 32):
                cases.append((y, m, d, 0, 0, 0, 0))
        for h, mi, s, n in [(0, 0, 0, 0), (23, 59, 59, 999999999), (24, 0, 0, 0), (12, 60, 0, 0), (12, 0, 60, 0), (12, 0, 0, 1000000000),
                            (12, 34, 56, 123456789), (0, 0, 0, 999999), (0, 0, 0, 1000000), (0, 0, 0, 1)]:
            cases.append((y, 2, 28, h, mi, s, n))
            cases.append((y, 12, 31, h, mi, s, n))
    for _ in range(2500):
        cases.append((r.randint(-3000, 12000), r.randint(1, 12), r.randint(1, 31), r.randint(0, 23), r.randint(0, 59), r.randint(0, 59), r.randint(0, 999999999)))
    open(out, "w").write("\n".join("|".join(map(str, c)) for c in cases) + "\n")

main(sys.argv[1])
