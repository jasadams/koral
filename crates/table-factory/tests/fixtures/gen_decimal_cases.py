#!/usr/bin/env python3
"""Writes the `hexinput|precision|scale` cases for DecimalRun.java."""
import random, sys

def main(out):
    r = random.Random(7)
    cases = []
    fixed = ["", "-", "+", "abc", "1.2.3", "1e", "1e+", "1ea", "1e5", "1E+5", ".5", "5.", "  1", "1 ", "1,2", "--1", "+-1",
             "1e2147483648", "0x10", "١٢٣", "1_0", "e5", ".", "-.", "1.e2", "1e0.5", "NaN", "Infinity", "1d",
             "00012.500", "-0.000", "1e2147483647", "0", "-0", "0.0", "123.455", "123.445", "-123.455",
             "99999999999999999999999999999999999999", "999999999999999999999999999999999999999", "0.5", "0.05", "0.005",
             "-0.5", "1e38", "1e-38", "1e39", "12345678901234567890.1234567890", "٣.١٤",
             "0e2147483647", "0e2147483648", "0e-2147483648", "-0e2147483647", "0.00e2147483647", "0e100000", "0e-100000",
             "1e-100000",
             "1e4096", "1e4097", "0.001", "0.0015", "123", "-0.0001"]
    pairs = [(10, 2), (38, 0), (5, 5), (18, 6), (38, 38), (3, 1), (1, 3), (2, 5), (10, 4), (38, 18), (1, 1), (4, 9)]
    for f in fixed:
        for p, s in pairs:
            cases.append((f, p, s))
    # Scale changes whose power of ten Java cannot build; only at scale 2, where the distance
    # is exactly the one named (715827883 is the first power of ten Java refuses).
    for special in ["1e-715827885", "1e-2147483647", "1e-2147483648", "5e-2147483647", "1e715827881", "1e-1000000"]:
        cases.append((special, 10, 2))
    alpha = "0123456789.-+eE "
    for _ in range(3000):
        t = "".join(r.choice(alpha) for _ in range(r.randint(0, 24)))
        p = r.choice([1, 5, 10, 18, 19, 30, 38]); s = r.randint(0, 38)
        cases.append((t, p, s))
    for _ in range(2000):
        d = r.randint(1, 45); digs = "".join(r.choice("0123456789") for _ in range(d))
        pos = r.randint(0, d); t = digs[:pos] + ("." + digs[pos:] if r.random() < .7 else digs[pos:])
        if r.random() < .3: t += "e" + str(r.randint(-50, 50))
        if r.random() < .3: t = "-" + t
        p = r.choice([5, 10, 18, 19, 30, 38]); s = r.randint(0, 38)
        cases.append((t, p, s))
    open(out, "w").write("\n".join("%s|%d|%d" % (c.encode().hex(), p, s) for c, p, s in cases) + "\n")

main(sys.argv[1])
