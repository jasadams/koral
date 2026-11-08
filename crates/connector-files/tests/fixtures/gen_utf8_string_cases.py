#!/usr/bin/env python3
"""Writes the byte sequences (hex, one per line) for Utf8StringRun.java."""
import itertools, random, sys

def main(out):
    interesting = [0x00, 0x41, 0x7F, 0x80, 0x8F, 0x90, 0x9F, 0xA0, 0xBF, 0xC0, 0xC1, 0xC2, 0xDF, 0xE0, 0xE1, 0xED, 0xEF, 0xF0, 0xF1, 0xF4, 0xF5, 0xF8, 0xFF]
    cases = [""]
    for n in (1, 2, 3):
        for t in itertools.product(interesting, repeat=n):
            cases.append(bytes(t).hex())
    r = random.Random(9)
    for _ in range(6000):
        cases.append(bytes(r.choice(interesting) for _ in range(r.randint(4, 12))).hex())
    cases.append("eda080" + "61")
    cases.append("61eda080eda080")
    open(out, "w").write("\n".join(cases) + "\n")

main(sys.argv[1])
