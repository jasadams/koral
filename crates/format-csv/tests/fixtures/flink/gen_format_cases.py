#!/usr/bin/env python3
"""Writes the `kind|argument` cases of FormatRun.java."""
import random, struct, sys

def main(out):
    r = random.Random(int(sys.argv[2]) if len(sys.argv) > 2 else 41)
    cases = []
    specials_d = [0.0, -0.0, 1.0, -1.0, 0.1, 0.001, 0.0009999, 1e7, 9999999.0, 10000000.0, 1.0E-3, 123456789.0, 1e21, 1e22, 1e23, 9.999999999999999e22,
                  4.9e-324, 2.2250738585072014e-308, 1.7976931348623157e308, float('inf'), float('-inf'), float('nan'), 2**53, 2**-1022, 5e-324, 1e-5,
                  100.0, 12345.6789, 0.5, 1/3, 2/3, 1e100, 123456.789e3, 1.0E10, 2e-7]
    for d in specials_d:
        cases.append("D|%016x" % struct.unpack('>Q', struct.pack('>d', d))[0])
    for _ in range(12000):
        cases.append("D|%016x" % r.getrandbits(64))
    for e in range(-330, 310):
        for m in (1, 2, 5, 9):
            d = float("%de%d" % (m, e)) if abs(e) < 309 else 0.0
            cases.append("D|%016x" % struct.unpack('>Q', struct.pack('>d', d))[0])
    specials_f = [0.0, -0.0, 1.0, 0.1, 0.001, 1e7, 1.4e-45, 3.4028235e38, 1e-3, 16777216.0, 1e10, 1.17549435e-38, 3.0e10, 100.0]
    for f in specials_f:
        cases.append("F|%08x" % struct.unpack('>I', struct.pack('>f', f))[0])
    cases += ["F|7fc00000", "F|ff800000", "F|7f800000", "F|00000001", "F|80000001"]
    for _ in range(12000):
        cases.append("F|%08x" % r.getrandbits(32))
    for e in range(-45, 39):
        for m in (1, 2, 5, 9):
            try:
                f = struct.unpack('>f', struct.pack('>f', float("%de%d" % (m, e))))[0]
            except OverflowError:
                continue
            cases.append("F|%08x" % struct.unpack('>I', struct.pack('>f', f))[0])
    for day in [0, 1, -1, 365, -365, 19416, 2932896, 2932897, -719528, -719529, 100000000, 2147483647, -2147483648,
                -141427, -141428, 3652059, 3652060, -62167219200000 // 86400000]:
        cases.append("DATE|%d" % day)
    for _ in range(1500):
        cases.append("DATE|%d" % r.choice([r.randint(-800000, 3000000), r.randint(-2**31, 2**31 - 1)]))
    for ms in [0, 1, 999, 1000, 43932232, 86399999, 86400000, -1, 2**31 - 1, -2**31, 43932000, 3600000]:
        cases.append("TIME|%d" % ms)
    for _ in range(600):
        cases.append("TIME|%d" % r.randint(-1000, 86400999))
    for kind in ("TS3", "TSL", "TSS"):
        for ms in [0, -1, 1, 1677587696123, -62167219200000, 253402300799999, 253402300800000, -62198755200000, 5336474011822303232, -9223372036854775808, 9223372036854775807, 86399999, -86400000]:
            for nano in (0, 1, 999999, 456789, 123000, 500000):
                cases.append("%s|%d.%d" % (kind, ms, nano))
        for _ in range(1500):
            cases.append("%s|%d.%d" % (kind, r.randint(-10**14, 10**14), r.choice([0, r.randint(0, 999999)])))
    for n in range(0, 8):
        for _ in range(60):
            cases.append("B|" + bytes(r.getrandbits(8) for _ in range(n)).hex())
    cases.append("B|")
    open(out, "w").write("\n".join(cases) + "\n")

main(sys.argv[1])
