#!/usr/bin/env python3
"""Writes the `mode|types|options|rows` cases of SerRun.java.

mode S: the serialization schema over one row; mode B: the bulk writer over `~`-separated
steps (`F` is a flush, anything else a row). Types: INT, ARR:INT, ROW:A/B, DEC(p;s), ...
Options: delim/quote/esc (hex code unit, `-` disables the quote), arr, nul, sci (mode S), ren (mode B:
the schema's columns are named <ren>0, <ren>1, ..).
Row tokens (a string `s` token may contain `{n*hex}`, n repeats of the hex units): n, b0/b1, ib/is/ii/il<number>, f<hex>, d<hex>, s<hex utf-16>, y<hex>, D<unscaled>/<scale>,
T<ms>.<nano>, [..], (..).
"""
import random, struct, sys

def units(s):
    b = s.encode("utf-16-be")
    return b.hex()

def S(s):
    return "s" + units(s)

def R(count, s):
    return "{%d*%s}" % (count, units(s))

def long_text(length, body):
    """A string of exactly `length` UTF-16 units made of `body` repeated."""
    per = len(body.encode("utf-16-be")) // 2
    count = length // per
    return R(count, body) + units("a" * (length - count * per))

def F(x):
    return "f%08x" % struct.unpack(">I", struct.pack(">f", x))[0]

def D(x):
    return "d%016x" % struct.unpack(">Q", struct.pack(">d", x))[0]

STRINGS = [
    "", "a", "abc", " ", " a", "a ", "a b", "a,b", "a;b", "a|b", "a\tb", "a\"b", "\"", "\"\"", "a'b", "'", "a\\b", "\\", "a\nb", "a\rb", "a\r\nb", "\n", "\r",
    "null", "NULL", "\\N", "x" * 24, "x" * 25, "x" * 23, "é", "é😀", "😀", "日本語", "a" * 100, "a\"" * 30, "a\\" * 30, "tab\there", "semi;colon", "q'uote",
    "\u0000", "\u001f", "\u007f", "\u0080", "~", "!", "#", "$", "a!b", "a#b", "ab cd", " ", "-", "+", "=", "@", "1,5", "\"quoted\"", "'q'", "a;b;c;d;e;f;g;h;i;j;k;l",
]

def type_values(t, r):
    if t == "BOOLEAN": return ["b0", "b1"]
    if t == "TINYINT": return ["ib0", "ib-128", "ib127", "ib-1"]
    if t == "SMALLINT": return ["is0", "is-32768", "is32767", "is77"]
    if t == "INT": return ["ii0", "ii-2147483648", "ii2147483647", "ii42", "ii-1"]
    if t == "BIGINT": return ["il0", "il-9223372036854775808", "il9223372036854775807", "il123456789012", "il-1"]
    if t == "FLOAT":
        return [F(x) for x in (0.0, -0.0, 1.0, 1.5, 0.1, 1e10, 1e-10, 3.4028235e38, 1.4e-45, float("nan"), float("inf"), float("-inf"), 100.0, 1234567.0, 12345678.0, 0.001, 0.0001, 33.3)]
    if t == "DOUBLE":
        return [D(x) for x in (0.0, -0.0, 1.0, 1.5, 0.1, 1e22, 1e-10, 1.7976931348623157e308, 5e-324, float("nan"), float("inf"), float("-inf"), 100.0, 1234567.0, 12345678.0, 0.001, 0.0001, 1/3, 123456789.123456789)]
    if t == "STRING": return [S(x) for x in STRINGS]
    if t == "BYTES": return ["y", "y00", "y0102", "y010203", "y01020304", "yff7f80", "y" + "ab" * 40]
    if t == "DATE": return ["ii0", "ii-1", "ii19416", "ii2932896", "ii-719528", "ii100000000", "ii2147483647", "ii-2147483648", "ii365241780", "ii-365243219"]
    if t.startswith("TIME("): return ["ii0", "ii1", "ii43932232", "ii86399999", "ii86400000", "ii-1", "ii3600000", "ii2147483647"]
    if t.startswith("TS(") or t.startswith("TSL("):
        return ["T0.0", "T-1.0", "T1677587696123.456789", "T1677587696123.0", "T-62167219200000.0", "T253402300799999.999999", "T86399999.1", "T-86400000.5", "T1000.500000", "T1000.1000", "T5336474011822303232.0", "T9223372036854775807.999999"]
    if t.startswith("DEC("):
        p, s = [int(x) for x in t[4:-1].split(";")]
        return ["D0/%d" % s, "D%d/%d" % (12 * 10 ** s if s else 12, s), "D-%d/%d" % (125 * 10 ** max(s - 2, 0), s), "D1/%d" % s, "D%d/%d" % (10 ** (p - 1) if p > 1 else 1, s), "D-1/%d" % s, "D%d/%d" % (10 ** s * 100, s), "D%d/%d" % (123456789, s)]
    if t == "NULL": return ["n", "ii3", S("x")]
    raise ValueError(t)

SCALARS = ["BOOLEAN", "TINYINT", "SMALLINT", "INT", "BIGINT", "FLOAT", "DOUBLE", "STRING", "BYTES", "DATE", "TIME(0)", "TIME(3)", "TS(3)", "TSL(3)", "TS(6)", "DEC(10;2)", "DEC(38;0)", "DEC(20;5)", "DEC(5;0)", "NULL"]

def opt(**k):
    return ";".join("%s=%s" % (a, b) for a, b in k.items())

def main(out):
    r = random.Random(int(sys.argv[2]) if len(sys.argv) > 2 else 7)
    cases = []
    OPTS = [
        "", opt(sci="0"), opt(sci="1"), opt(delim="3b"), opt(delim="09"), opt(delim="7c"), opt(delim="20"), opt(delim="22"),
        opt(quote="27"), opt(quote="-"), opt(esc="5c"), opt(esc="71"), opt(nul="NULL"), opt(nul=""), opt(nul="x y"), opt(nul="\\N"), opt(nul="a,b"),
        opt(arr=","), opt(arr="&"), opt(arr="ab"), opt(arr=""), opt(delim="2c", quote="2c"), opt(esc="22"), opt(quote="5c"), opt(esc="5c", quote="27"), opt(delim="a9"), opt(delim="d800"), opt(quote="d83d"),
        opt(delim="3b", quote="27", esc="5c", nul="N", arr="/"), opt(sci="1", nul="-"),
    ]
    # every scalar type with its values, default and a few options, alone and after/before a string column
    for t in SCALARS:
        for v in type_values(t, r):
            for o in ("", opt(sci="1"), opt(nul="NULL"), opt(delim="3b")):
                cases.append("S|%s|%s|(%s)" % (t, o, v))
        cases.append("S|%s||(n)" % t)
    # strings under every option
    for o in OPTS:
        for s in STRINGS:
            cases.append("S|STRING|%s|(%s)" % (o, S(s)))
            cases.append("S|STRING,STRING|%s|(%s,%s)" % (o, S(s), S("a")))
            cases.append("S|STRING,INT,STRING|%s|(%s,ii7,%s)" % (o, S("b"), S(s)))
        for t in ("INT", "DEC(10;2)", "DOUBLE", "FLOAT", "BOOLEAN", "BYTES"):
            for v in type_values(t, r)[:6]:
                cases.append("S|%s,%s|%s|(%s,%s)" % (t, "STRING", o, v, S("v")))
        cases.append("S|STRING,STRING,STRING|%s|(n,n,n)" % o)
        cases.append("S|STRING,STRING,STRING|%s|(%s,n,%s)" % (o, S(""), S("")))
        cases.append("S|INT,INT,INT,INT|%s|(n,ii1,n,ii2)" % o)
    # arrays
    for et in ("INT", "STRING", "DOUBLE", "DEC(10;2)", "BOOLEAN", "BYTES", "DATE", "TS(3)", "BIGINT", "FLOAT", "TIME(3)", "NULL"):
        vals = type_values(et, r)
        for o in ("", opt(arr=","), opt(arr="&"), opt(nul="NULL"), opt(arr=""), opt(quote="-"), opt(esc="5c"), opt(sci="1"), opt(delim="3b")):
            cases.append("S|ARR:%s|%s|([])" % (et, o))
            cases.append("S|ARR:%s|%s|([n])" % (et, o))
            cases.append("S|ARR:%s|%s|([%s])" % (et, o, vals[0]))
            cases.append("S|ARR:%s|%s|([%s,n,%s])" % (et, o, vals[0], vals[-1]))
            cases.append("S|ARR:%s,INT|%s|([%s,%s,%s],ii1)" % (et, o, vals[0], vals[1 % len(vals)], vals[-1]))
            cases.append("S|INT,ARR:%s,INT|%s|(ii1,[%s,%s],ii2)" % (et, o, vals[0], vals[-1]))
        cases.append("S|ARR:%s||(n)" % et)
    # rows (nested)
    for ft in (("INT", "STRING"), ("STRING", "STRING", "STRING"), ("DEC(10;2)", "DOUBLE"), ("BOOLEAN", "ARR:INT"), ("STRING", "ARR:STRING")):
        for o in ("", opt(arr="&"), opt(nul="NULL"), opt(sci="1"), opt(delim="3b"), opt(quote="-")):
            vs = [type_values(t if not t.startswith("ARR:") else t[4:], r) for t in ft]
            def tokens(k):
                out = []
                for t, v in zip(ft, vs):
                    x = v[k % len(v)]
                    out.append("[%s,%s]" % (x, v[0]) if t.startswith("ARR:") else x)
                return out
            for k in range(3):
                cases.append("S|ROW:%s|%s|((%s))" % ("/".join(ft), o, ",".join(tokens(k))))
                cases.append("S|INT,ROW:%s,STRING|%s|(ii5,(%s),%s)" % ("/".join(ft), o, ",".join(tokens(k)), S("end")))
            cases.append("S|ROW:%s|%s|(n)" % ("/".join(ft), o))
            cases.append("S|ROW:%s|%s|((%s))" % ("/".join(ft), o, ",".join(["n"] * len(ft))))
    # wrong classes, wrong arities, unsupported types
    wrong = {"INT": ["is5", S("x"), "b1", "il3", "n"], "STRING": ["ii3", "y00"], "BOOLEAN": ["ii1"], "BIGINT": ["ii1"], "DOUBLE": [F(1.5)], "FLOAT": [D(1.5)], "BYTES": [S("a")],
             "DATE": ["il3"], "DEC(10;2)": ["ii3"], "TS(3)": ["il3"], "TINYINT": ["ii1"], "SMALLINT": ["ib1"], "ARR:INT": ["ii1", "[is1]"], "ROW:INT/INT": ["ii1", "(ii1)"]}
    for t, vs in wrong.items():
        for v in vs:
            cases.append("S|INT,%s|%s|(ii1,%s)" % (t, "", v))
            cases.append("S|%s,INT|%s|(%s,ii1)" % (t, "", v))
    cases += ["S|INT,INT,INT||(ii1)", "S|INT,INT||(ii1,ii2,ii3)", "S|INT||()", "S|INT,ROW:INT/INT||(ii1,(ii2))", "S|ROW:INT/INT||((ii1,ii2,ii3))",
              "S|INT,MAP||(ii1,n)", "S|MAP||(n)", "S|ARR:ARR:INT||(n)", "S|ARR:ROW:INT/INT||(n)", "S|ROW:ARR:INT/INT||((n,ii1))", "S|ROW:ROW:INT/INT/INT||((n,ii1))"]
    # random rows over random types
    pool = [t for t in SCALARS if t != "NULL"]
    for _ in range(1500):
        n = r.randint(1, 6)
        types, toks = [], []
        for _ in range(n):
            k = r.random()
            if k < .12:
                et = r.choice(pool)
                types.append("ARR:" + et)
                items = [r.choice(type_values(et, r)) if r.random() > .2 else "n" for _ in range(r.randint(0, 4))]
                toks.append("[" + ",".join(items) + "]" if r.random() > .1 else "n")
            elif k < .2:
                a, b = r.choice(pool), r.choice(pool)
                types.append("ROW:%s/%s" % (a, b))
                toks.append("(%s,%s)" % (r.choice(type_values(a, r)), r.choice(type_values(b, r))) if r.random() > .1 else "n")
            else:
                t = r.choice(pool)
                types.append(t)
                toks.append(r.choice(type_values(t, r)) if r.random() > .15 else "n")
        o = r.choice(OPTS)
        cases.append("S|%s|%s|(%s)" % (",".join(types), o, ",".join(toks)))
        # the same as a bulk file with 1-4 rows
        steps = []
        for _ in range(r.randint(1, 4)):
            steps.append("(%s)" % ",".join(
                (r.choice(type_values(t, r)) if not t.startswith(("ARR:", "ROW:")) else tk) if r.random() > .1 else "n"
                for t, tk in zip(types, toks)))
            if r.random() < .2: steps.append("F")
        cases.append("B|%s|%s|%s" % (",".join(types), o, "~".join(steps)))
    # bulk: quoting-heavy rows, many rows, buffer boundaries
    for o in OPTS:
        for s in STRINGS[:30]:
            cases.append("B|STRING,INT|%s|(%s,ii1)~(%s,ii2)" % (o, S(s), S(s)))
        cases.append("B|STRING,STRING|%s|(n,n)~F~(%s,%s)" % (o, S("a"), S("b")))
        cases.append("B|INT,INT,INT|%s|(n,ii1,n)~(n,n,n)~(ii1,ii2,ii3)" % o)
    cases.append("B|INT||")
    cases.append("B|INT||F")
    cases.append("B|INT||(ii1)~F~F~(ii2)")
    for n in (1, 2, 3, 399, 400, 401, 799, 800, 1000):
        for o in ("", opt(delim="3b", quote="27")):
            cases.append("B|INT,STRING,DOUBLE|%s|%s" % (o, "~".join("(ii%d,%s,%s)" % (i, S("s%d" % i), D(i / 7)) for i in range(n))))
    # strings around the 4000-character and 8000-byte boundaries, with multi-byte and quoted characters
    for length in (3997, 3999, 4000, 4001, 7999, 8001, 12001):
        for body in ("a", "\u00e9", "\U0001f600", "\"", "a,"):
            for o in ("", opt(esc="5c")):
                cases.append("B|STRING,INT|%s|(s%s,ii1)~(%s,ii2)" % (o, long_text(length, body), S("z")))
    for fill in (3980, 3985, 3990, 3993, 3994, 3995, 3996, 3997):
        for tail in ("ii1", "il1", D(1.5), "ii-2147483648", "il-9223372036854775808", "b1", "n"):
            col = {"ii": "INT", "il": "BIGINT", "d0": "DOUBLE", "d3": "DOUBLE", "b1": "BOOLEAN", "n": "INT"}
            tt = "INT" if tail.startswith("ii") else "BIGINT" if tail.startswith("il") else "DOUBLE" if tail.startswith("d") else "BOOLEAN" if tail == "b1" else "INT"
            cases.append("B|STRING,%s,%s|nul=NULL|(s%s,%s,%s)~(%s,%s,%s)" % (tt, tt, long_text(fill, "x"), tail, tail, S("y"), tail, tail))
    for k in range(14):
        text = "".join(r.choice("ab,\"\\é😀 ;\n") for _ in range(r.randint(2000, 4600)))
        o = r.choice(OPTS)
        cases.append("B|STRING,STRING|%s|(%s,%s)~(%s,n)" % (o, S(text), S("q"), S(text[: r.randint(0, len(text))])))
    # Sweeps: where an encoder check fires depends on the fill of its buffer, and what the stream
    # sees on the alignment of the writer's buffer, so vary the length of a string before the
    # values of every kind and the length of the next.
    tails = [("INT", "ii1"), ("BIGINT", "il1"), ("DOUBLE", D(1.5)), ("DOUBLE", D(1 / 3)), ("FLOAT", F(1.5)),
             ("BOOLEAN", "b1"), ("INT", "n"), ("STRING", S("zz")), ("BYTES", "y0102"), ("DEC(10;2)", "D12345/2"),
             ("BIGINT", "il9223372036854775807"), ("BIGINT", "il-4294967296")]
    for column, tail in tails:
        for first in (4001, 4096, 5000, 7990, 7995, 7996, 7997, 8000):
            for second in range(3970, 4001):
                cases.append("B|STRING,%s,%s|nul=NULL|(s%s,%s,%s)~(s%s,%s,%s)" % (
                    column, column, long_text(first, "x"), tail, tail, long_text(second, "y"), tail, tail))
    # The same, densely, where the writer's buffer is about to fill after the first string.
    for column, tail in (("BIGINT", "il9223372036854775807"), ("DOUBLE", D(1.5)), ("FLOAT", F(1.5)),
                         ("STRING", S("zz")), ("INT", "ii1")):
        for first in range(3990, 4012):
            for second in range(3970, 4001):
                cases.append("B|STRING,%s,%s|nul=NULL|(s%s,%s,%s)~(s%s,%s,%s)" % (
                    column, column, long_text(first, "x"), tail, tail, long_text(second, "y"), tail, tail))
    for first in (4001, 4096, 5000, 7990, 7995, 7996, 7997, 8000):
        for second in range(3970, 4001):
            cases.append("B|STRING|nul=NULL|(s%s)~(s%s)~(%s)" % (long_text(first, "x"), long_text(second, "y"), S("z")))
    # Cases that a mutation of a buffer threshold went undetected without: found by sweeping the
    # two lengths over wide ranges and keeping the pairs where the threshold decides.
    for column, tail, first, second in [
        ('BIGINT', 'il9223372036854775807', 3940, 3992),
        ('BIGINT', 'il9223372036854775807', 3942, 3990),
        ('BIGINT', 'il9223372036854775807', 3944, 3988),
        ('BIGINT', 'il9223372036854775807', 3946, 3986),
        ('BIGINT', 'il9223372036854775807', 3948, 3984),
        ('BIGINT', 'il9223372036854775807', 3950, 3982),
        ('BIGINT', 'il9223372036854775807', 3952, 3980),
        ('BIGINT', 'il9223372036854775807', 3954, 3978),
        ('BIGINT', 'il9223372036854775807', 3955, 3998),
        ('BIGINT', 'il9223372036854775807', 3955, 4000),
        ('BIGINT', 'il9223372036854775807', 3955, 4002),
        ('BIGINT', 'il9223372036854775807', 3955, 4004),
        ('BIGINT', 'il9223372036854775807', 3955, 4006),
        ('BIGINT', 'il9223372036854775807', 3955, 4008),
        ('BIGINT', 'il9223372036854775807', 3955, 4010),
        ('BIGINT', 'il9223372036854775807', 3975, 3978),
        ('BIGINT', 'il9223372036854775807', 3975, 3980),
        ('BIGINT', 'il9223372036854775807', 3975, 3982),
        ('BIGINT', 'il9223372036854775807', 3975, 3984),
        ('BIGINT', 'il9223372036854775807', 3975, 3986),
        ('BIGINT', 'il9223372036854775807', 3975, 3988),
        ('BIGINT', 'il9223372036854775807', 3975, 3990),
        ('BIGINT', 'il9223372036854775807', 3975, 3992),
        ('BIGINT', 'il9223372036854775807', 3975, 3994),
        ('BIGINT', 'il9223372036854775807', 3975, 3996),
        ('BIGINT', 'il9223372036854775807', 3975, 3998),
        ('BIGINT', 'il9223372036854775807', 3975, 4000),
        ('BIGINT', 'il9223372036854775807', 3975, 4002),
        ('BIGINT', 'il9223372036854775807', 3975, 4004),
        ('BIGINT', 'il9223372036854775807', 3975, 4006),
        ('BIGINT', 'il9223372036854775807', 3975, 4008),
        ('BIGINT', 'il9223372036854775807', 3975, 4010),
        ('BIGINT', 'il9223372036854775807', 3998, 3934),
        ('BIGINT', 'il9223372036854775807', 4000, 3932),
        ('BIGINT', 'il9223372036854775807', 4002, 3930),
        ('BIGINT', 'il9223372036854775807', 4004, 3928),
        ('BIGINT', 'il9223372036854775807', 4006, 3926),
        ('BIGINT', 'il9223372036854775807', 4008, 3924),
        ('BIGINT', 'il9223372036854775807', 4010, 3922),
        ('BIGINT', 'il9223372036854775807', 4012, 3920),
        ('BIGINT', 'il9223372036854775807', 4014, 3918),
        ('BIGINT', 'il9223372036854775807', 4016, 3916),
        ('BIGINT', 'il9223372036854775807', 4018, 3914),
        ('BIGINT', 'il9223372036854775807', 4020, 3912),
        ('BIGINT', 'il9223372036854775807', 4022, 3910),
        ('BIGINT', 'il9223372036854775807', 4024, 3908),
        ('BIGINT', 'il9223372036854775807', 4026, 3906),
        ('BIGINT', 'il9223372036854775807', 4028, 3904),
        ('DOUBLE', 'd3ff8000000000000', 3997, 3982),
        ('DOUBLE', 'd3ff8000000000000', 3997, 3986),
        ('FLOAT', 'f3fc00000', 3997, 3982),
        ('FLOAT', 'f3fc00000', 3997, 3986),
        ('STRING', 's007a007a', 3996, 3986),
    ]:
        cases.append("B|STRING,%s,%s|nul=NULL|(s%s,%s,%s)~(s%s,%s,%s)" % (
            column, column, long_text(first, "x"), tail, tail, long_text(second, "y"), tail, tail))
    # A schema whose column names are not those of the row type (`ren` is the name prefix).
    for o in ("ren=zz", "ren=c", "ren=zz;delim=3b"):
        cases += ["B|INT,STRING|%s|(ii1,s0061)" % o, "B|INT,STRING|%s|(n,n)~(ii1,s0061)" % o,
                  "B|INT,STRING|%s|F~(ii1,s0061)" % o, "B|INT,STRING,INT|%s|(ii1,s0061,ii2)" % o, "B|INT|%s|" % o]
    # null literal longer than the buffer
    cases.append("S|INT|nul=%s|(n)" % ("n" * 4001))
    cases.append("S|INT|nul=%s|(n)" % ("n" * 3999))
    cases.append("B|INT,INT|nul=%s|(n,n)" % ("n" * 4001))
    open(out, "w").write("\n".join(cases) + "\n")

main(sys.argv[1])
