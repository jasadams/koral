#!/usr/bin/env python3
"""Writes the `types|options|inputhex` cases of the deserialization-schema differential."""
import random, sys

def hx(s):
    return s.encode("utf-8").hex()

def main(out):
    r = random.Random(11081)
    cases = []
    scalar = {
        "BOOLEAN": ["true", "false", "TRUE", " true ", "yes", "", "1", "tRuE"],
        "TINYINT": ["1", "-128", "127", "128", "-129", " 5 ", "+7", "", "-", "+", "a", "1.0", "٣", "00012", "1_0", " 5"],
        "SMALLINT": ["1", "-32768", "32767", "32768", "x", " 9", "-0"],
        "INT": ["0", "2147483647", "-2147483648", "2147483648", " 12 ", "1e3", "٤٢", "--1", "+-1", "९"],
        "BIGINT": ["9223372036854775807", "-9223372036854775808", "9223372036854775808", "12", "1l", ""],
        "FLOAT": ["1.5", "-0.0", "NaN", "Infinity", "-Infinity", "1e40", "1e-50", "0x1p3", "1f", "1d", ".5", "5.", "1e", "e1", "1.17549435E-38", "3.4028235e38", "3.4028236e38", " 7 ", "0x1.8p1f", "NaNf", "+NaN", "infinity", "inf", "1_0", "16777217", "0.1"],
        "DOUBLE": ["1.5", "NaN", "1e400", "-1e400", "4.9e-324", "2.4703282292062327e-324", "2.4703282292062328e-324", "0x1.fffffffffffffp1023", "0x1p-1074", "0x.8p-1073", "1d", "0.1", "9007199254740993", "1e", "- 1", "1,5"],
        "STRING": ["abc", "", " a ", "null", "é😀", "\\"],
        "BYTES": ["", "AQID", "AQI=", "AQ==", "AQ", "A", "AQI", "AQIDBA==", "AQ=A", "=AQI", "A!QI", " AQID ", "AQ I", "é", "AQI= ", "====", "AB==", "AQI!", "AQI?", "AQ!=", "AQ=!", "AQI=AQI=", "AQ==AQ==", "AQI= ", "AQID\nAQID"],
        "DATE": ["2023-02-28", "2023-2-8", "2023-02-31", "2023-02-30", "2023-04-31", "2023-13-01", "2023-00-10", "2023-01-00", "2023-01-32", "0001-01-01", "1500-02-29", "1582-10-10", "1582-10-04", "1582-10-15", "-123-01-01", "+123-01-01", "12345-01-01", "2023-1-1", "2023-01-1", " 2023-01-01", "2023-01-01 ", "2023/01/01", "1900-02-29", "2000-02-29", "0000-01-01", "9999-12-31", "2023-01-011"],
        "TIME(0)": ["12:34:56", "12:34", "12:34:56.789", "24:00", "23:59:60", "1:2:3", "12:34:56.", "12:34:56.1234567891", "00:00:00.999", "12:34:5", "25:00", " 12:34"],
        "TIME(3)": ["12:34:56.789", "12:34:56.7899", "12:34", "12:34:56.0001", "12:3456", "12:34x56", "12:34:5x", "12:34:56x", "12:34:56.123x"],
        "TIME(2)": ["12:34:56.789", "12:34:56.999", "12:34:56.5"], "TIME(1)": ["12:34:56.789", "12:34:56.199"], "TIME(6)": ["12:34:56"], "TIME(5)": ["12:34:56"], "TIME(9)": ["12:34:56"],
        "TS(0)": ["2023-02-28 12:34:56"], "TS(9)": ["2023-02-28 12:34:56.123456789", "1969-12-31 23:59:59.999999999"], "TSL(9)": ["1970-01-01 00:00:00.000000001Z"], "TS(1)": ["2023-02-28 12:34:56.789"],
        "TS(3)": ["2023-02-28 12:34:56.789", "2023-02-28 12:34:56", "2023-02-28T12:34:56", "2023-02-30 12:34:56", "2023-02-28 24:00:00", "2023-02-28 24:00:01", "2023-02-28 12:34", "2023-13-28 12:34:56", "+12345-01-01 00:00:00", "-0001-01-01 00:00:00", "12345-01-01 00:00:00", "123-01-01 00:00:00", "2023-02-28 12:34:56.123456789", "2023-02-28 12:34:56.1234567891", "2023-02-28 12:34:56.", " 2023-02-28 12:34:56 ", "2023-02-28  12:34:56", "1969-12-31 23:59:59.999999999", "2023-02-28 12:34:56Z", "2023-02-28 12:34:60", "2023-2-28 12:34:56", "+2023-02-28 12:34:56", "-2023-02-28 12:34:56", "0000-01-01 00:00:00", "2023-02-28 1:34:56"],
        "TSL(3)": ["2023-02-28 12:34:56.789Z", "2023-02-28 12:34:56.789", "2023-02-28 12:34:56Z", "2023-02-28 12:34:56z", "2023-02-28 12:34:56ZZ", "2023-02-28 12:34:56+01:00"],
        "DEC(10;2)": ["1.5", "1.555", "-1.555", "123456789.99", "1234567890.1", "1e3", "abc", "", " 1", "1 ", "0.005", "١٢٣"],
        "DEC(38;0)": ["99999999999999999999999999999999999999", "999999999999999999999999999999999999999", "1e38", "1e100000", "1e2147483648"],
        "TIME(9)": ["12:34:٥٦", "１２:３４:５６", "12:34:56.١٢٣", "12:٣٤:56"],
        "TS(9)": ["2023-02-28 ١٢:34:56", "２０２３-02-28 12:34:56", "2023-02-28 12:34:56.١", "2023-٠٢-28 12:34:56", "-0000-01-01 00:00:00", "-00000-01-01 00:00:00", "+00000-01-01 00:00:00", "-0001-01-01 00:00:00",
                  "-999999999-01-01 00:00:00", "+999999999-12-31 23:59:59.999999999", "-1000000000-01-01 00:00:00", "+1000000000-01-01 00:00:00", "-292277026-01-01 00:00:00", "+292278994-12-31 00:00:00",
                  "2023-01-00 00:00:00", "2023-01-32 00:00:00", "2023-02-29 00:00:00", "2024-02-29 00:00:00", "2023-00-01 00:00:00", "2023-13-01 00:00:00", "2023-01-01 25:00:00", "2023-01-01 00:60:00", "2023-01-01 00:00:60"],
        "DATE#2": ["2023-a-1", "2023-1a-1", "202a-1-1", "2023-1-1a", "2023-+-1", "2023--1-1", "2023-1-+", "2023-1--", "+023-1-1", "-023-1-1", "2023-+1-1", "2023-1-+1", "2023-1-", "2023--1", "2023-1-1-1", "2023-٣-1", "2023-1-٣", "2023-0x-1", "2023- 1-1", "2023-1- 1", "20 3-1-1", "2023-1_-1"],
        "DEC(10;2)#2": ["1e-2147483647", "1e-2147483648", "0e2147483647", "0e-2147483647", "1e-715827885", "1e715827881"],
        "ARR:INT": ["1;2;3", "", " ", "1;;3", "1;a", ";", "1", "1;2;"],
        "ARR:STRING": ["a;b;c", "", "a;;b", " a ; b "],
    }
    base = ""
    # Every day of selected years around the calendar cutover and the Julian leap years.
    for y in (0, 1, 2, 3, 4, 100, 400, 1000, 1400, 1500, 1581, 1582, 1583, 1600, 1700, 1900, 2000, 9999):
        for m in range(1, 13):
            for d in range(1, 32):
                cases.append("DATE|ign=0|%s" % hx("%04d-%02d-%02d" % (y, m, d)))
    for key, vals in scalar.items():
        t = key.split("#")[0]
        for v in vals:
            for ign in ("0", "1"):
                cells = v if ("," not in v and '"' not in v and "\n" not in v and "\r" not in v) else '"' + v.replace('"', '""') + '"'
                cases.append("%s|ign=%s|%s" % (t, ign, hx(cells)))
    # Hex floating-point literals around the rounding ties of double and float.
    for _ in range(700):
        digits = r.randint(1, 20)
        mant = "".join(r.choice("0123456789abcdef") for _ in range(digits))
        if r.random() < .5:
            point = r.randint(0, digits)
            mant = mant[:point] + "." + mant[point:]
        if mant == ".":
            mant = "0."
        if r.random() < .3:
            # a tie pattern: ...8000... at the 53rd or 24th bit
            mant = "1." + "0" * r.choice([12, 13, 5, 6]) + r.choice(["8", "80", "800000000000001", "7ffffffffffff"])
        exp = r.choice([0, 1, -1, 127, 128, -126, -127, -149, -150, 1023, 1024, -1022, -1074, -1075, r.randint(-1100, 1100)])
        suffix = r.choice(["", "", "f", "d"])
        sign = r.choice(["", "", "-", "+"])
        text = "%s0x%sp%d%s" % (sign, mant, exp, suffix)
        cases.append("%s|ign=0|%s" % (r.choice(["DOUBLE", "FLOAT"]), hx(text)))
    # Hex floats whose rounding tie is decided by digits beyond the 30th (the sticky bit).
    for n in (5, 12, 20, 25):
        for tail in ("", "1", "0", "00001"):
            cases.append("DOUBLE|ign=0|%s" % hx("0x1." + "0" * 13 + "8" + "0" * n + tail + "p0"))
            cases.append("DOUBLE|ign=0|%s" % hx("0x1." + "f" * 13 + "8" + "0" * n + tail + "p0"))
            cases.append("FLOAT|ign=0|%s" % hx("0x1.00000" + "1" + "0" * (n + 8) + tail + "p0"))
            cases.append("FLOAT|ign=0|%s" % hx("0x1.fffff" + "9" + "0" * (n + 8) + tail + "p0"))
    # Unterminated quotes: the byte-array source text in the error, around the 500-byte limit.
    for n in (1, 498, 499, 500, 501, 502, 700):
        cases.append("INT,INT|ign=0|%s" % hx('"' + "x" * n))
        cases.append("INT,INT|ign=0|%s" % hx('"' + "é" * n))
    # Malformed UTF-8 in the record: the message text and the source snippet are `new String(bytes,
    # UTF_8)`, where a CESU-8 surrogate is one replacement character.
    for raw in ["eda08061", "61eda080eda080", "c0af", "e282", "f09f98", "ff", "f4908080", "e0809f", "eda0", "edbfbf", "f0808080"]:
        for prefix in ["", "22", "2261"]:
            cases.append("INT,INT|ign=0|%s" % (prefix + raw))
        cases.append("STRING,INT|ign=1|%s" % raw)
        cases.append("STRING|ign=0|%s" % raw)
    # multi-column rows and structure
    # Source snippets of byte-array errors: control characters, a long source, multi-byte text.
    for snippet in ["\x01a,2,3", "a\tb", "\x00", "\x7f", "\u009f", "\u0085x", "é\x1f,é", "a\rb\nc", "x" * 499 + "é", "x" * 500 + "y", "é" * 300, "\x01" * 600]:
        cases.append("INT,INT|ign=0|%s" % hx(snippet))
        cases.append("INT,INT|esc=5c;quote=-|%s" % hx(snippet + "\"z\"q"))
    multi = [
        "INT,STRING,DOUBLE", "INT,ARR:INT,STRING", "ROW:INT/STRING,INT", "STRING,STRING,STRING", "INT",
    ]
    rows = ["1,a,2.5", "1,a", "1,a,2.5,extra", "1,a,2.5,", ",,", "1;2;3,x", "1,2;3,z", "1;x,a,b", "", "\n", "\"a,b\",c", "1,\"a\nb\",3",
            "1,a,b\n2,c,d", "# c\n1,a,2", "1,a,2\n", "1,a,2\r\n", "  1 , a , 2 "]
    opts = ["", "ign=1", "trim=1", "cmt=1", "unm=1", "tc=0", "fom=1", "esn=1", "nul=null", "nul=", "delim=3b", "quote=-", "esc=5c", "ign=1;fom=1",
            "arr=2c", "ign=1;trim=1;esn=1"]
    for t in multi:
        for row in rows:
            for o in opts:
                cases.append("%s|%s|%s" % (t, o, hx(row)))
    # random rows
    alpha = ["1", "2", "a", ",", ",", '"', ";", " ", "\n", "null", "5.5", "-"]
    for _ in range(3000):
        t = r.choice(multi)
        s = "".join(r.choice(alpha) for _ in range(r.randint(0, 14)))
        o = ";".join(r.sample(["ign=1", "trim=1", "unm=1", "tc=0", "fom=1", "esn=1", "nul=null", "cmt=1", "esc=5c"], r.randint(0, 3)))
        cases.append("%s|%s|%s" % (t, o, hx(s)))
    for _ in range(1500):
        t = r.choice(["INT", "DOUBLE", "DATE", "TS(3)", "DEC(10;2)", "BIGINT", "TIME(3)", "FLOAT"])
        s = "".join(r.choice("0123456789-+.:e T/Z,") for _ in range(r.randint(0, 22)))
        cases.append("%s|ign=%d|%s" % (t, r.randint(0, 1), hx(s)))
    open(out, "w").write("\n".join(cases) + "\n")

main(sys.argv[1])
