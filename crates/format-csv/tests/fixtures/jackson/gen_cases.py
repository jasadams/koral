#!/usr/bin/env python3
"""Writes the tokenizer differential cases: one `config|inputhex` per line.

Run `Run.java` over the output (see its header) to produce `tokenizer.txt`, which the Rust
tests read. The cases are a fixed list of hand-written inputs plus seeded random ones.
"""
import random
import sys


def hexunits(s):
    b = s.encode("utf-16-be", "surrogatepass")
    return b.hex()


def config(sep=",", quote='"', esc=None, cmt=0, nul=None, arr=";", cols="", hdr=0, skip=0,
           reorder=0, strict=0, on="", off="", ign=0, chunk=100000, mode="stream", any=None):
    def c(x):
        return "-" if x is None else "%x" % ord(x)

    colspec = ",".join("%s:%s" % (hexunits(n), t) for n, t in cols) if cols else ""
    return ";".join([
        "sep=%x" % ord(sep), "quote=" + c(quote), "esc=" + c(esc), "cmt=%d" % cmt,
        "nul=" + ("-" if nul is None else hexunits(nul)), "arr=" + hexunits(arr),
        "cols=" + colspec, "hdr=%d" % hdr, "skip=%d" % skip, "reorder=%d" % reorder,
        "strict=%d" % strict, "on=" + on, "off=" + off, "ign=%d" % ign, "chunk=%d" % chunk,
        "mode=" + mode] + (["any=" + hexunits(any)] if any is not None else []))


def case(cfg, data):
    if isinstance(data, str):
        data = data.encode("utf-8")
    return cfg + "|" + data.hex()


def main(out):
    rnd = random.Random(20261108)
    cases = []
    abc = [("a", "S"), ("b", "S"), ("c", "S")]
    texts = [
        "a,b,c\n", "a,b,c", "a,b,c\r\n1,2,3\r\n", "a,b,c\n1,2\n", "a,b,c\n1,2,3,4\n",
        "a,b,c\n1,2,3,\n", "a,b,c\n1,2,3, \n", "a,b,c\n\n1,2,3\n", "\n\n", "", "\n", "\r", "\r\n",
        '"a","b","c"\n', '"a,b",c,d\n', '"a""b",c,d\n', '"a\nb",c,d\n', '"a\r\nb",c,d\n',
        '"a\rb",c,d\n', '"abc\n', 'a,"b" x,c\n', 'a,"b" ,c\n', 'a,"b"\t,c\n', "a, b ,c\n",
        "# comment\na,b,c\n", "a,b,c\n# c\n1,2,3\n", "  # c\na,b,c\n", "a,b,c\n  \n1,2,3\n",
        "a;b;c\n", "1;2;3,4;5\n", ",,\n", ",\n", "a\n", 'a,"",c\n', "a,\\,b\n", "a,\\n,b\n",
        "a,b\\", "\\\\,\\0,\\t\n", "é,😀,ÿ\n", "a,b,c\n﻿1,2,3\n", "null,N/A,\n",
        "a,b,c\n1,2,3\n4,5,6\n7,8,9",
    ]
    cfgs = [
        config(cols=abc), config(cols=abc, ign=1), config(cols=abc, mode="bytes"),
        config(cols=abc, cmt=1), config(cols=abc, esc="\\"), config(cols=abc, quote=None),
        config(cols=abc, on="TRIM_SPACES"), config(cols=abc, on="EMPTY_STRING_AS_NULL"),
        config(cols=abc, nul="null"), config(cols=abc, nul=""),
        config(cols=abc, on="IGNORE_TRAILING_UNMAPPABLE"),
        config(cols=abc, off="ALLOW_TRAILING_COMMA"), config(cols=abc, on="FAIL_ON_MISSING_COLUMNS"),
        config(cols=abc, on="INSERT_NULLS_FOR_MISSING_COLUMNS"),
        config(cols=abc, on="SKIP_EMPTY_LINES"), config(cols=abc, hdr=1), config(cols=abc, skip=1),
        config(cols=abc, hdr=1, strict=1), config(cols=abc, hdr=1, reorder=1),
        config(cols=[("a", "S"), ("b", "A"), ("c", "S")]),
        config(cols=[("a", "S"), ("b", "A"), ("c", "S")], on="TRIM_SPACES"),
        config(cols=[("a", "S"), ("a", "S")]), config(cols=[("a", "S")]), config(),
        config(cols=abc, on="EMPTY_UNQUOTED_STRING_AS_NULL"),
        config(cols=abc, nul="null", on="ONLY_UNQUOTED_NULL_VALUES_AS_NULL"),
        config(cols=abc, on="WRAP_AS_ARRAY"), config(sep="|", cols=abc),
        config(cols=abc, chunk=1), config(cols=abc, chunk=3), config(cols=abc, chunk=7),
        config(cols=abc, mode="bytes", chunk=1), config(cols=abc, esc="\\", on="TRIM_SPACES"),
    ]
    for t in texts:
        for c in cfgs:
            cases.append(case(c, t))
    alphabet = ["a", "b", "1", " ", ",", ",", "\n", "\r\n", "\r", '"', '"', "\\", ";", "#", "é", "😀",
                "\t", "null", " "]
    for i in range(6000):
        n = rnd.randint(0, 40)
        s = "".join(rnd.choice(alphabet) for _ in range(n))
        sep = rnd.choice([",", ",", ",", "|", "\t"]) if rnd.random() < 0.2 else ","
        s = s.replace(",", sep) if sep != "," else s
        on = ",".join(sorted(rnd.sample(
            ["TRIM_SPACES", "IGNORE_TRAILING_UNMAPPABLE", "FAIL_ON_MISSING_COLUMNS",
             "EMPTY_STRING_AS_NULL", "SKIP_EMPTY_LINES", "INSERT_NULLS_FOR_MISSING_COLUMNS",
             "ALLOW_COMMENTS"], rnd.randint(0, 3))))
        off = rnd.choice(["", "", "ALLOW_TRAILING_COMMA"])
        if off and "ALLOW_TRAILING_COMMA" in on:
            off = ""
        cols = rnd.choice([abc, abc, [("a", "S"), ("b", "A"), ("c", "S")], [("a", "S")], []])
        c = config(sep=sep, cols=cols, quote=rnd.choice(['"', '"', None, "'"]),
                   esc=rnd.choice([None, None, "\\"]), cmt=rnd.randint(0, 1),
                   nul=rnd.choice([None, None, "null", ""]), on=on, off=off,
                   ign=rnd.randint(0, 1), hdr=1 if rnd.random() < 0.1 else 0,
                   skip=1 if rnd.random() < 0.1 else 0,
                   chunk=rnd.choice([1, 2, 5, 100000, 100000]),
                   mode=rnd.choice(["stream", "stream", "bytes"]))
        cases.append(case(c, s))
    # Wrapped documents and the unmappable-column handling, alone and together.
    wrap_cfgs = [
        config(cols=abc, on="WRAP_AS_ARRAY"),
        config(cols=abc, on="WRAP_AS_ARRAY,IGNORE_TRAILING_UNMAPPABLE"),
        config(cols=abc, on="WRAP_AS_ARRAY,IGNORE_TRAILING_UNMAPPABLE", ign=1),
        config(cols=abc, on="WRAP_AS_ARRAY,IGNORE_TRAILING_UNMAPPABLE,SKIP_EMPTY_LINES", ign=1),
        config(cols=[("a", "S")], on="WRAP_AS_ARRAY,IGNORE_TRAILING_UNMAPPABLE", cmt=1, ign=1),
        config(cols=[("a", "S"), ("b", "A")], on="WRAP_AS_ARRAY,FAIL_ON_MISSING_COLUMNS", ign=1),
        config(on="WRAP_AS_ARRAY"), config(on="WRAP_AS_ARRAY", ign=1),
    ]
    wrap_texts = ["", "\n", "1,2,3\n", "1,2,3,4\n", "1,2,3,4,5\n6,7\n", "1\u00e9\r\n ", "1,2,3,4\n# c\n5,6,7", "a,b,c,d\ne,f\n\n"]
    for c in wrap_cfgs:
        for t in wrap_texts:
            cases.append(case(c, t))
    for _ in range(1500):
        n = rnd.randint(0, 30)
        s = "".join(rnd.choice(alphabet) for _ in range(n))
        on = ",".join(["WRAP_AS_ARRAY", "IGNORE_TRAILING_UNMAPPABLE"] + rnd.sample(["TRIM_SPACES", "SKIP_EMPTY_LINES", "FAIL_ON_MISSING_COLUMNS", "INSERT_NULLS_FOR_MISSING_COLUMNS", "ALLOW_COMMENTS"], rnd.randint(0, 2)))
        cases.append(case(config(cols=rnd.choice([abc, [("a", "S")], [("a", "S"), ("b", "A")], []]), cmt=rnd.randint(0, 1), on=on, ign=rnd.randint(0, 1), chunk=rnd.choice([1, 3, 100000])), s))
    # Rows whose extra columns go to an any-property name.
    for t in ["1,2,3,4\n", "1,2\n", "1,2,3,4,5\n6", "a,\"b\",c,d,e\n"]:
        for any_name in ["extra", "a"]:
            cases.append(case(config(cols=abc, any=any_name), t))
            cases.append(case(config(cols=abc, any=any_name, on="IGNORE_TRAILING_UNMAPPABLE", ign=1), t))
    # Encodings and malformed bytes.
    raw = [
        b"\xef\xbb\xbfa,b,c\n", b"\xff\xfea\x00,\x00b\x00\n\x00", b"\xfe\xff\x00a\x00,\x00b\x00\n",
        b"\x00a\x00,\x00b\x00\n", b"a\x00,\x00b\x00\n\x00", b"\xff\xfe\x00\x00a\x00\x00\x00,\x00\x00\x00b\x00\x00\x00",
        b"\x00\x00\xfe\xff\x00\x00\x00a\x00\x00\x00,\x00\x00\x00b", b"a,\xff,c\n", b"a,\xc3,c\n", b"a,\xc3(,c\n",
        b"a,\xe2\x82,c\n", b"a,\xe2\x82", b"a,\xf0\x9f\x98", b"a,\xf0\x9f\x98\x80,c\n", b"\xc0\x80,b\n",
        b"a,\xed\xa0\x80,c\n", b"a,\xf8\x88\x80\x80\x80,c\n", b"\xff\xfe\xd8\x00\xd8\x00", b"\xfe\xff\xd8\x00\x00a",
        b"\xfe\xff\xdc\x00\x00a", b"\xfe\xff\xd8", b"\xff\xfe\x00\x00\x00\x00", b"\x00\x00\xfe\xff\x00\x11\x00\x00",
        b"\x00\x00\x00a\x00\x00\x00,", b"a\x00\x00\x00,\x00\x00\x00",
    ]
    for r in raw:
        for c in [config(cols=abc), config(cols=abc, mode="bytes"), config(cols=abc, chunk=1),
                  config(cols=abc, ign=1, chunk=3)]:
            cases.append(case(c, r))
    with open(out, "w") as f:
        f.write("\n".join(cases) + "\n")


if __name__ == "__main__":
    main(sys.argv[1])
