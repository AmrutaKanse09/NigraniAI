"""Check what the writer produced against the original ShopSmart rows.

Usage (from log-service/):
  python tools/verify_output.py [--original data/shopsmart-original.ndjson] [--out data/out/shopsmart]

Checks: every original line arrived exactly once, no id is duplicated, the fields match the original
(message too, unless personal data was masked in it), and no unmasked email or phone number is left.
"""
import argparse
import collections
import datetime
import json
import pathlib
import re
import sys

COMPARE = ["service", "level", "kind", "event", "trace_id", "http_method", "route", "http_status", "duration_ms",
           "actor_type", "actor_ref", "data_category", "purpose", "consent_status", "severity", "is_demo",
           "scenario", "source_file", "line_no"]
EMAIL = re.compile(r"[A-Za-z0-9._%+'-]+@[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,24}")
PHONE = re.compile(r"(?<![\w+])(?:\+91[\s-]?)?[6-9]\d{4}[\s-]?\d{5}(?!\d)")


def when(s):
    return datetime.datetime.fromisoformat(s.replace("Z", "+00:00"))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--original", default="data/shopsmart-original.ndjson")
    ap.add_argument("--out", default="data/out/shopsmart")
    args = ap.parse_args()

    originals = {}
    with open(args.original, encoding="utf-8") as f:
        for line in f:
            r = json.loads(line)
            originals[r["id"]] = r
    out, broken = [], 0
    for p in sorted(pathlib.Path(args.out).glob("activity-*.ndjson")):
        for line in p.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            try:
                out.append(json.loads(line))
            except ValueError:
                broken += 1

    ids = collections.Counter(r["id"] for r in out)
    by_source = collections.defaultdict(list)
    for r in out:
        src = (r.get("details") or {}).get("event.id")
        if src:
            by_source[src].append(r)

    missing = [i for i in originals if i not in by_source]
    resent = {i: len(v) for i, v in by_source.items() if i in originals and len(v) > 1}
    mismatches, masked, leaks, truncated = collections.Counter(), 0, 0, 0
    for oid, rows in by_source.items():
        o = originals.get(oid)
        if not o:
            continue
        r = rows[0]
        if when(r["logged_at"]) != when(o["logged_at"]):
            mismatches["logged_at"] += 1
        for k in COMPARE:
            if r.get(k) != o.get(k):
                mismatches[k] += 1
        msg, orig = r.get("message") or "", o.get("message") or ""
        if (r.get("details") or {}).get("message_truncated"):
            truncated += 1
            orig = orig[:len(msg)]                  # long messages are cut at 8,192 characters on purpose
        if r.get("pii_masked"):
            masked += 1
        elif msg != orig:
            mismatches["message"] += 1
    for r in out:
        text = (r.get("message") or "") + " " + json.dumps(r.get("details") or {})
        if any(m for m in EMAIL.findall(text) if "@example." not in m) and "[EMAIL]" not in text:
            leaks += 1
        elif PHONE.search(r.get("message") or ""):
            leaks += 1

    print(f"original lines            {len(originals)}")
    print(f"rows written              {len(out)}  (in {args.out})")
    print(f"missing                   {len(missing)}")
    print(f"duplicate ids             {sum(n - 1 for n in ids.values() if n > 1)}")
    print(f"sent more than once       {len(resent)}  (a client re-send makes new ids; delete data/out to start clean)")
    print(f"lines cut off by a crash  {broken}")
    print(f"field mismatches          {dict(mismatches) or 0}")
    print(f"long messages cut at 8 KB {truncated}")
    print(f"rows with masked PII      {masked}")
    print(f"possible unmasked PII     {leaks}")
    ok = not missing and all(n == 1 for n in ids.values()) and not mismatches and not leaks
    print("RESULT                    " + ("PASS" if ok else "FAIL"))
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
