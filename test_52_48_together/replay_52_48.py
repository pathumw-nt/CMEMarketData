#!/usr/bin/env python3
"""Replay CME MDP3 template 52 (snapshot) + template 48 (trade summary) logs.

The first 52 message seeds the picture (last trade price/size at snapshot RptSeq).
Every 48 trade entry with RptSeq > the current RptSeq is then applied in log-time order.

Later 52 snapshots are not applied; with --verify (default on) each is compared to the
replayed state: the last applied trade with RptSeq <= snapshot.RptSeq must equal the
snapshot's trade price/size.

Usage:
    python3 replay_52_48.py                       # logs next to this script
    python3 replay_52_48.py --csv updates.csv     # also write every applied update
    python3 replay_52_48.py --quiet --exponent -7
"""
import argparse
import ast
import bisect
import csv
import heapq
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path

LINE_RE = re.compile(
    r"^templateId: (\d+) \| timestamp : (\S+ \S+) \| Message: (.*)$"
)


def read_log(path):
    """Yield (timestamp_str, template_id, message_dict, line_no)."""
    with open(path, encoding="utf-8") as fh:
        for n, line in enumerate(fh, 1):
            line = line.rstrip("\n")
            if not line:
                continue
            m = LINE_RE.match(line)
            if not m:
                print(f"{path}:{n}: unparsed line skipped", file=sys.stderr)
                continue
            yield m.group(2), int(m.group(1)), ast.literal_eval(m.group(3)), n


def mantissa(price_field):
    return None if price_field is None else price_field["mantissa"]


@dataclass
class Book:
    """The 'picture': last trade plus running stats since the seed snapshot."""
    rpt_seq: int = 0
    last_px: int = None          # raw mantissa
    last_size: int = None
    last_aggressor: str = None
    last_trade_id: int = None
    last_ts: str = None
    trades: int = 0              # trades applied from 48 (excludes seed)
    volume: int = 0              # volume applied from 48 (excludes seed)
    high: int = None
    low: int = None
    history: list = field(default_factory=list)   # (rpt_seq, px, size) applied

    def seed(self, snap, ts):
        e = snap["NoMDEntries"][0]
        self.rpt_seq = snap["RptSeq"]
        self.last_px = mantissa(e["MDEntryPx"])
        self.last_size = e["MDEntrySize"]
        self.last_ts = ts
        self.high = self.low = self.last_px
        self.history.append((self.rpt_seq, self.last_px, self.last_size))

    def apply(self, entry, ts):
        px = mantissa(entry["MDEntryPx"])
        self.rpt_seq = entry["RptSeq"]
        self.last_px = px
        self.last_size = entry["MDEntrySize"]
        self.last_aggressor = entry.get("AggressorSide")
        self.last_trade_id = entry.get("MDTradeEntryID")
        self.last_ts = ts
        self.trades += 1
        self.volume += entry["MDEntrySize"]
        self.high = px if self.high is None else max(self.high, px)
        self.low = px if self.low is None else min(self.low, px)
        self.history.append((self.rpt_seq, px, self.last_size))


def merged_events(path52, path48):
    """Merge both logs in log-timestamp order (timestamps are same-format strings)."""
    def tag(src, it):
        for ts, tid, msg, n in it:
            yield (ts, src, n, tid, msg)
    # tie-break: 52 before 48, then file order
    return heapq.merge(tag(0, read_log(path52)), tag(1, read_log(path48)),
                       key=lambda t: (t[0], t[1], t[2]))


def main():
    here = Path(__file__).resolve().parent
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--log52", default=here / "test_52_48_together_52.log")
    ap.add_argument("--log48", default=here / "test_52_48_together_48.log")
    ap.add_argument("--security-id", type=int, default=None,
                    help="only use this SecurityID (default: the one in the seed snapshot)")
    ap.add_argument("--exponent", type=int, default=-9,
                    help="price = mantissa * 10**exponent (default -9, as decoded in the logs)")
    ap.add_argument("--csv", help="write every applied update to this CSV")
    ap.add_argument("--quiet", action="store_true", help="don't print each applied update")
    ap.add_argument("--no-verify", action="store_true",
                    help="skip comparing later 52 snapshots to the replayed state")
    args = ap.parse_args()

    scale = 10.0 ** args.exponent
    fmt = lambda raw: "-" if raw is None else f"{raw * scale:,.4f}"

    book = Book()
    seeded = False
    sec_id = args.security_id
    pre_seed = []                 # 48 entries seen before the seed snapshot
    snapshots = []                # (ts, rpt_seq, px, size) for verification
    stats = dict(snap_total=0, snap_other_sec=0, inc_total=0, inc_other_sec=0,
                 applied=0, stale_skipped=0)
    out_rows = []

    def do_apply(entry, ts):
        if entry["RptSeq"] <= book.rpt_seq:
            stats["stale_skipped"] += 1   # already covered by the snapshot / duplicate
            return
        book.apply(entry, ts)
        stats["applied"] += 1
        out_rows.append([ts, book.rpt_seq, mantissa(entry["MDEntryPx"]) * scale,
                         book.last_size, book.last_aggressor, book.last_trade_id,
                         book.trades, book.volume, book.high * scale, book.low * scale])
        if not args.quiet:
            print(f"{ts[11:26]}  rpt={book.rpt_seq}  px={fmt(book.last_px)}  "
                  f"sz={book.last_size:<3} {book.last_aggressor or '':<4} "
                  f"hi={fmt(book.high)} lo={fmt(book.low)} vol+={book.volume}")

    for ts, _src, _n, tid, msg in merged_events(args.log52, args.log48):
        if tid == 52:
            stats["snap_total"] += 1
            if sec_id is not None and msg["SecurityID"] != sec_id:
                stats["snap_other_sec"] += 1
                continue
            e = msg["NoMDEntries"][0]
            snapshots.append((ts, msg["RptSeq"], mantissa(e["MDEntryPx"]), e["MDEntrySize"]))
            if not seeded:
                sec_id = msg["SecurityID"]
                book.seed(msg, ts)
                seeded = True
                print(f"SEED  {ts[11:26]}  SecurityID={sec_id}  rpt={book.rpt_seq}  "
                      f"px={fmt(book.last_px)}  sz={book.last_size}  "
                      f"limits=[{fmt(mantissa(msg['LowLimitPrice']))}, "
                      f"{fmt(mantissa(msg['HighLimitPrice']))}]  status={msg['MDSecurityTradingStatus']}")
                for pts, pe in pre_seed:          # 48s that arrived before the snapshot
                    if pe["SecurityID"] == sec_id:
                        do_apply(pe, pts)
                pre_seed.clear()
        elif tid == 48:
            for entry in msg["NoMDEntries"]:      # entries applied in message order
                stats["inc_total"] += 1
                if not seeded:
                    pre_seed.append((ts, entry))
                    continue
                if entry["SecurityID"] != sec_id:
                    stats["inc_other_sec"] += 1
                    continue
                do_apply(entry, ts)
        else:
            print(f"ignoring templateId {tid}", file=sys.stderr)

    if not seeded:
        sys.exit("No 52 snapshot found - nothing to seed from.")

    print("\n== Final picture ==")
    print(f"as of {book.last_ts}  rpt={book.rpt_seq}")
    print(f"last trade : {fmt(book.last_px)} x {book.last_size} ({book.last_aggressor})")
    print(f"since seed : trades={book.trades} volume={book.volume} "
          f"high={fmt(book.high)} low={fmt(book.low)}")
    print(f"counts     : {stats}")

    if not args.no_verify:
        # For each snapshot: last replayed trade with RptSeq <= snapshot RptSeq must match.
        hist_rpt = [h[0] for h in book.history]
        # The 48 log may start after the seed snapshot. Trades with RptSeq between the seed
        # and the first 48 entry are not in the 48 log, so snapshots in that window can
        # legitimately differ from the replay. Report them separately.
        first_inc_rpt = book.history[1][0] if len(book.history) > 1 else None
        ok = bad = gap_ok = gap_diff = 0
        examples = []
        for ts, rpt, px, sz in snapshots:
            k = bisect.bisect_right(hist_rpt, rpt) - 1
            if k < 0:
                continue                            # snapshot older than the seed
            _, hpx, hsz = book.history[k]
            same = (hpx, hsz) == (px, sz)
            if first_inc_rpt is not None and rpt < first_inc_rpt:
                gap_ok, gap_diff = gap_ok + same, gap_diff + (not same)
            elif same:
                ok += 1
            else:
                bad += 1
                if len(examples) < 5:
                    examples.append((ts, rpt, fmt(px), sz, fmt(hpx), hsz))
        print(f"\n== Verify against {len(snapshots)} 52 snapshots ==")
        print(f"covered by 48 log : match={ok}  MISMATCH={bad}")
        print(f"before first 48 (RptSeq < {first_inc_rpt}, trades not in 48 log): "
              f"same-as-seed={gap_ok}  newer-trade-in-snapshot={gap_diff}")
        for ex in examples:
            print("  MISMATCH ts=%s rpt=%s snap=%s x %s replay=%s x %s" % ex)

    if args.csv:
        with open(args.csv, "w", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(["timestamp", "rpt_seq", "price", "size", "aggressor", "trade_id",
                        "trades_since_seed", "volume_since_seed", "high", "low"])
            w.writerows(out_rows)
        print(f"\nwrote {len(out_rows)} rows to {args.csv}")


if __name__ == "__main__":
    main()
