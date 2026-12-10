#!/usr/bin/env python3
"""Summaries and LaTeX tables of the v5 campaign.

Reads raw/es.jsonl, raw/ch.jsonl (one JSON line per run) and
raw/<engine>-b3.jsonl (one line per crash repetition), and writes
summary/*.csv and generated/tab-*.tex. Every table cell comes from these
files; the manuscript never types a result number (number_ledger.py
writes the macros of generated/numbers.tex from the same summaries).

Means carry 95% confidence intervals from the t distribution over the runs
(seeds) of a configuration.
"""
import csv
import json
import math
import os
import statistics as st
import sys
from collections import defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
RAW = os.path.join(HERE, "raw")
T975 = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447, 7: 2.365, 8: 2.306, 9: 2.262}
ENGINES = ["es", "ch"]
ENAME = {"es": "Elasticsearch", "ch": "ClickHouse"}
SYS = {"pcdl": "2PCDL", "pcdlnogc": "2PCDL, no group commit", "serial": "Serial",
       "extpg": "External WAL (PostgreSQL)", "extpgnogc": "External WAL (PostgreSQL), no group commit",
       "cg": "Client-coordinated", "cg500": "Client-coordinated, 0.5 s lease", "cggc": "Grouped client-coordinated",
       "pcdlf1u": "2PCDL, one request in flight, unmerged",
       "occ": "CW-retry", "raw": "Unprotected", "rawgc": "Grouped Unprotected",
       "rawdirect": "Direct Unprotected", "rawdirectgc": "Grouped direct Unprotected", "chtxn": "Experimental transactions"}
ORDER = ["pcdl", "pcdlnogc", "serial", "cg", "cg500", "occ", "raw", "rawgc", "rawdirect", "rawdirectgc", "chtxn"]


def rpu(r):
    """HTTP requests to the engine per committed unit in the measured window."""
    return r["engine_requests"] / r["committed"] if r.get("committed") else 0.0


def load(engine):
    p = os.path.join(RAW, engine + ".jsonl")
    if not os.path.exists(p):
        return []
    rows = [json.loads(l) for l in open(p, encoding="utf-8") if l.strip()]
    # E3 keeps only the aggregate line of each multi-partition run.
    return [r for r in rows if r.get("exp") != "E3" or r.get("aggregate")]


def load_extra(name):
    """raw/<name>.jsonl of a separate harness (E15: <engine>-late, E16: ch-scan)."""
    p = os.path.join(RAW, name + ".jsonl")
    return [json.loads(l) for l in open(p, encoding="utf-8") if l.strip()] if os.path.exists(p) else []


def load_b3(engine):
    p = os.path.join(RAW, engine + "-b3.jsonl")
    return [json.loads(l) for l in open(p, encoding="utf-8") if l.strip()] if os.path.exists(p) else []


def mci(xs):
    xs = [float(x) for x in xs]
    if not xs:
        return None, None
    m = math.fsum(xs) / len(xs)
    if len(xs) < 2:
        return m, 0.0
    return m, T975.get(len(xs) - 1, 1.96) * st.stdev(xs) / math.sqrt(len(xs))


def group(rows, keys):
    g = defaultdict(list)
    for r in rows:
        g[tuple(r.get(k) for k in keys)].append(r)
    return g


def fmt(m, ci, d=0):
    if m is None:
        return "--"
    if d == 0:
        return f"{m:,.0f} $\\pm$ {ci:,.0f}"
    return f"{m:,.{d}f} $\\pm$ {ci:,.{d}f}"


def tput(x):
    """A throughput: one decimal below 100, so that the ratios the text
    states can be recomputed from the printed values."""
    return f"{x:,.1f}" if round(x, 1) < 100 else f"{x:,.0f}"


def fmt_tps(m, ci):
    if m is None:
        return "--"
    return fmt(m, ci, d=1 if round(m, 1) < 100 else 0)


def write_csv(name, header, rows):
    os.makedirs(os.path.join(HERE, "summary"), exist_ok=True)
    with open(os.path.join(HERE, "summary", name), "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


def write_tex(name, lines):
    os.makedirs(os.path.join(HERE, "generated"), exist_ok=True)
    with open(os.path.join(HERE, "generated", name), "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")


def viol_runs(rs):
    return sum(1 for r in rs if r["final_violations"] > 0), len(rs)


def mism_runs(rs):
    return sum(1 for r in rs if r["doc_mismatches"] > 0), len(rs)


def e14_phases(r):
    """Throughput phases of one E14 run, from its 5 s samples. Times are
    seconds since the measured window opened. before: mean throughput
    before the power-off request; stall_s: the longest stretch of
    consecutive intervals below half of that between the power-off request
    and the power-on (the host goes off some seconds after the request);
    down: mean while the host is off; after: mean from the engine's restart
    to the end."""
    st = r["start_ns"]
    off, on, up = ((r[k] - st) / 1e9 for k in ("node_off_ns", "node_on_ns", "node_up_ns"))
    sm = r["samples"]
    iv = []  # (start, end, tps)
    for i, x in enumerate(sm):
        pt, pc = (sm[i - 1]["t_s"], sm[i - 1]["committed"]) if i else (0.0, 0)
        iv.append((pt, x["t_s"], (x["committed"] - pc) / (x["t_s"] - pt)))
    def mean(a, b):
        xs = [(t1 - t0, x) for t0, t1, x in iv if t0 >= a and t1 <= b]
        return sum(d * x for d, x in xs) / sum(d for d, _ in xs)
    before = mean(0, off)
    stall, run = 0.0, None
    for t0, t1, x in iv:
        if t1 <= off or t0 >= on:
            continue
        if x < before / 2:
            run = t0 if run is None else run
            stall = max(stall, t1 - run)
        else:
            run = None
    plot_series = []
    for t0, t1, x in iv:
        t_cur = t0 + 5.0
        while t1 - t_cur > 2.5:
            plot_series.append((t_cur, x))
            t_cur += 5.0
        plot_series.append((t1, x))
    return {"off": off, "on": on, "up": up, "before": before, "stall_s": stall,
            "down": mean(off, on), "after": mean(up, iv[-1][1]),
            "series": [(t1, x) for _, t1, x in iv], "plot_series": plot_series}


def load_trace(r):
    """The engine-state trace of an E14 run, as (seconds, record) pairs."""
    p = os.path.join(RAW, os.path.basename(r.get("trace", "")))
    if not r.get("trace") or not os.path.exists(p):
        return []
    out = []
    for l in open(p, encoding="utf-8"):
        try:
            x = json.loads(l)
        except ValueError:  # a sample cut off by the end of the run
            continue
        out.append(((x["t_ns"] - r["start_ns"]) / 1e9, x))
    return out


def summary_rows(rows, keys):
    out = []
    for k, rs in sorted(group(rows, keys).items(), key=lambda kv: [str(x) for x in kv[0]]):
        tps = mci([r["tps"] for r in rs])
        p50 = mci([r["p50_ms"] for r in rs])
        p95 = mci([r["p95_ms"] for r in rs])
        p99 = mci([r["p99_ms"] for r in rs])
        v, n = viol_runs(rs)
        mm, _ = mism_runs(rs)
        out.append(list(k) + [n, round(tps[0], 3), round(tps[1], 3), round(p50[0], 3), round(p95[0], 3), round(p95[1], 3),
                              round(p99[0], 3), v, mm,
                              round(mci([r["aborted"] for r in rs])[0], 3),
                              round(mci([r["retries"] for r in rs])[0], 3),
                              round(mci([r["abandoned"] for r in rs])[0], 3),
                              sum(r["records_left"] for r in rs),
                              round(mci([r["gc_waves"] / r["gc_requests"] if r["gc_requests"] else 0 for r in rs])[0], 3)])
    return out


SUMHDR = ["n", "tps_mean", "tps_ci95", "p50_ms", "p95_ms", "p95_ci95", "p99_ms", "violating_runs",
          "mismatch_runs", "aborted_mean", "retries_mean", "abandoned_mean", "records_left", "waves_per_request"]


def main():
    data = {e: load(e) for e in ENGINES}
    b3 = {e: load_b3(e) for e in ENGINES}
    allrows = [r for e in ENGINES for r in data[e]]

    # Summaries per experiment.
    specs = {
        "E1": ["engine", "system", "clients"],
        "E1c": ["engine", "system", "clients"],
        "E2": ["engine", "system", "k", "zipf"],
        "E3": ["engine", "system", "parts"],
        "E4": ["engine", "system", "clients"],
        "E5": ["engine", "system", "clients"],
        "E6": ["engine", "system", "clients"],
        "E6b": ["engine", "system", "clients"],
        "E7": ["engine", "system", "clients"],
        "E8": ["engine", "system", "clients"],
        "E11": ["engine", "system", "clients"],
        "E8b": ["engine", "system", "clients"],
        "E2t": ["engine", "system", "k"],
        "E4b": ["engine", "system", "clients"],
        "E13": ["engine", "system", "clients"],
    }
    for exp, keys in specs.items():
        rows = [r for r in allrows if r.get("exp") == exp]
        write_csv(f"{exp.lower()}.csv", keys + SUMHDR, summary_rows(rows, keys))

    # Table: throughput by clients (E1), one block per engine.
    clients = [1, 4, 16, 32]
    lines = []
    for e in ENGINES:
        rows = [r for r in data[e] if r.get("exp") == "E1"]
        if not rows:
            continue
        g = group(rows, ["system", "clients"])
        for s in ORDER:
            if not any(k[0] == s for k in g):
                continue
            cells = [fmt_tps(*mci([r["tps"] for r in g.get((s, c), [])])) for c in clients]
            allr = [r for c in clients for r in g.get((s, c), [])]
            v, n = viol_runs(allr)
            mm, _ = mism_runs(allr)
            lines.append(f"{ENAME[e]} & {SYS[s]} & " + " & ".join(cells) + f" & {v} of {n} & {mm} of {n} \\\\")
        lines.append("\\midrule")
    if lines and lines[-1] == "\\midrule":
        lines.pop()
    write_tex("tab-e1.tex", lines)

    # Table: p95 latency by clients (E1).
    lines = []
    for e in ENGINES:
        rows = [r for r in data[e] if r.get("exp") == "E1"]
        if not rows:
            continue
        g = group(rows, ["system", "clients"])
        for s in ORDER:
            if not any(k[0] == s for k in g):
                continue
            cells = [fmt(*mci([r["p95_ms"] for r in g.get((s, c), [])]), d=1) for c in clients]
            lines.append(f"{ENAME[e]} & {SYS[s]} & " + " & ".join(cells) + " \\\\")
        lines.append("\\midrule")
    if lines and lines[-1] == "\\midrule":
        lines.pop()
    write_tex("tab-e1lat.tex", lines)

    # Table: client disconnects (E1c).
    lines = []
    for e in ENGINES:
        rows = [r for r in data[e] if r.get("exp") == "E1c"]
        for s in ORDER:
            rs = [r for r in rows if r["system"] == s]
            if not rs:
                continue
            v, n = viol_runs(rs)
            mm, _ = mism_runs(rs)
            cr = sum(r["crashed"] for r in rs)  # totals over the runs
            ab = sum(r["abandoned"] for r in rs)
            lines.append(f"{ENAME[e]} & {SYS[s]} & {fmt_tps(*mci([r['tps'] for r in rs]))} & {cr:,.0f} & {ab:,.0f} & {v} of {n} & {mm} of {n} \\\\")
    write_tex("tab-e1c.tex", lines)

    # Table: transaction size and skew (E2), 2PCDL vs Unprotected.
    lines = []
    for e in ENGINES:
        rows = [r for r in data[e] if r.get("exp") == "E2"]
        g = group(rows, ["system", "k", "zipf"])
        for k in [2, 4, 8, 16]:
            for z in [0.0, 0.99]:
                p = g.get(("pcdl", k, z), [])
                u = g.get(("raw", k, z), [])
                c = g.get(("cg", k, z), [])
                if not p and not u:
                    continue
                vu, nu = viol_runs(u)
                vp, np_ = viol_runs(p)
                cgc = f"{fmt_tps(*mci([r['tps'] for r in c]))} & {fmt(*mci([r['p95_ms'] for r in c]), d=1)}" if c else "-- & --"
                lines.append(f"{ENAME[e]} & {k} & {z:g} & {fmt_tps(*mci([r['tps'] for r in p]))} & {fmt(*mci([r['p95_ms'] for r in p]), d=1)} & {vp} of {np_} & {cgc} & {fmt_tps(*mci([r['tps'] for r in u]))} & {vu} of {nu} \\\\")
        lines.append("\\midrule")
    if lines and lines[-1] == "\\midrule":
        lines.pop()
    write_tex("tab-e2.tex", lines)

    # Table: partitioned managers (E3).
    lines = []
    for e in ENGINES:
        rows = [r for r in data[e] if r.get("exp") == "E3"]
        g = group(rows, ["parts"])
        for parts in sorted(k[0] for k in g):
            rs = g[(parts,)]
            v, n = viol_runs(rs)
            wpr = mci([r["gc_waves"] / r["gc_requests"] for r in rs if r["gc_requests"]])[0]
            lines.append(f"{ENAME[e]} & {parts} & {fmt_tps(*mci([r['tps'] for r in rs]))} & {fmt(*mci([r['p95_ms'] for r in rs]), d=1)} & {wpr:.1f} & {v} of {n} \\\\")
    write_tex("tab-e3.tex", lines)

    # Table: TPC-C-derived (E4).
    lines = []
    for e in ENGINES:
        rows = [r for r in data[e] if r.get("exp") == "E4"]
        g = group(rows, ["system", "clients"])
        for s in ORDER:
            if not any(k[0] == s for k in g):
                continue
            cells = [fmt_tps(*mci([r["tps"] for r in g.get((s, c), [])])) for c in [1, 16, 32]]
            allr = [r for c in [1, 16, 32] for r in g.get((s, c), [])]
            v, n = viol_runs(allr)
            lines.append(f"{ENAME[e]} & {SYS[s]} & " + " & ".join(cells) + f" & {v} of {n} \\\\")
        lines.append("\\midrule")
    if lines and lines[-1] == "\\midrule":
        lines.pop()
    write_tex("tab-e4.tex", lines)

    # Table: auditor on (E1, 16 clients) vs off (E5).
    lines = []
    for e in ENGINES:
        for s in ["pcdl", "raw"]:
            on = [r for r in data[e] if r.get("exp") == "E1" and r["system"] == s and r["clients"] == 16]
            off = [r for r in data[e] if r.get("exp") == "E5" and r["system"] == s]
            if not on or not off:
                continue
            mon, moff = mci([r["tps"] for r in on])[0], mci([r["tps"] for r in off])[0]
            lines.append(f"{ENAME[e]} & {SYS[s]} & {fmt_tps(*mci([r['tps'] for r in on]))} & {fmt_tps(*mci([r['tps'] for r in off]))} & {100 * (mon - moff) / mon:.1f}\\% \\\\")
    write_tex("tab-e5.tex", lines)

    # Table: hung requests (E6).
    lines = []
    for e in ENGINES:
        rs = [r for r in data[e] if r.get("exp") == "E6"]
        if not rs:
            continue
        v, n = viol_runs(rs)
        mm, _ = mism_runs(rs)
        tot = lambda f: sum(r[f] for r in rs)
        lines.append(f"{ENAME[e]} & {tot('hangs'):,} & {tot('aborted'):,} & {tot('fenced_late_writes'):,} & {fmt(*mci([r['p99_ms'] for r in rs]))} & {v} of {n} & {mm} of {n} \\\\")
    write_tex("tab-e6.tex", lines)

    # Table: ClickHouse native transactions (E7).
    lines = []
    rows = [r for r in data["ch"] if r.get("exp") == "E7"]
    g = group(rows, ["system", "clients"])
    for s in ["chtxn", "pcdl", "raw"]:
        if not any(k[0] == s for k in g):
            continue
        cells = [fmt_tps(*mci([r["tps"] for r in g.get((s, c), [])])) for c in [1, 4, 16]]
        allr = [r for c in [1, 4, 16] for r in g.get((s, c), [])]
        v, n = viol_runs(allr)
        mm, _ = mism_runs(allr)
        lines.append(f"{SYS[s]} & " + " & ".join(cells) + f" & {v} of {n} & {mm} of {n} \\\\")
    write_tex("tab-e7.tex", lines)

    # Table: crash campaign (B3).
    lines = []
    b3rows = []
    for e in ENGINES:
        rs = b3[e]
        for pt in ["lock:acquired", "read:done", "record:created", "doc:partial", "doc:written", "record:deleted",
                   "rb:recorded", "rb:partial", "rb:restored"]:
            x = [r for r in rs if r["point"] == pt]
            if not x:
                continue
            ok = sum(1 for r in x if r["ok"])
            inc = sum(r["incomplete_before_recovery"] for r in x)
            mx = max(r["recover_ms"] for r in x)
            ack = sum(r.get("acked_commits", 0) for r in x)
            unk = sum(r.get("unknown_outcome", 0) for r in x)
            app = sum(r.get("unknown_applied", 0) for r in x)
            mk = sum(r.get("marker_partial", 0) + r.get("marker_lost_commit", 0) + r.get("marker_abort_seen", 0) for r in x)
            b3rows.append([e, pt, len(x), ok, inc, round(mx, 3), ack, unk, app, mk])
            lines.append(f"{ENAME[e]} & \\texttt{{{pt}}} & {ok} of {len(x)} & {inc:,} & {ack:,} & {unk} ({app}) & {mk} & {mx:,.0f} \\\\")
        lines.append("\\midrule")
    if lines and lines[-1] == "\\midrule":
        lines.pop()
    write_csv("b3.csv", ["engine", "point", "reps", "ok", "incomplete_recovered", "max_recover_ms", "acked_commits", "unknown_outcome", "unknown_applied", "marker_failures"], b3rows)
    write_tex("tab-b3.tex", lines)

    # Table: delayed record creates (E6b).
    lines = []
    for e in ENGINES:
        rs = [r for r in data[e] if r.get("exp") == "E6b"]
        if not rs:
            continue
        v, n = viol_runs(rs)
        mm, _ = mism_runs(rs)
        tot = lambda f: sum(r[f] for r in rs)
        lines.append(f"{ENAME[e]} & {tot('create_errors_injected'):,} & {tot('late_creates_fenced'):,} & {tot('late_creates_applied'):,} & {tot('fenced_late_writes'):,} & {tot('errors'):,} & {v} of {n} & {mm} of {n} \\\\")
    write_tex("tab-e6b.tex", lines)

    # Table: request merging vs request concurrency (E8, 32 clients).
    lines = []
    csvrows = []
    for e in ENGINES:
        rows = [r for r in data[e] if r.get("exp") == "E8"]
        g = group(rows, ["system"])
        for sname, label in [("pcdlf1", "1"), ("pcdlf2", "2"), ("pcdlf4", "4"), ("pcdlf8", "8"), ("pcdlf32", "32"), ("pcdlnogc", "no group commit")]:
            rs = g.get((sname,), [])
            if not rs:
                continue
            v, n = viol_runs(rs)
            wpr = mci([r["gc_waves"] / r["gc_requests"] if r["gc_requests"] else 1.0 for r in rs])[0]
            req = mci([rpu(r) for r in rs])[0]
            tps = mci([r["tps"] for r in rs])
            csvrows.append([e, sname, len(rs), round(tps[0], 3), round(tps[1], 3), round(wpr, 3), round(req, 3), v])
            lines.append(f"{ENAME[e]} & {label} & {fmt_tps(*tps)} & {fmt(*mci([r['p95_ms'] for r in rs]), d=1)} & {wpr:.1f} & {req:.2f} & {v} of {n} \\\\")
        lines.append("\\midrule")
    if lines and lines[-1] == "\\midrule":
        lines.pop()
    write_csv("e8.csv", ["engine", "system", "n", "tps_mean", "tps_ci95", "waves_per_request", "requests_per_unit", "violating_runs"], csvrows)
    write_tex("tab-e8.tex", lines)

    # Table: HTTP requests per committed unit (E1, 32 clients).
    lines = []
    csvrows = []
    for e in ENGINES:
        for s_ in ORDER:
            rs = [r for r in data[e] if r.get("exp") == "E1" and r["system"] == s_ and r["clients"] == 32]
            if not rs:
                continue
            req = mci([rpu(r) for r in rs])[0]
            csvrows.append([e, s_, round(req, 3)])
    write_csv("requests.csv", ["engine", "system", "requests_per_unit_32"], csvrows)

    # Table: sustained load (E9): throughput and storage over time.
    lines = []
    csvrows = []
    for e in ENGINES:
        rs = [r for r in data[e] if r.get("exp") == "E9"]
        if not rs:
            continue
        r = rs[0]
        sm = r.get("samples", [])
        prev_t, prev_c = 0.0, 0
        for x in sm:
            tps = (x["committed"] - prev_c) / (x["t_s"] - prev_t) if x["t_s"] > prev_t else 0
            prev_t, prev_c = x["t_s"], x["committed"]
            csvrows.append([e, round(x["t_s"], 1), x["committed"], round(tps, 3), x["records"], x["meta_bytes"], x["meta_docs"], x.get("meta_deleted", 0), x["data_bytes"], x["data_docs"]])
        # One row per chosen sample: the sample nearest to each of these
        # times since the measured window opened; throughput over the 30 s
        # before the sample; storage and records at the sample.
        for want in (60, 300, 600, 900, 1200):
            i = min(range(len(sm)), key=lambda k: abs(sm[k]["t_s"] - want))
            x = sm[i]
            pt, pc = (sm[i - 1]["t_s"], sm[i - 1]["committed"]) if i > 0 else (0.0, 0)
            tps = (x["committed"] - pc) / (x["t_s"] - pt)
            rows_ = f"{x['meta_docs']:,}" if e == "ch" else "--"
            lines.append(f"{ENAME[e]} & {x['t_s'] / 60:.0f} & {x['committed']:,} & {tput(tps)} & {x['records']:,} & {x['meta_bytes'] / 2**20:,.1f} & {rows_} & {x['data_bytes'] / 2**20:,.1f} \\\\")
        lines.append("\\midrule")
    if lines and lines[-1] == "\\midrule":
        lines.pop()
    write_csv("e9.csv", ["engine", "t_s", "committed", "tps_interval", "records", "meta_bytes", "meta_docs", "meta_deleted", "data_bytes", "data_docs"], csvrows)
    write_tex("tab-e9.tex", lines)

    # Table: recovery time against records left (E10).
    lines = []
    csvrows = []
    for e in ENGINES:
        rows = [r for r in data[e] if r.get("exp") == "E10"]
        if not rows:
            continue
        g = group(rows, ["records", "workers"])
        for nrec in sorted({k[0] for k in g}):
            cells = []
            for wk in [1, 16, 64]:
                rs = g.get((nrec, wk), [])
                m = mci([r["recover_ms"] for r in rs])
                ok = all(r["ok"] for r in rs)
                csvrows.append([e, nrec, wk, len(rs), round(m[0], 3) if m[0] is not None else "", round(m[1], 3) if m[1] is not None else "", ok])
                cells.append(fmt(*m) if m[0] is not None else "--")
            allok = sum(1 for wk in [1, 16, 64] for r in g.get((nrec, wk), []) if r["ok"])
            alln = sum(len(g.get((nrec, wk), [])) for wk in [1, 16, 64])
            lines.append(f"{ENAME[e]} & {nrec:,} & " + " & ".join(cells) + f" & {allok} of {alln} \\\\")
        lines.append("\\midrule")
    if lines and lines[-1] == "\\midrule":
        lines.pop()
    write_csv("e10.csv", ["engine", "records", "workers", "n", "recover_ms", "ci95", "all_ok"], csvrows)
    write_tex("tab-e10.tex", lines)

    # Second pass (E11, E8b, E2t, E4b).
    def wpr(r):
        return r["gc_waves"] / r["gc_requests"] if r.get("gc_requests") else None
    lines = []
    rows = [r for r in data["es"] if r.get("exp") == "E12"]
    for c in [16, 32]:
        for s_ in ["pcdl", "cg", "cggc"]:
            rs = [r for r in rows if r["system"] == s_ and r["clients"] == c]
            if not rs:
                continue
            v, n = viol_runs(rs)
            mm, _ = mism_runs(rs)
            lines.append(f"{c} & {SYS[s_]} & {fmt_tps(*mci([r['tps'] for r in rs]))} & {fmt(*mci([r['p95_ms'] for r in rs]), d=1)} & {mci([rpu(r) for r in rs])[0]:.2f} & {v + mm} of {n} \\\\")
        lines.append("\\midrule")
    if lines and lines[-1] == "\\midrule":
        lines.pop()
    write_tex("tab-e11.tex", lines)

    lines = []
    for e in ENGINES:
        rows = [r for r in data[e] if r.get("exp") == "E8b"]
        for s_, label in [("pcdl", "1, merged"), ("pcdlf1u", "1, unmerged"), ("pcdlnogc", "no group commit")]:
            rs = [r for r in rows if r["system"] == s_]
            if not rs:
                continue
            v, n = viol_runs(rs)
            w = [wpr(r) for r in rs if wpr(r) is not None]
            ws = f"{mci(w)[0]:.1f}" if w else "1.0"
            lines.append(f"{ENAME[e]} & {label} & {fmt_tps(*mci([r['tps'] for r in rs]))} & {fmt(*mci([r['p95_ms'] for r in rs]), d=1)} & {ws} & {mci([rpu(r) for r in rs])[0]:.2f} & {v} of {n} \\\\")
        lines.append("\\midrule")
    if lines and lines[-1] == "\\midrule":
        lines.pop()
    write_tex("tab-e8b.tex", lines)

    lines = []
    rows = [r for r in data["es"] if r.get("exp") == "E2t"]
    for k in [8, 16]:
        for s_ in ["pcdl", "cg", "cggc"]:
            rs = [r for r in rows if r["system"] == s_ and r["k"] == k]
            if not rs:
                continue
            v, n = viol_runs(rs)
            lines.append(f"{k} & {SYS[s_]} & {fmt_tps(*mci([r['tps'] for r in rs]))} & {fmt(*mci([r['p95_ms'] for r in rs]), d=1)} & {fmt(*mci([r['p95_all_ms'] for r in rs]), d=1)} & {sum(r['abandoned'] for r in rs):,} & {sum(r['measured_units'] for r in rs):,} & {v} of {n} \\\\")
        lines.append("\\midrule")
    if lines and lines[-1] == "\\midrule":
        lines.pop()
    write_tex("tab-e2t.tex", lines)

    lines = []
    for e in ENGINES:
        rows = [r for r in data[e] if r.get("exp") == "E4b"]
        for s_ in ["pcdl", "raw", "rawgc", "rawdirect", "rawdirectgc"]:
            rs = [r for r in rows if r["system"] == s_]
            if not rs:
                continue
            v, n = viol_runs(rs)
            lines.append(f"{ENAME[e]} & {SYS[s_]} & {fmt_tps(*mci([r['tps'] for r in rs]))} & {mci([rpu(r) for r in rs])[0]:.2f} & {v} of {n} \\\\")
        lines.append("\\midrule")
    if lines and lines[-1] == "\\midrule":
        lines.pop()
    write_tex("tab-e4b.tex", lines)

    # Table: sustained load for 2PCDL and the grouped baselines (E13).
    def itps(sm, i):
        pt, pc = (sm[i - 1]["t_s"], sm[i - 1]["committed"]) if i > 0 else (0.0, 0)
        return (sm[i]["committed"] - pc) / (sm[i]["t_s"] - pt)
    lines = []
    csvrows = []
    for s_ in ["pcdl", "cggc", "rawgc"]:
        rs = sorted([r for r in data["es"] if r.get("exp") == "E13" and r["system"] == s_ and r.get("samples")], key=lambda r: r["seed"])
        if not rs:
            continue
        cols = []
        for r in rs:
            sm = r["samples"]
            tp = [itps(sm, i) for i in range(len(sm))]
            for i, x in enumerate(sm):
                csvrows.append([s_, r["seed"], round(x["t_s"], 1), x["committed"], round(tp[i], 3), x["records"], x["meta_bytes"], x["data_bytes"]])
            cols.append((r["committed"], sum(tp[:10]) / 10, sum(tp[-10:]) / 10, min(tp), r["p95_ms"],
                         max(x["meta_bytes"] for x in sm) / 2**20, max(x["data_bytes"] for x in sm) / 2**20))
        m = [sum(c[j] for c in cols) / len(cols) for j in range(7)]
        v, n = viol_runs(rs)
        # Unprotected keeps no metadata; its meta figure is the status index
        # a client-coordinated run left behind.
        meta = "--" if s_ == "rawgc" else f"{m[5]:,.0f}"
        lines.append(f"{SYS[s_]} & {n} & {m[0]:,.0f} & {tput(m[1])} & {tput(m[2])} & {tput(m[3])} & {m[4]:,.1f} & {meta} & {m[6]:,.0f} & {v} of {n} \\\\")
    write_csv("e13.csv", ["system", "seed", "t_s", "committed", "tps_interval", "records", "meta_bytes", "data_bytes"], csvrows)
    write_tex("tab-e13.tex", lines)

    # Table: one engine host powered off under load and on again (E14).
    lines = []
    csvrows = []
    for e in ENGINES:
        rs = sorted([r for r in data[e] if r.get("exp") == "E14"], key=lambda r: r["seed"])
        if not rs:
            continue
        ph = [e14_phases(r) for r in rs]
        v, n = viol_runs(rs)
        mm, _ = mism_runs(rs)
        lines.append(f"{ENAME[e]} & {n} & {sum(r['committed'] for r in rs):,} & {fmt_tps(*mci([p['before'] for p in ph]))}"
                     f" & {fmt(*mci([p['stall_s'] for p in ph]))} & {max(r['max_ms'] for r in rs) / 1000:.1f}"
                     f" & {sum(r['errors'] for r in rs):,} & {v} of {n} & {mm} of {n} & {sum(r['records_left'] for r in rs):,} \\\\")
        for r, p in zip(rs, ph):
            for t, x in p["series"]:
                csvrows.append([e, r["seed"], round(t, 1), round(x, 3)])
        # The figure shows the first run with an engine-state trace.
        tr = [(r, p) for r, p in zip(rs, ph) if load_trace(r)]
        if tr:
            with open(os.path.join(HERE, "generated", f"plot-e14-{e}.csv"), "w", encoding="utf-8", newline="") as f:
                w = csv.writer(f)
                w.writerow(["t", "tps"])
                w.writerows([(round(t, 1), round(x, 1)) for t, x in tr[0][1]["plot_series"]])
    write_csv("e14.csv", ["engine", "seed", "t_s", "tps_interval"], csvrows)
    write_tex("tab-e14.tex", lines)

    # Table: where the time goes (2PCDL, E1, with and without group commit).
    phases = ["lock_acquire", "before_image", "record_create", "doc_write", "record_delete", "release"]
    lines = []
    csvrows = []
    for e in ENGINES:
        for s in ["pcdl", "pcdlnogc"]:
            for c in [1, 32]:
                rs = [r for r in data[e] if r.get("exp") == "E1" and r["system"] == s and r["clients"] == c and r.get("phase_ms")]
                if not rs:
                    continue
                ms = [mci([r["phase_ms"][p] for r in rs])[0] for p in phases]
                e2e = mci([r["e2e_mean_ms"] for r in rs])[0]
                res = mci([r["residual_ms"] for r in rs])[0]
                csvrows.append([e, s, c] + [round(x, 3) for x in ms] + [round(e2e, 3), round(res, 3)])
                lines.append(f"{ENAME[e]} & {SYS[s]} & {c} & " + " & ".join(f"{x:.1f}" for x in ms) + f" & {e2e:,.1f} & {res:.2f} \\\\")
    write_csv("phases.csv", ["engine", "system", "clients"] + phases + ["e2e_ms", "residual_ms"], csvrows)
    write_tex("tab-phases.tex", lines)

    # Table: end-to-end AI agent memory frameworks (Mem0 and Letta).
    ag_rows = load_extra("es-agents") + load_extra("ch-agents")
    if ag_rows:
        ag_sys = {
            "pcdl": "2PCDL",
            "pcdl_queue": "2PCDL + turn queue",
            "cg": "Client-coordinated",
            "cw_retry": "CW-retry",
            "unprotected": "Unprotected",
        }
        ag_fw = {"mem0": "Mem0", "letta": "Letta-style"}
        lines = []
        csvrows = []
        for e in ENGINES:
            for fw in ["mem0", "letta"]:
                modes = ["pcdl", "pcdl_queue", "cg", "cw_retry", "unprotected"] if e == "es" else ["pcdl", "pcdl_queue", "unprotected"]
                for m in modes:
                    rs = [r for r in ag_rows if r["engine"] == e and r["framework"] == fw and r["mode"] == m]
                    if not rs:
                        continue
                    n = len(rs)
                    ts_m, ts_ci = mci([r["mean_turn_ms"] / 1000.0 for r in rs])
                    cm_m, cm_ci = mci([r["mean_commit_ms"] for r in rs])
                    sh_m, _ = mci([r["commit_share_pct"] for r in rs])
                    rt_m, _ = mci([r["recon_retries"] for r in rs])
                    an_m, _ = mci([r["anomalies"] for r in rs])
                    corrupt = sum(1 for r in rs if r["anomalies"] > 0)
                    frac_r = sum(1 for r in rs if r["fractured_reads"] > 0)
                    viol_r = sum(1 for r in rs if r["violated"] > 0)
                    rec_left = sum(r["active_records_left"] for r in rs)
                    csvrows.append([
                        e, fw, m, n,
                        round(ts_m, 3), round(ts_ci, 3),
                        round(cm_m, 2), round(cm_ci, 2),
                        round(sh_m, 2), round(rt_m, 2), round(an_m, 2),
                        corrupt, frac_r, viol_r, rec_left,
                    ])
                    rt_cell = "--" if m == "unprotected" else f"{rt_m:.1f}"
                    lines.append(
                        f"{ENAME[e]} & {ag_fw[fw]} & {ag_sys[m]} & "
                        f"{fmt(ts_m, ts_ci, d=2)} & {fmt(cm_m, cm_ci, d=0)} & "
                        f"{sh_m:.1f}\\% & {rt_cell} & {corrupt} of {n} & {frac_r} of {n} \\\\"
                    )
                lines.append("\\midrule")
        if lines and lines[-1] == "\\midrule":
            lines.pop()
        write_csv(
            "agents.csv",
            [
                "engine", "framework", "mode", "n",
                "turn_s_mean", "turn_s_ci95", "commit_ms_mean", "commit_ms_ci95",
                "share_pct_mean", "retries_mean", "anomalies_mean",
                "corrupt_runs", "fractured_runs", "viol_runs", "records_left",
            ],
            csvrows,
        )
        write_csv(
            "agents_raw.csv",
            ["engine", "framework", "mode", "seed", "turns", "committed_turns", "aborted_turns", "cap_abandoned_turns", "llm_attempts", "recon_retries", "mean_turn_ms", "mean_queue_ms", "mean_commit_ms", "commit_share_pct", "anomalies", "fractured_reads", "violated", "active_records_left", "fsync_probe_ms"],
            [[r["engine"], r["framework"], r["mode"], r["seed"], r.get("turns", 24), r["committed_turns"], r["aborted_turns"], 0 if r["mode"] == "unprotected" else max(0, (r.get("turns", 24) + r["recon_retries"]) - r["llm_attempts"]), r["llm_attempts"], r["recon_retries"], round(r["mean_turn_ms"], 2), round(r.get("mean_queue_ms", 0.0), 2), round(r["mean_commit_ms"], 2), round(r["commit_share_pct"], 2), r["anomalies"], r["fractured_reads"], r["violated"], r["active_records_left"], r.get("fsync_probe_ms", 0)]
             for r in ag_rows],
        )
        write_tex("tab-agents.tex", lines)

        # Data-driven TikZ rows for fig-plot-agents-v6.tex (3-panel horizontal chart).
        ag_short = {
            "pcdl": "2PCDL",
            "pcdl_queue": "2PCDL + queue",
            "cg": "Client-coord.",
            "cw_retry": "CW-retry",
            "unprotected": "Unprotected",
        }
        fig_lines = ["% Generated by analyze.py from raw/*-agents.jsonl. Do not edit."]
        y = 0.0
        step = 0.44
        gap = 0.34
        groups = [
            ("es", "mem0", "ES / Mem0", ["pcdl", "pcdl_queue", "cg", "cw_retry", "unprotected"]),
            ("es", "letta", "ES / Letta-style", ["pcdl", "pcdl_queue", "cg", "cw_retry", "unprotected"]),
            ("ch", "mem0", "CH / Mem0", ["pcdl", "pcdl_queue", "unprotected"]),
            ("ch", "letta", "CH / Letta-style", ["pcdl", "pcdl_queue", "unprotected"]),
        ]
        for gi, (e, fw, glabel, modes) in enumerate(groups):
            y_top = y
            for m in modes:
                rs = [r for r in ag_rows if r["engine"] == e and r["framework"] == fw and r["mode"] == m]
                if not rs:
                    continue
                n = len(rs)
                ts_m, ts_ci = mci([r["mean_turn_ms"] / 1000.0 for r in rs])
                cm_m, cm_ci = mci([r["mean_commit_ms"] for r in rs])
                qm_s, _ = mci([r.get("mean_queue_ms", 0.0) / 1000.0 for r in rs])
                rt_m, _ = mci([r["recon_retries"] for r in rs])
                viol_r = sum(1 for r in rs if r["violated"] > 0)
                corrupt = sum(1 for r in rs if r["anomalies"] > 0)
                cm_s = cm_m / 1000.0
                inf_s = max(0.0, ts_m - qm_s - cm_s)
                ok_flag = 1 if viol_r == 0 else 0
                bad_cnt = corrupt
                # Two <=7-arg macros (TeX limit is 9 args):
                # \agrowlat{y}{label}{inf_s}{q_s}{cm_s}{ts_lo}{ts_hi}
                # \agrowops{y}{mode}{cm_m}{cm_lo}{cm_hi}{rt_m}{badge}
                ts_lo = max(0.0, ts_m - ts_ci)
                ts_hi = ts_m + ts_ci
                cm_lo = max(0.0, cm_m - cm_ci)
                cm_hi = cm_m + cm_ci
                badge = f"\\agok{{0/{n}}}" if viol_r == 0 else f"\\agbad{{{bad_cnt}/{n}}}"
                is_raw = 1 if m == "unprotected" else 0
                fig_lines.append(
                    f"\\agrowlat{{{y:.3f}}}{{{ag_short[m]}}}{{{inf_s:.3f}}}{{{qm_s:.3f}}}{{{cm_s:.3f}}}{{{ts_lo:.3f}}}{{{ts_hi:.3f}}}"
                )
                fig_lines.append(
                    f"\\agrowops{{{y:.3f}}}{{{is_raw}}}{{{cm_m:.1f}}}{{{cm_lo:.1f}}}{{{cm_hi:.1f}}}{{{rt_m:.2f}}}{{{badge}}}"
                )
                y -= step
            y_bot = y + step
            y_mid = 0.5 * (y_top + y_bot)
            fig_lines.append(f"\\aggroup{{{y_top:.3f}}}{{{y_bot:.3f}}}{{{y_mid:.3f}}}{{{glabel}}}")
            if gi < len(groups) - 1:
                sep_y = y + 0.5 * (step - gap)
                fig_lines.append(f"\\agsep{{{sep_y:.3f}}}")
                y -= gap
        y_min = y + step - 0.36
        fig_header = [
            "% Generated by analyze.py from raw/*-agents.jsonl. Do not edit.",
            f"\\def\\agymin{{{y_min:.3f}}}",
        ]
        write_tex("fig-agents-data.tex", fig_header + fig_lines[1:])

    # Table: E17 -- Category (a) External WAL (PostgreSQL 16) vs 2PCDL.
    ext_es = load_extra("es-extpg")
    ext_ch = load_extra("ch-extpg")
    if ext_es or ext_ch:
        ext_by_e = {"es": ext_es, "ch": ext_ch}
        lines = []
        csvrows = []
        for e in ENGINES:
            erows = ext_by_e[e]
            if not erows:
                continue
            specs = [
                (1, "pcdl"), (1, "extpg"),
                (16, "pcdl"), (16, "extpg"),
                (32, "pcdl"), (32, "extpg"), (32, "pcdlnogc"), (32, "extpgnogc"),
            ]
            for c, s in specs:
                rs = [r for r in erows if r.get("exp") == "E17" and r["system"] == s and r["clients"] == c]
                if not rs:
                    continue
                n = len(rs)
                tm, tci = mci([r["tps"] for r in rs])
                pm, pci = mci([r["p95_ms"] for r in rs])
                recm, _ = mci([r["phase_ms"]["record_create"] + r["phase_ms"]["record_delete"] for r in rs if r.get("phase_ms")])
                erq, _ = mci([rpu(r) for r in rs])
                pgr, _ = mci([r.get("pg_requests", 0) / r["committed"] for r in rs if r.get("committed")])
                bad = sum(1 for r in rs if r["final_violations"] > 0 or r["doc_mismatches"] > 0 or r["records_left"] > 0)
                pg_cell = "--" if not s.startswith("extpg") else f"{pgr:.2f}"
                csvrows.append([
                    e, c, s, n, round(tm, 2), round(tci, 2),
                    round(pm, 2), round(pci, 2), round(recm, 2),
                    round(erq, 3), round(pgr, 3), bad,
                ])
                lines.append(
                    f"{ENAME[e]} & {c} & {SYS[s].replace('2PCDL', 'In-engine WAL (2PCDL)')} & {fmt_tps(tm, tci)} & {fmt(pm, pci)} & "
                    f"{recm:.1f} & {erq:.2f} & {pg_cell} & {bad} of {n} \\\\"
                )
            lines.append("\\midrule")
        if lines and lines[-1] == "\\midrule":
            lines.pop()
        write_csv(
            "extpg.csv",
            ["engine", "clients", "system", "n", "tps_mean", "tps_ci95", "p95_mean", "p95_ci95", "record_ms", "engine_rpu", "pg_rpu", "bad_runs"],
            csvrows,
        )
        write_csv(
            "extpg_raw.csv",
            ["engine", "seed", "order", "clients", "system", "committed", "tps", "p50_ms", "p95_ms", "p99_ms", "engine_requests", "pg_requests", "final_violations", "doc_mismatches", "records_left", "fsync_probe_ms"],
            [[r["engine"], r["seed"], r.get("order", 0), r["clients"], r["system"], r["committed"], round(r["tps"], 3), round(r["p50_ms"], 3), round(r["p95_ms"], 3), round(r["p99_ms"], 3), r["engine_requests"], r.get("pg_requests", 0), r["final_violations"], r["doc_mismatches"], r["records_left"], r.get("fsync_probe_ms", 0)]
             for r in (ext_es + ext_ch) if r.get("exp") == "E17"],
        )
        write_tex("tab-extpg.tex", lines)

    # Table: E16b & E16live -- ClickHouse deletion-row garbage collection.
    gc_rows = load_extra("ch-gc")
    if gc_rows:
        e16b = [r for r in gc_rows if r.get("exp") == "E16b"]
        stage_names = {
            "before_gc": "Before compaction (10M expired rows)",
            "after_gc_steady": "After steady-state compaction (within $T_{\\mathrm{ttl}}$ kept)",
            "after_gc_idle": "After idle compaction (all expired)",
        }
        lines = []
        csvrows = []
        for stg in ["before_gc", "after_gc_steady", "after_gc_idle"]:
            rs = [r for r in e16b if r.get("phase") == stg]
            if not rs:
                continue
            phys_m, _ = mci([r["active_rows"] for r in rs])
            disk_mib, _ = mci([r["bytes_on_disk"] / 2**20 for r in rs])
            scan_m, scan_ci = mci([r["list_median_ms"] for r in rs])
            read_mib, _ = mci([r["read_bytes"] / 2**20 for r in rs])
            cmp_s, cmp_ci = mci([r.get("compact_ms", 0.0) / 1000.0 for r in rs])
            live_m = int(round(mci([r["live_records"] for r in rs])[0]))
            cmp_cell = "--" if stg == "before_gc" else fmt(cmp_s, cmp_ci, d=2)
            csvrows.append([stg, len(rs), int(round(phys_m)), round(disk_mib, 2), round(scan_m, 2), round(scan_ci, 2), round(read_mib, 2), round(cmp_s, 3), live_m])
            lines.append(
                f"{stage_names[stg]} & {int(round(phys_m)):,} & {disk_mib:,.1f} & {fmt(scan_m, scan_ci, d=1)} & "
                f"{read_mib:,.1f} & {cmp_cell} & {live_m} \\\\"
            )
        write_csv("chgc.csv", ["stage", "n", "physical_rows", "disk_mib", "scan_ms_mean", "scan_ms_ci95", "read_mib", "compact_s", "live_records"], csvrows)
        write_tex("tab-chgc.tex", lines)

    # Table: E14b -- Node-1 (manager endpoint) power-off failover under load.
    fo_es = load_extra("es-failover")
    fo_ch = load_extra("ch-failover")
    if fo_es or fo_ch:
        fo_by_e = {"es": fo_es, "ch": fo_ch}
        lines = []
        csvrows = []
        for e in ENGINES:
            src = sorted([r for r in fo_by_e[e] if r.get("exp") == "E14b"], key=lambda r: r["seed"])
            if not src:
                continue
            n = len(src)
            ph = [e14_phases(r) for r in src]
            v, _ = viol_runs(src)
            mm, _ = mism_runs(src)
            fos = sum(r.get("failovers", 0) for r in src)
            lines.append(
                f"{ENAME[e]} & {n} & {sum(r['committed'] for r in src):,} & "
                f"{fmt_tps(*mci([p['before'] for p in ph]))} & "
                f"{max(r['max_ms'] for r in src) / 1000:.1f} & {fos} & {sum(r['errors'] for r in src):,} & "
                f"{v} of {n} & {mm} of {n} & {sum(r['records_left'] for r in src):,} \\\\"
            )
            csvrows.append([
                e, "E14b", n, sum(r["committed"] for r in src),
                round(mci([p["before"] for p in ph])[0], 2),
                round(max(r["max_ms"] for r in src) / 1000, 2),
                sum(r["errors"] for r in src), fos, v, mm, sum(r["records_left"] for r in src),
            ])
        write_csv("e14b.csv", ["engine", "exp", "n", "committed", "before_tps", "longest_s", "errors", "failovers", "viol", "mism", "records_left"], csvrows)
        write_tex("tab-failover.tex", lines)

    # Table: E18 (C1) -- Multi-host partition scale-out (P in {1, 2, 4, 8}, 5 seeds).
    sc_es = load_extra("es-scale")
    sc_ch = load_extra("ch-scale")
    if sc_es or sc_ch:
        sc_by_e = {"es": sc_es, "ch": sc_ch}
        lines = []
        csvrows = []
        for e in ENGINES:
            erows = [r for r in sc_by_e[e] if r.get("exp") == "E18"]
            if not erows:
                continue
            p1_rs = [r for r in erows if r["parts"] == 1]
            base_tps = mci([r["tps"] for r in p1_rs])[0] if p1_rs else None
            for p in [1, 2, 4, 8]:
                rs = [r for r in erows if r["parts"] == p]
                if not rs:
                    continue
                n = len(rs)
                tm, tci = mci([r["tps"] for r in rs])
                pm, pci = mci([r["p95_ms"] for r in rs])
                w_vals = [r["gc_waves"] / r["gc_requests"] for r in rs if r.get("gc_requests")]
                wm = mci(w_vals)[0] if w_vals else 1.0
                rm = mci([rpu(r) for r in rs])[0]
                enodes = int(round(mci([r.get("engine_nodes", 3 * p) for r in rs])[0]))
                cl_cnt = int(round(mci([r["clients"] for r in rs])[0]))
                bad = sum(1 for r in rs if r["final_violations"] > 0 or r["doc_mismatches"] > 0 or r["records_left"] > 0 or r.get("audit_violations", 0) > 0)
                sp = (tm / base_tps) if base_tps else 1.0
                csvrows.append([
                    e, p, enodes, cl_cnt, n,
                    round(tm, 2), round(tci, 2), round(sp, 3),
                    round(pm, 2), round(pci, 2), round(wm, 2), round(rm, 3), bad,
                ])
                lines.append(
                    f"{ENAME[e]} & {p} & {enodes} & {cl_cnt} & {fmt_tps(tm, tci)} & "
                    f"{sp:.2f}$\\times$ & {fmt(pm, pci)} & {wm:.1f} & {bad} of {n} \\\\"
                )
            lines.append("\\midrule")
        if lines and lines[-1] == "\\midrule":
            lines.pop()
        write_csv(
            "scale.csv",
            ["engine", "partitions", "engine_nodes", "clients", "n", "tps_mean", "tps_ci95", "speedup", "p95_mean", "p95_ci95", "waves_per_req", "engine_rpu", "bad_runs"],
            csvrows,
        )
        write_csv(
            "scale_raw.csv",
            ["engine", "seed", "order", "partitions", "manager_hosts", "engine_nodes", "clients", "agents", "committed", "tps", "p50_ms", "p95_ms", "p99_ms", "gc_waves", "gc_requests", "engine_requests", "audits", "audit_violations", "final_violations", "doc_mismatches", "records_left", "fsync_probe_ms"],
            [[r["engine"], r["seed"], r.get("order", 0), r["parts"], r.get("manager_hosts", r["parts"]), r.get("engine_nodes", 3 * r["parts"]), r["clients"], r["agents"], r["committed"], round(r["tps"], 3), round(r["p50_ms"], 3), round(r["p95_ms"], 3), round(r["p99_ms"], 3), r.get("gc_waves", 0), r.get("gc_requests", 0), r["engine_requests"], r.get("audits", 0), r.get("audit_violations", 0), r["final_violations"], r["doc_mismatches"], r["records_left"], r.get("fsync_probe_ms", 0)]
             for r in (sc_es + sc_ch) if r.get("exp") == "E18"],
        )
        write_tex("tab-scale.tex", lines)
        write_tex("tab-weakscale.tex", lines)

    # Table: E19 (C4) -- Shared-cluster manager strong scaling (ENODES in {3, 6}, P in {1, 2, 4, 8}, 5 seeds).
    st_es3 = load_extra("es-strong3")
    st_es6 = load_extra("es-strong6")
    st_ch3 = load_extra("ch-strong3")
    st_ch6 = load_extra("ch-strong6")
    st_all = [r for r in (st_es3 + st_es6 + st_ch3 + st_ch6) if r.get("exp") == "E19"]
    if st_all:
        st_by = {
            ("es", 3): [r for r in st_es3 if r.get("exp") == "E19"],
            ("es", 6): [r for r in st_es6 if r.get("exp") == "E19"],
            ("ch", 3): [r for r in st_ch3 if r.get("exp") == "E19"],
            ("ch", 6): [r for r in st_ch6 if r.get("exp") == "E19"],
        }
        st_lines = []
        comb_lines = []
        st_csv = []
        for e in ENGINES:
            for enodes in [3, 6]:
                erows = st_by.get((e, enodes), [])
                if not erows:
                    continue
                p1_rs = [r for r in erows if r["parts"] == 1]
                base_tps = mci([r["tps"] for r in p1_rs])[0] if p1_rs else None
                for p in [1, 2, 4, 8]:
                    rs = [r for r in erows if r["parts"] == p]
                    if not rs:
                        continue
                    n = len(rs)
                    tm, tci = mci([r["tps"] for r in rs])
                    pm, pci = mci([r["p95_ms"] for r in rs])
                    w_vals = [r["gc_waves"] / r["gc_requests"] for r in rs if r.get("gc_requests")]
                    wm = mci(w_vals)[0] if w_vals else 1.0
                    rm = mci([rpu(r) for r in rs])[0]
                    cl_cnt = int(round(mci([r["clients"] for r in rs])[0]))
                    ecpu_m = mci([r.get("engine_cpu_mean_pct", 0.0) for r in rs])[0]
                    ecpu_mx = mci([r.get("engine_cpu_max_pct", 0.0) for r in rs])[0]
                    mcore_m = mci([r.get("manager_core_mean_pct", 0.0) for r in rs])[0]
                    mhost_m = mci([r.get("manager_host_mean_pct", 0.0) for r in rs])[0]
                    fidle_m = mci([r.get("fsync_probe_ms", 0.0) for r in rs])[0]
                    fload_m = mci([r.get("fsync_load_mean_ms", 0.0) for r in rs])[0]
                    fload_mx = mci([r.get("fsync_load_max_ms", 0.0) for r in rs])[0]
                    bad = sum(1 for r in rs if r["final_violations"] > 0 or r["doc_mismatches"] > 0 or r["records_left"] > 0 or r.get("audit_violations", 0) > 0)
                    sp = (tm / base_tps) if base_tps else 1.0
                    eff = sp / p
                    st_csv.append([
                        e, enodes, p, cl_cnt, n,
                        round(tm, 2), round(tci, 2), round(sp, 3), round(eff, 3),
                        round(pm, 2), round(pci, 2), round(wm, 2), round(rm, 3),
                        round(ecpu_m, 1), round(ecpu_mx, 1),
                        round(mcore_m, 1), round(mhost_m, 1),
                        round(fidle_m, 3), round(fload_m, 3), round(fload_mx, 3), bad,
                    ])
                    row_tex = (
                        f"{ENAME[e]} & {enodes} (shared) & {p} & {cl_cnt} & {fmt_tps(tm, tci)} & "
                        f"{sp:.2f}$\\times$ ({eff:.2f}) & {fmt(pm, pci)} & "
                        f"{ecpu_m:.0f}/{ecpu_mx:.0f}\\% & {mhost_m:.1f}\\% & {fload_m:.2f} & {wm:.1f} & {bad} of {n} \\\\"
                    )
                    st_lines.append(row_tex)
                    comb_lines.append(row_tex)
                st_lines.append("\\midrule")
                comb_lines.append("\\midrule")
            # Append weak-scaling rows for this engine to comb_lines if available
            if sc_es or sc_ch:
                wrows = [r for r in (sc_es if e == "es" else sc_ch) if r.get("exp") == "E18"]
                if wrows:
                    wp1 = [r for r in wrows if r["parts"] == 1]
                    wbase = mci([r["tps"] for r in wp1])[0] if wp1 else None
                    for p in [1, 2, 4, 8]:
                        rs = [r for r in wrows if r["parts"] == p]
                        if not rs:
                            continue
                        n = len(rs)
                        tm, tci = mci([r["tps"] for r in rs])
                        pm, pci = mci([r["p95_ms"] for r in rs])
                        w_vals = [r["gc_waves"] / r["gc_requests"] for r in rs if r.get("gc_requests")]
                        wm = mci(w_vals)[0] if w_vals else 1.0
                        cl_cnt = int(round(mci([r["clients"] for r in rs])[0]))
                        en_w = int(round(mci([r.get("engine_nodes", 3 * p) for r in rs])[0]))
                        bad = sum(1 for r in rs if r["final_violations"] > 0 or r["doc_mismatches"] > 0 or r["records_left"] > 0 or r.get("audit_violations", 0) > 0)
                        sp = (tm / wbase) if wbase else 1.0
                        eff = sp / p
                        comb_lines.append(
                            f"{ENAME[e]} & {en_w} ($3P$ weak) & {p} & {cl_cnt} & {fmt_tps(tm, tci)} & "
                            f"{sp:.2f}$\\times$ ({eff:.2f}) & {fmt(pm, pci)} & "
                            f"-- & -- & -- & {wm:.1f} & {bad} of {n} \\\\"
                        )
                    comb_lines.append("\\midrule")
        if st_lines and st_lines[-1] == "\\midrule":
            st_lines.pop()
        if comb_lines and comb_lines[-1] == "\\midrule":
            comb_lines.pop()
        write_csv(
            "strong.csv",
            ["engine", "engine_nodes", "partitions", "clients", "n", "tps_mean", "tps_ci95", "speedup", "efficiency", "p95_mean", "p95_ci95", "waves_per_req", "engine_rpu", "engine_cpu_mean_pct", "engine_cpu_max_pct", "manager_core_mean_pct", "manager_host_mean_pct", "fsync_idle_ms", "fsync_load_mean_ms", "fsync_load_max_ms", "bad_runs"],
            st_csv,
        )
        write_csv(
            "strong_raw.csv",
            ["engine", "engine_nodes", "seed", "order", "partitions", "manager_hosts", "clients", "agents", "committed", "tps", "p50_ms", "p95_ms", "p99_ms", "gc_waves", "gc_requests", "engine_requests", "engine_cpu_mean_pct", "engine_cpu_max_pct", "engine_node_cpu_pct", "manager_core_mean_pct", "manager_host_mean_pct", "fsync_probe_ms", "fsync_load_mean_ms", "fsync_load_max_ms", "audits", "audit_violations", "final_violations", "doc_mismatches", "records_left"],
            [[r["engine"], r.get("engine_nodes", 3), r["seed"], r.get("order", 0), r["parts"], r.get("manager_hosts", r["parts"]), r["clients"], r["agents"], r["committed"], round(r["tps"], 3), round(r["p50_ms"], 3), round(r["p95_ms"], 3), round(r["p99_ms"], 3), r.get("gc_waves", 0), r.get("gc_requests", 0), r["engine_requests"], r.get("engine_cpu_mean_pct", 0.0), r.get("engine_cpu_max_pct", 0.0), ";".join(str(x) for x in r.get("engine_node_cpu_pct", [])), r.get("manager_core_mean_pct", 0.0), r.get("manager_host_mean_pct", 0.0), r.get("fsync_probe_ms", 0.0), r.get("fsync_load_mean_ms", 0.0), r.get("fsync_load_max_ms", 0.0), r.get("audits", 0), r.get("audit_violations", 0), r["final_violations"], r["doc_mismatches"], r["records_left"]]
             for r in st_all],
        )
        write_tex("tab-strong.tex", st_lines)
        write_tex("tab-scale-combined.tex", comb_lines)
        write_tex("tab-scale.tex", comb_lines)

    # Summary CSVs for C4 M2 (client VM CPU/network at P=4,8) and M3 (6-node engine wait diagnostics at P=1,8).
    m2_files = ["es-m2-p48-3", "es-m2-p4-6", "es-m3-diag6", "ch-m2-p48-3", "ch-m2-p4-6", "ch-m3-diag6"]
    m2_rows = []
    for fn in m2_files:
        for r in load_extra(fn):
            if r.get("parts") in (4, 8):
                m2_rows.append([
                    r["engine"], r.get("engine_nodes", 3), r["parts"], r["clients"],
                    round(r["tps"], 2),
                    r.get("client_cpu_mean_pct", 0.0), r.get("client_cpu_max_core_pct", 0.0),
                    r.get("client_rx_mbps", 0.0), r.get("client_tx_mbps", 0.0), r.get("client_net_mbps", 0.0),
                ])
    if m2_rows:
        m2_rows.sort(key=lambda x: (0 if x[0] == "es" else 1, x[1], x[2]))
        write_csv(
            "c4_client_m2.csv",
            ["engine", "engine_nodes", "partitions", "clients", "tps", "client_cpu_mean_pct", "client_cpu_max_core_pct", "client_rx_mbps", "client_tx_mbps", "client_net_mbps"],
            m2_rows,
        )

    m3_rows = []
    for fn in ["es-m3-diag6", "ch-m3-diag6"]:
        for r in load_extra(fn):
            ph = r.get("phase_ms", {})
            w3 = ph.get("record_create", 0.0) + ph.get("doc_write", 0.0) + ph.get("record_delete", 0.0)
            es_m3 = r.get("es_m3", {})
            ch_m3 = r.get("ch_m3", {})
            tp_w = es_m3.get("thread_pool", {}).get("write", {})
            tp_g = es_m3.get("thread_pool", {}).get("get", {})
            tp_s = es_m3.get("thread_pool", {}).get("search", {})
            rej_tot = tp_w.get("rejected", 0) + tp_g.get("rejected", 0) + tp_s.get("rejected", 0)
            sh_copies = es_m3.get("data_shard_copies", 0) + es_m3.get("meta_shard_copies", 0)
            zk_s = ch_m3.get("events_cluster_sum", {}).get("ZooKeeperWaitMicroseconds", 0) / 1e6
            m3_rows.append([
                r["engine"], r.get("engine_nodes", 6), r["parts"], r["clients"],
                round(r["tps"], 2), round(r["p95_ms"], 2),
                r.get("engine_cpu_mean_pct", 0.0), r.get("engine_cpu_max_pct", 0.0),
                round(ph.get("lock_acquire", 0.0), 2), round(ph.get("before_image", 0.0), 2), round(w3, 2),
                tp_w.get("completed", ""), tp_w.get("active_mean_per_node", ""), tp_w.get("active_max_per_node", ""),
                tp_w.get("queue_max_per_node", ""), tp_g.get("queue_max_per_node", ""),
                rej_tot if es_m3 else "", sh_copies if es_m3 else "",
                round(zk_s, 2) if ch_m3 else "",
                ch_m3.get("insert_all_mean_ms", ""), ch_m3.get("insert_all_p95_ms", ""),
                ch_m3.get("select_final_all_mean_ms", ""),
                ch_m3.get("active_parts_meta_max_per_replica", ""), ch_m3.get("active_parts_data_max_per_replica", ""),
                ch_m3.get("active_merges_max_per_replica", ""),
            ])
    if m3_rows:
        write_csv(
            "c4_engine_m3.csv",
            ["engine", "engine_nodes", "partitions", "clients", "tps", "p95_ms", "engine_cpu_mean_pct", "engine_cpu_max_pct", "lock_ms", "read_ms", "write_three_rounds_ms", "es_write_completed", "es_write_active_mean", "es_write_active_max", "es_write_queue_max", "es_get_queue_max", "es_rejected_total", "es_active_shard_copies", "ch_zk_wait_s", "ch_insert_mean_ms", "ch_insert_p95_ms", "ch_select_final_mean_ms", "ch_meta_parts_max", "ch_data_parts_max", "ch_active_merges_max"],
            m3_rows,
        )

    # Table: B3cg (C3) -- Client-coordinated 9-point crash fault injection on Elasticsearch.
    cg_b3 = load_extra("es-cg-b3")
    if cg_b3:
        cg_pts = [
            "read:done", "prepare:partial", "prepare:done",
            "status:committed", "rollfwd:partial", "rollfwd:done",
            "abort:status", "abort:partial", "abort:cleaned",
        ]
        lines = []
        csvrows = []
        for pt in cg_pts:
            x = [r for r in cg_b3 if r["point"] == pt]
            if not x:
                continue
            ok = sum(1 for r in x if r["ok"])
            inc = sum(r["incomplete_before_recovery"] for r in x)
            pend_left = sum(r["meta_left"] for r in x)
            st_mean, _ = mci([r.get("status_docs_left", 0) for r in x])
            mx = max(r["recover_ms"] for r in x)
            ack = sum(r.get("acked_commits", 0) for r in x)
            unk = sum(r.get("unknown_outcome", 0) for r in x)
            app = sum(r.get("unknown_applied", 0) for r in x)
            mk = sum(r.get("marker_partial", 0) + r.get("marker_lost_commit", 0) + r.get("marker_abort_seen", 0) for r in x)
            csvrows.append([pt, len(x), ok, inc, pend_left, round(st_mean, 1), round(mx, 2), ack, unk, app, mk])
            lines.append(
                f"\\texttt{{{pt}}} & {ok} of {len(x)} & {inc:,} & {ack:,} & "
                f"{unk} ({app}) & {mk} & {pend_left} & {st_mean:,.0f} & {mx:,.0f} \\\\"
            )
        write_csv(
            "cgb3.csv",
            ["point", "reps", "ok", "incomplete_before_sweep", "pending_left_after_sweep", "status_docs_mean", "max_recover_ms", "acked_commits", "unknown_outcome", "unknown_applied", "marker_failures"],
            csvrows,
        )
        write_csv(
            "cgb3_raw.csv",
            ["point", "after", "seed", "ok", "pre_sweep_invariant_ok", "invariant_ok", "reconcile_ok", "liveness_ok", "incomplete_before_recovery", "pending_left", "status_docs_left", "recover_ms", "acked_commits", "recovered_commits", "recovered_aborts", "unknown_outcome", "unknown_applied", "marker_partial", "marker_lost_commit", "marker_abort_seen"],
            [[r["point"], r["after"], r["seed"], r["ok"], r.get("pre_sweep_invariant_ok", True), r["invariant_ok"], r["reconcile_ok"], r["liveness_ok"], r["incomplete_before_recovery"], r["meta_left"], r.get("status_docs_left", 0), round(r["recover_ms"], 3), r.get("acked_commits", 0), r.get("recovered_commits", 0), r.get("recovered_aborts", 0), r.get("unknown_outcome", 0), r.get("unknown_applied", 0), r.get("marker_partial", 0), r.get("marker_lost_commit", 0), r.get("marker_abort_seen", 0)]
             for r in cg_b3],
        )
        write_tex("tab-cgb3.tex", lines)

    # Summary: B5 -- Elasticsearch 8.17.0 verification.
    es8_rows = load_extra("es8")
    es8_b3 = load_extra("es8-b3")
    if es8_rows or es8_b3:
        csvrows = []
        for exp_name in ["E1_es8", "E6_es8"]:
            for sys_name in ["pcdl", "rawgc"]:
                for c in [1, 16, 32]:
                    rs = [r for r in es8_rows if r.get("exp") == exp_name and r["system"] == sys_name and r["clients"] == c]
                    if not rs:
                        continue
                    tm, tci = mci([r["tps"] for r in rs])
                    pm, pci = mci([r["p95_ms"] for r in rs])
                    bad = sum(1 for r in rs if r["final_violations"] > 0 or r["doc_mismatches"] > 0 or r["records_left"] > 0)
                    fenced = sum(r.get("fenced_late_writes", 0) for r in rs)
                    csvrows.append([exp_name, sys_name, c, len(rs), round(tm, 2), round(tci, 2), round(pm, 2), round(pci, 2), fenced, bad])
        if es8_b3:
            b3_ok = sum(1 for r in es8_b3 if r["ok"])
            b3_mk = sum(r.get("marker_partial", 0) + r.get("marker_lost_commit", 0) + r.get("marker_abort_seen", 0) for r in es8_b3)
            csvrows.append(["B3_es8", "pcdl", 8, len(es8_b3), 0.0, 0.0, max(r["recover_ms"] for r in es8_b3), 0.0, 0, len(es8_b3) - b3_ok + b3_mk])
        write_csv("es8.csv", ["exp", "system", "clients", "n", "tps_mean", "tps_ci95", "p95_mean", "p95_ci95", "fenced_writes", "bad_runs"], csvrows)
        write_csv(
            "es8_raw.csv",
            ["exp", "system", "seed", "clients", "committed", "aborted", "tps", "p95_ms", "final_violations", "doc_mismatches", "records_left", "fsync_probe_ms"],
            [[r.get("exp", ""), r["system"], r["seed"], r["clients"], r["committed"], r["aborted"], round(r["tps"], 3), round(r["p95_ms"], 3), r["final_violations"], r["doc_mismatches"], r["records_left"], r.get("fsync_probe_ms", 0)]
             for r in es8_rows],
        )

    write_plots()
    print("wrote summary/*.csv and generated/tab-*.tex", file=sys.stderr)


def write_plots():
    """Per-series CSV files for the paper's pgfplots figures, cut from the
    summaries above, so the figures read the same numbers as the tables."""
    def rd(name):
        with open(os.path.join(HERE, "summary", name), encoding="utf-8") as f:
            return list(csv.DictReader(f))

    def out(name, header, rows):
        with open(os.path.join(HERE, "generated", name), "w", encoding="utf-8", newline="") as f:
            w = csv.writer(f)
            w.writerow(header)
            w.writerows(rows)

    e1 = rd("e1.csv")
    for e in ENGINES:
        for s_ in ["pcdl", "pcdlnogc", "cg", "serial", "rawgc"]:
            rows = sorted([(int(r["clients"]), float(r["tps_mean"]), float(r["tps_ci95"])) for r in e1
                           if r["engine"] == e and r["system"] == s_], key=lambda x: x[0])
            if rows:
                out(f"plot-e1-{e}-{s_}.csv", ["clients", "tps", "ci"], rows)
    e8 = rd("e8.csv")
    for e in ENGINES:
        rows = sorted([(int(r["system"][len("pcdlf"):]), float(r["tps_mean"]), float(r["tps_ci95"]), float(r["requests_per_unit"]))
                       for r in e8 if r["engine"] == e and r["system"].startswith("pcdlf")], key=lambda x: x[0])
        out(f"plot-e8-{e}.csv", ["f", "tps", "ci", "rpu"], rows)
    e13 = rd("e13.csv")
    for s_ in ["pcdl", "cggc", "rawgc"]:
        out(f"plot-e13-{s_}.csv", ["minute", "tps"],
            [(float(r["t_s"]) / 60, float(r["tps_interval"])) for r in e13 if r["system"] == s_ and r["seed"] == "1"])
    e10 = rd("e10.csv")
    for e in ENGINES:
        for w_ in ["1", "16", "64"]:
            rows = sorted([(int(r["records"]), float(r["recover_ms"]) / 1000, float(r["ci95"]) / 1000) for r in e10
                           if r["engine"] == e and r["workers"] == w_ and int(r["records"]) > 0], key=lambda x: x[0])
            out(f"plot-e10-{e}-w{w_}.csv", ["records", "s", "ci"], rows)


if __name__ == "__main__":
    main()
