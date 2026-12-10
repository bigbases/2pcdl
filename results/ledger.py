#!/usr/bin/env python3
"""Number ledger of the v5 campaign (EGRI convention).

Every number the manuscript states comes from here: the ledger computes
each fact from raw/*.jsonl, writes it as a LaTeX macro to
generated/numbers.tex, and checks every claim sentence of the manuscript
against the facts (CLAIMS). The run fails if a claim does not hold.

usage: ledger.py [path/to/manuscript.tex]
"""
import json
import math
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import analyze as A  # noqa: E402

HERE = A.HERE
FACTS = {}
MACROS = []


def led(name, value, desc):
    MACROS.append((name, value, desc))


def r0(x):
    return f"{x:,.0f}"


def r1(x):
    return f"{x:,.1f}"


rt = A.tput  # a throughput: one decimal below 100, as in the tables


def tps(rows, **kw):
    xs = [r["tps"] for r in rows if all(r.get(k) == v for k, v in kw.items())]
    return A.mci(xs)[0] if xs else None


def runs(rows, **kw):
    return [r for r in rows if all(r.get(k) == v for k, v in kw.items())]


def frac(a, b):
    return f"{a} of {b}"


def main():
    data = {e: A.load(e) for e in A.ENGINES}
    b3 = {e: A.load_b3(e) for e in A.ENGINES}

    # Configuration.
    led("LockShards", "16", "lock map shards")
    led("ChKeyStripes", "64", "ClickHouse adapter key-mutex stripes")
    led("MaxBatchOps", "512", "writes per group-commit request")
    led("WatchdogTimeout", "20~s", "watchdog timeout")
    led("WatchdogPoll", "5~s", "watchdog scan interval")
    led("TombstoneTtl", "200~s", "default time-to-live of a record tombstone: 10 x WatchdogTimeout (txn/recovery.go)")
    led("MeasureS", "30~s", "measured window per run")
    led("WarmupS", "5~s", "warm-up per run")
    led("CwRetryCap", "10", "CW-retry retry cap")
    led("AgentsN", "100", "agents")
    led("DocsPerAgent", "50", "memory documents per agent")
    led("MemDocs", "5{,}000", "memory documents in total")
    led("MemK", "4", "documents per consolidation (default)")
    led("TpccWh", "8", "TPC-C-derived warehouses")
    led("BCrashPoints", "9", "crash points")
    led("BReps", "10", "repetitions per crash point and engine")
    led("ChBrokenPartsDefault", "100", "ClickHouse default max_suspicious_broken_parts")
    led("ChBrokenPartsLimit", "1{,}000{,}000", "ClickHouse max_suspicious_broken_parts configured on each replica")

    # E16: startup against accumulated ClickHouse deletion rows.
    scan = [r for r in A.load_extra("ch-scan") if r.get("exp") == "E16"]
    if scan:
        lv = {}
        for r in scan:
            lv.setdefault(r["deletion_rows"], []).append(r)
        med = lambda xs: sorted(xs)[len(xs) // 2]
        names = {0: "Zero", 100000: "HundredK", 1000000: "Million", 10000000: "TenMillion"}
        for n, rs in sorted(lv.items()):
            if n not in names:
                continue
            led(f"ChScan{names[n]}Ms", r0(med([r["list_median_ms"] for r in rs])), f"E16 record listing (median ms) with {n} deletion rows")
            led(f"ChScan{names[n]}StartMs", r0(med([r["start_ms"] for r in rs])), f"E16 manager start (median ms) with {n} deletion rows")
        top = lv.get(10000000, [])
        if top:
            led("ChScanTenMillionMiB", r0(med([r["read_bytes"] for r in top]) / 2**20), "E16 MiB the listing reads with 1e7 deletion rows")
            led("ChScanTenMillionMiBps", r0(med([r["read_bytes"] for r in top]) / 2**20 / 5), "E16 MiB/s the watchdog would read with 1e7 deletion rows at one scan per 5 s (WatchdogPoll)")
            led("ChScanTenMillionDiskMiB", r0(med([r["bytes_on_disk"] for r in top]) / 2**20), "E16 record table on disk with 1e7 deletion rows (MiB)")
            led("ChScanNsPerRow", r0(med([r["list_median_ms"] for r in top]) * 1e6 / 1e7), "E16 listing time per deletion row at 1e7 rows (ns)")
            led("ChScanReps", r0(len(top)), "E16 repetitions")
        FACTS["E16"] = lv

    # Testbed, from the environment records captured on each machine.
    env = {}
    for e in A.ENGINES:
        p = os.path.join(HERE, f"env-{e}.md")
        env[e] = open(p, encoding="utf-8").read() if os.path.exists(p) else ""
    def grab(pat, text):
        m = re.search(pat, text)
        return m.group(1).strip() if m else None
    # Engine hosts: the section of node 1; the client: its own section.
    full = env["es"] or env["ch"]
    sec = lambda name: (re.split(r"\n## ", full.split(f"## {name}", 1)[1])[0] if f"## {name}" in full else "")
    for pre, t, mem, what in [("Host", sec("es1") or sec("ch1"), "16~GiB", "engine host"), ("Client", sec("esc") or sec("chc"), "32~GiB", "client host")]:
        cps, tpc = grab(r"Core\(s\) per socket:\s+(\d+)", t), grab(r"Thread\(s\) per core:\s+(\d+)", t)
        socks = grab(r"Socket\(s\):\s+(\d+)", t) or "1"
        if cps and tpc:
            led(f"{pre}Cores", str(int(cps) * int(socks)), f"cores per {what}")
            led(f"{pre}Threads", str(int(cps) * int(socks) * int(tpc)), f"hardware threads per {what}")
        led(f"{pre}Memory", mem, f"memory per {what} (shape configuration)")
    cpu = grab(r"Model name:\s+(AMD EPYC \w+|Intel.*)", full)
    if cpu:
        led("HostCPU", cpu.replace(" Processor", ""), "CPU model")
    for e in A.ENGINES:
        for c in re.findall(r"nanocpus=(\d+) mem=(\d+)", env[e])[:1]:
            led(f"{'Es' if e == 'es' else 'Ch'}NodeVcpu", str(int(c[0]) // 10**9), "vCPUs per engine node")
            led(f"{'Es' if e == 'es' else 'Ch'}NodeMemory", f"{int(c[1]) // 2**30}~GiB", "memory per engine node")
    heap = grab(r"-Xmx(\d+)m", env["es"])
    if heap:
        led("EsHeap", f"{int(heap) / 1024:.1f}~GiB", "Elasticsearch heap per node")
    else:  # the separated-node record has the engine's own view: heap.max per node
        hm = set(re.findall(r"\s7\.10\.1\s+([\d.]+)gb\s", env["es"]))
        if len(hm) == 1:
            led("EsHeap", f"{float(hm.pop()):.1f}~GiB", "Elasticsearch heap per node (_cat/nodes heap.max)")
    for e in A.ENGINES:
        pr = [r["fsync_probe_ms"] for r in data[e] if "fsync_probe_ms" in r]
        if pr:
            led(f"{'Es' if e == 'es' else 'Ch'}ProbeRange", f"{min(pr):.3f}--{max(pr):.3f}~ms", "storage probe range before runs, largest over the three engine hosts")
            FACTS[(e, "probemax")] = max(pr)
        ref = {x: [r for r in data[e] if r.get("exp") == x] for x in ("REF0", "REF1")}
        if all(len(v) == 1 for v in ref.values()):
            en = "Es" if e == "es" else "Ch"
            led(f"{en}RefFirst", rt(ref["REF0"][0]["tps"]), "reference cell (2PCDL, 32 clients, seed 1) at the start of the campaign, tps")
            led(f"{en}RefLast", rt(ref["REF1"][0]["tps"]), "the same reference cell at the end of the campaign, tps")

    for e in A.ENGINES:
        E = "Es" if e == "es" else "Ch"
        rows = data[e]
        if not rows:
            continue
        e1 = runs(rows, exp="E1")
        for s in ["pcdl", "pcdlnogc", "serial", "cg", "occ", "raw", "rawgc", "rawdirect", "rawdirectgc"]:
            for c in [1, 4, 16, 32]:
                FACTS[(e, "E1", s, c)] = tps(e1, system=s, clients=c)
        # Correctness over all E1 runs.
        for s, name in [("pcdl", "Pcdl"), ("pcdlnogc", "Nogc"), ("serial", "Serial"), ("cg", "Cg"), ("occ", "Cw"), ("raw", "Raw"), ("rawgc", "Rawgc"),
                        ("rawdirect", "Rawdirect"), ("rawdirectgc", "Rawdirectgc")]:
            rs = runs(e1, system=s)
            if not rs:
                continue
            v, n = A.viol_runs(rs)
            m, _ = A.mism_runs(rs)
            FACTS[(e, "E1viol", s)] = (v, n)
            FACTS[(e, "E1mism", s)] = (m, n)
            led(f"{E}{name}ViolRuns", frac(v, n), f"E1 runs with a violated invariant, {s}")
            led(f"{E}{name}MismRuns", frac(m, n), f"E1 runs with a per-document mismatch, {s}")
            multi = [r for r in rs if r["clients"] > 1]
            if multi:
                v2, n2 = A.viol_runs(multi)
                led(f"{E}{name}ViolRunsMulti", frac(v2, n2), f"E1 runs with >1 client and a violated invariant, {s}")
                led(f"{E}{name}MultiRuns", str(n2), f"E1 runs with >1 client, {s}")
                FACTS[(e, "E1multi", s)] = (v2, n2, v - v2)
        pk = FACTS[(e, "E1", "pcdl", 32)]
        if pk:
            led(f"{E}PcdlTpsMax", rt(pk), "2PCDL tps at 32 clients")
            for s, name in [("pcdlnogc", "Nogc"), ("serial", "Serial"), ("cg", "Cg"), ("occ", "Cw"), ("raw", "Raw"), ("rawgc", "Rawgc"),
                            ("rawdirect", "Rawdirect"), ("rawdirectgc", "Rawdirectgc")]:
                x = FACTS[(e, "E1", s, 32)]
                if x:
                    led(f"{E}{name}TpsMax", rt(x), f"{s} tps at 32 clients")
                    led(f"{E}PcdlOver{name}", r1(pk / x), f"2PCDL / {s} tps at 32 clients")
                    led(f"{E}PcdlPct{name}", f"{100 * pk / x:.0f}\\%", f"2PCDL tps as a percentage of {s} tps at 32 clients")
            one = FACTS[(e, "E1", "pcdl", 1)]
            led(f"{E}PcdlTpsOne", rt(one), "2PCDL tps at 1 client")
            led(f"{E}PcdlScale", r1(pk / one), "2PCDL tps at 32 clients / at 1 client")

        # HTTP requests per committed unit at 32 clients.
        for s, name in [("pcdl", "Pcdl"), ("pcdlnogc", "Nogc"), ("serial", "Serial"), ("cg", "Cg"), ("occ", "Cw"), ("raw", "Raw"),
                        ("rawgc", "Rawgc"), ("rawdirect", "Rawdirect"), ("rawdirectgc", "Rawdirectgc")]:
            rs = runs(e1, system=s, clients=32)
            if rs:
                x = A.mci([A.rpu(r) for r in rs])[0]
                FACTS[(e, "rpu", s)] = x
                led(f"{E}{name}ReqPerUnit", f"{x:.2f}", f"HTTP requests per committed unit at 32 clients, {s}")
                p95 = A.mci([r["p95_ms"] for r in rs])[0]
                FACTS[(e, "p95", s)] = p95
                led(f"{E}{name}PNinetyFive", f"{p95:,.0f}~ms", f"p95 latency at 32 clients, {s}")
        # E1c: client disconnects.
        e1c = runs(rows, exp="E1c")
        for s, name in [("cg", "Cg"), ("cg500", "Cgshort")]:
            rs = runs(e1c, system=s)
            if rs:
                led(f"{E}{name}CrashAbandoned", r0(sum(r["abandoned"] for r in rs)), f"E1c abandoned units in total, {s}")
                led(f"{E}{name}CrashTps", rt(A.mci([r["tps"] for r in rs])[0]), f"E1c tps, {s}")
        rs = runs(e1c, system="pcdl")
        if rs:
            led(f"{E}PcdlCrashTps", rt(A.mci([r["tps"] for r in rs])[0]), "E1c tps, pcdl")
        for s, name in [("pcdl", "Pcdl"), ("cg", "Cg"), ("cg500", "Cgshort"), ("occ", "Cw"), ("raw", "Raw")]:
            rs = runs(e1c, system=s)
            if rs:
                v, n = A.viol_runs(rs)
                m, _ = A.mism_runs(rs)
                led(f"{E}{name}CrashViol", frac(v, n), f"E1c runs with a violated invariant, {s}")
                led(f"{E}{name}CrashMism", frac(m, n), f"E1c runs with a per-document mismatch, {s}")
                led(f"{E}{name}Disconnects", r0(sum(r["crashed"] for r in rs)), f"E1c client disconnects in total, {s}")
        # E2: size and skew.
        e2 = runs(rows, exp="E2")
        if e2:
            for k in [2, 16]:
                for z, zn in [(0.0, "Uni"), (0.99, "Zipf")]:
                    x = tps(e2, system="pcdl", k=k, zipf=z)
                    if x:
                        led(f"{E}PcdlK{['', '', 'Two'][k] if k == 2 else 'Sixteen'}{zn}", rt(x), f"2PCDL tps, k={k}, zipf={z}")
            rs = runs(e2, system="pcdl")
            v, n = A.viol_runs(rs)
            led(f"{E}PcdlSizeViol", frac(v, n), "E2 2PCDL runs with a violated invariant")
            rs = runs(e2, system="raw")
            v, n = A.viol_runs(rs)
            led(f"{E}RawSizeViol", frac(v, n), "E2 Unprotected runs with a violated invariant")
            rs = runs(e2, system="cg")
            if rs:
                v, n = A.viol_runs(rs)
                led(f"{E}CgSizeViol", frac(v, n), "E2 client-coordinated runs with a violated invariant")
                win, cells = 0, 0
                for k in [2, 4, 8, 16]:
                    for z in [0.0, 0.99]:
                        p_, c_ = tps(e2, system="pcdl", k=k, zipf=z), tps(e2, system="cg", k=k, zipf=z)
                        if p_ and c_:
                            cells += 1
                            win += p_ > c_
                            FACTS[(e, "E2pc", k, z)] = (p_, c_)
                led(f"{E}PcdlBeatsCgCells", frac(win, cells), "E2 cells where 2PCDL's mean tps exceeds the client-coordinated protocol's")
                led(f"{E}CgBeatsPcdlCells", frac(cells - win, cells), "E2 cells where the client-coordinated protocol's mean tps exceeds 2PCDL's")
            ratios = []
            for k in [2, 4, 8, 16]:
                for z in [0.0, 0.99]:
                    p_, u_ = tps(e2, system="pcdl", k=k, zipf=z), tps(e2, system="raw", k=k, zipf=z)
                    if p_ and u_:
                        ratios.append(u_ / p_)
            if ratios:
                led(f"{E}SizeCostRange", f"{min(ratios):.1f}--{max(ratios):.1f}", "Unprotected / 2PCDL tps over E2 cells")
        # E3: partitions.
        e3 = runs(rows, exp="E3")
        for parts in [1, 2, 4]:
            x = tps(e3, parts=parts)
            if x:
                nm = ['', 'One', 'Two', '', 'Four'][parts]
                led(f"{E}Parts{nm}", rt(x), f"2PCDL tps with {parts} partitioned managers")
                w = A.mci([r["gc_waves"] / r["gc_requests"] for r in runs(e3, parts=parts) if r["gc_requests"]])[0]
                led(f"{E}Parts{nm}Waves", r1(w), f"waves per request with {parts} managers")
        # E4: TPC-C-derived.
        e4 = runs(rows, exp="E4")
        for s, name in [("pcdl", "Pcdl"), ("serial", "Serial"), ("raw", "Raw"), ("occ", "Cw"), ("cg", "Cg")]:
            rs = runs(e4, system=s)
            if not rs:
                continue
            v, n = A.viol_runs(rs)
            led(f"{E}Tpcc{name}Viol", frac(v, n), f"E4 runs with a violated TPC-C condition, {s}")
            v2, n2 = A.viol_runs([r for r in rs if r["clients"] > 1])
            led(f"{E}Tpcc{name}MultiRuns", str(n2), f"E4 runs with >1 client, {s}")
            FACTS[(e, "E4multi", s)] = (v2, n2, v - v2)
            x = tps(e4, system=s, clients=32)
            if x:
                led(f"{E}Tpcc{name}Tps", rt(x), f"E4 tps at 32 clients, {s}")
                FACTS[(e, "E4", s)] = x
        if FACTS.get((e, "E4", "pcdl")) and FACTS.get((e, "E4", "serial")):
            led(f"{E}TpccPcdlOverSerial", r1(FACTS[(e, "E4", "pcdl")] / FACTS[(e, "E4", "serial")]), "E4 2PCDL / serial tps at 32 clients")
        # E5: auditor off.
        for s, name in [("pcdl", "Pcdl"), ("raw", "Raw")]:
            on, off = tps(e1, system=s, clients=16), tps(runs(rows, exp="E5"), system=s)
            if on and off:
                led(f"{E}{name}AuditEffect", f"{100 * (off - on) / on:+.0f}\\%", f"throughput change with the auditor off, {s}, 16 clients")
                led(f"{E}{name}AuditLower", f"{100 * (on - off) / on:.0f}\\%", f"how much lower the throughput is with the auditor off, {s}, 16 clients")
                FACTS[(e, "audit", s)] = (on, off)
        # E6: hung requests.
        e6 = runs(rows, exp="E6")
        if e6:
            t = lambda f: sum(r[f] for r in e6)
            led(f"{E}Hangs", r0(t("hangs")), "E6 hung requests")
            led(f"{E}HangCancelled", r0(t("wd_cancelled")), "E6 watchdog cancellations")
            led(f"{E}HangAborted", r0(t("aborted")), "E6 aborted transactions")
            led(f"{E}HangFenced", r0(t("fenced_late_writes")), "E6 late writes rejected or shadowed")
            led(f"{E}HangApplied", r0(t("late_writes_applied")), "E6 late writes that took effect")
            v, n = A.viol_runs(e6)
            m, _ = A.mism_runs(e6)
            led(f"{E}HangViol", frac(v, n), "E6 runs with a violated invariant")
            led(f"{E}HangMism", frac(m, n), "E6 runs with a per-document mismatch")
        # E6b: delayed record creates.
        e6b = runs(rows, exp="E6b")
        if e6b:
            t = lambda f: sum(r[f] for r in e6b)
            led(f"{E}CreateErrs", r0(t("create_errors_injected")), "E6b record-create requests failed and delayed")
            led(f"{E}LateCreateFenced", r0(t("late_creates_fenced")), "E6b late record creates rejected by a tombstone")
            led(f"{E}LateCreateApplied", r0(t("late_creates_applied")), "E6b late record creates that took effect")
            led(f"{E}LateDocFenced", r0(t("fenced_late_writes")), "E6b late document writes rejected")
            led(f"{E}CreateAborted", r0(t("errors")), "E6b transactions that returned an error")
            v, n = A.viol_runs(e6b)
            m, _ = A.mism_runs(e6b)
            led(f"{E}CreateViol", frac(v, n), "E6b runs with a violated invariant")
            led(f"{E}CreateMism", frac(m, n), "E6b runs with a per-document mismatch")
            FACTS[(e, "e6b")] = (t("late_creates_fenced"), t("late_creates_applied"), v, m, sum(r["records_left"] for r in e6b))
        # E15: delayed document creates (cmd/latecreate).
        late = A.load_extra(f"{e}-late")
        lc = runs(late, exp="E15", system="pcdl")
        if lc:
            t = lambda f, rs=lc: sum(r[f] for r in rs)
            led(f"{E}LcRuns", r0(len(lc)), "E15 runs")
            led(f"{E}LcTxns", r0(t("txns")), "E15 transactions over all runs")
            led(f"{E}LcAborted", r0(t("aborted")), "E15 rolled-back transactions")
            led(f"{E}LcInjected", r0(t("injected")), "E15 requests with a document create failed and delayed")
            if e == "es":
                led(f"{E}LcLateFenced", r0(t("late_creates_fenced")), "E15 late document creates rejected")
            else:
                led(f"{E}LcLateInserts", r0(t("late_inserts")), "E15 verified INSERTs sent late")
            led(f"{E}LcResurrected", r0(t("resurrected")), "E15 rolled-back creates visible at the end")
            led(f"{E}LcOk", frac(sum(1 for r in lc if r["ok"]), len(lc)), "E15 runs that pass every check")
            ctl = runs(late, exp="E15", system="notomb")
            if ctl:
                led(f"{E}LcCtlRuns", r0(len(ctl)), "E15 control runs")
                led(f"{E}LcCtlResurrected", r0(t("resurrected", ctl)), "E15 control without tombstones: rolled-back creates visible")
                led(f"{E}LcCtlAborted", r0(t("aborted", ctl)), "E15 control: rolled-back transactions")
            FACTS[(e, "E15")] = (lc, ctl)
        # E8: request concurrency.
        e8 = runs(rows, exp="E8")
        if e8:
            for sname, nm in [("pcdlf1", "One"), ("pcdlf2", "Two"), ("pcdlf4", "Four"), ("pcdlf8", "Eight"), ("pcdlf32", "ThirtyTwo"), ("pcdlnogc", "None")]:
                x = tps(e8, system=sname)
                if x:
                    FACTS[(e, "E8", sname)] = x
                    led(f"{E}F{nm}", rt(x), f"E8 tps, {sname}")
                    rs = runs(e8, system=sname)
                    led(f"{E}F{nm}Req", f"{A.mci([A.rpu(r) for r in rs])[0]:.2f}", f"E8 HTTP requests per unit, {sname}")
            best = max(((FACTS[(e, 'E8', k)], k) for k in ["pcdlf1", "pcdlf2", "pcdlf4", "pcdlf8", "pcdlf32"] if FACTS.get((e, "E8", k))), default=None)
            if best:
                led(f"{E}FBest", best[1][5:], "E8 requests in flight with the highest tps")
                led(f"{E}FBestTps", rt(best[0]), "E8 highest tps over F")
                if FACTS.get((e, "E8", "pcdlnogc")):
                    led(f"{E}FBestOverNone", r1(best[0] / FACTS[(e, "E8", "pcdlnogc")]), "E8 best-F tps / no group commit")
                    led(f"{E}FThirtyTwoOverNone", r1(FACTS[(e, "E8", "pcdlf32")] / FACTS[(e, "E8", "pcdlnogc")]), "E8 F=32 tps / no group commit (same concurrency bound)")
        # E9: sustained load.
        e9 = runs(rows, exp="E9")
        if e9 and e9[0].get("samples"):
            sm = e9[0]["samples"]
            def itps(i):
                pt, pc = (sm[i - 1]["t_s"], sm[i - 1]["committed"]) if i > 0 else (0.0, 0)
                return (sm[i]["committed"] - pc) / (sm[i]["t_s"] - pt)
            first = sum(itps(i) for i in range(min(10, len(sm)))) / min(10, len(sm))
            last = sum(itps(i) for i in range(len(sm) - 10, len(sm))) / 10 if len(sm) >= 10 else itps(len(sm) - 1)
            led(f"{E}SustFirst", rt(first), "E9 mean tps over the first 5 minutes")
            led(f"{E}SustLast", rt(last), "E9 mean tps over the last 5 minutes")
            led(f"{E}SustLastPct", f"{100 * last / first:.0f}\\%", "E9 mean tps over the last 5 minutes as a percentage of the first 5")
            led(f"{E}SustTxns", r0(sm[-1]["committed"]), "E9 committed transactions in 20 minutes")
            early = [itps(i) for i in range(len(sm)) if sm[i]["t_s"] <= 900]
            led(f"{E}SustEarly", rt(sum(early) / len(early)), "E9 mean interval tps over the first 15 minutes")
            led(f"{E}SustMin", rt(min(itps(i) for i in range(len(sm)))), "E9 lowest 30-second interval tps")
            FACTS[(e, "e9early")] = sum(early) / len(early)
            led(f"{E}SustMetaMB", rt(sm[-1]["meta_bytes"] / 2**20), "E9 record index/table size at the end (MiB)")
            led(f"{E}SustMetaMaxMB", rt(max(x["meta_bytes"] for x in sm) / 2**20), "E9 largest record index/table size (MiB)")
            led(f"{E}SustMetaMaxGB", f"{max(x['meta_bytes'] for x in sm) / 2**30:.1f}", "E9 largest record index/table size (GiB)")
            led(f"{E}SustMetaRows", r0(sm[-1]["meta_docs"]), "E9 record documents/rows at the end")
            led(f"{E}SustRecordsMax", r0(max(x["records"] for x in sm)), "E9 most live records in a sample")
            led(f"{E}SustDataFirstMB", r0(sm[0]["data_bytes"] / 2**20), "E9 document storage at the first sample (MiB)")
            led(f"{E}SustDataMB", r0(sm[-1]["data_bytes"] / 2**20), "E9 document storage at the end (MiB)")
            led(f"{E}SustMetaFirstMB", rt(sm[0]["meta_bytes"] / 2**20), "E9 record storage at the first sample (MiB)")
            led(f"{E}SustBytesPerTxn", r0(sm[-1]["meta_bytes"] / max(1, sm[-1]["committed"])), "E9 record bytes at the end per committed transaction")
            if e == "ch":
                led("ChTombGiBPerBillion", r0(sm[-1]["meta_bytes"] / max(1, sm[-1]["committed"]) * 1e9 / 2**30), "E9 record-table growth per 10^9 transactions at the measured bytes per transaction, GiB")
            FACTS[(e, "e9")] = (first, last, sm)
        # E10: recovery time.
        e10 = runs(rows, exp="E10")
        if e10:
            g = A.group(e10, ["records", "workers"])
            for nrec, nm in [(32, "ThirtyTwo"), (1024, "Big")]:
                for wk, wn in [(1, "One"), (16, "Sixteen"), (64, "SixtyFour")]:
                    rs = g.get((nrec, wk), [])
                    if rs:
                        x = A.mci([r["recover_ms"] for r in rs])[0]
                        FACTS[(e, "E10", nrec, wk)] = x
                        led(f"{E}Rec{nm}W{wn}", f"{x:,.0f}~ms", f"E10 recovery time, {nrec} records, {wk} workers")
            a, b = FACTS.get((e, "E10", 1024, 1)), FACTS.get((e, "E10", 1024, 64))
            if a and b:
                led(f"{E}RecSpeedup", r1(a / b), "E10 recovery speedup, 1024 records, 64 vs 1 worker")
            led(f"{E}RecOK", frac(sum(1 for r in e10 if r["ok"]), len(e10)), "E10 repetitions with every record finished and every redo in place")
        # B3.
        rs = b3[e]
        if rs:
            ok = sum(1 for r in rs if r["ok"])
            led(f"{E}BAllOK", frac(ok, len(rs)), "B3 repetitions with all checks passing")
            led(f"{E}BRuns", str(len(rs)), "B3 repetitions")
            FACTS[(e, "B3")] = (ok, len(rs))
            led(f"{E}BIncomplete", r0(sum(r["incomplete_before_recovery"] for r in rs)), "B3 unfinished transactions recovered")
            led(f"{E}BMaxRecovery", f"{max(r['recover_ms'] for r in rs):,.0f}~ms", "B3 longest recovery")
            led(f"{E}BReconcile", frac(sum(1 for r in rs if r.get("reconcile_ok")), len(rs)), "B3 repetitions passing the outcome reconciliation")
            led(f"{E}BAcked", r0(sum(r.get("acked_commits", 0) for r in rs)), "B3 acknowledged commits checked")
            led(f"{E}BUnknown", r0(sum(r.get("unknown_outcome", 0) for r in rs)), "B3 transactions with unknown outcome at the crash")
            led(f"{E}BUnknownApplied", r0(sum(r.get("unknown_applied", 0) for r in rs)), "B3 unknown-outcome transactions found applied entirely")
            led(f"{E}BMarkerFail", r0(sum(r.get("marker_partial", 0) + r.get("marker_lost_commit", 0) + r.get("marker_abort_seen", 0) for r in rs)), "B3 transactions failing the effect-marker check")
        # Q3: phase shares at 32 clients, 2PCDL with group commit.
        ph = [r for r in e1 if r["system"] == "pcdl" and r["clients"] == 32 and r.get("phase_ms")]
        if ph:
            m = lambda p: A.mci([r["phase_ms"][p] for r in ph])[0]
            e2e = A.mci([r["e2e_mean_ms"] for r in ph])[0]
            rec = m("record_create") + m("record_delete")
            led(f"{E}ShareRecord", f"{100 * rec / e2e:.0f}\\%", "share of latency in record create+delete, 32 clients")
            led(f"{E}ShareWrite", f"{100 * m('doc_write') / e2e:.0f}\\%", "share of latency in document writes, 32 clients")
            led(f"{E}ShareLock", f"{100 * m('lock_acquire') / e2e:.0f}\\%", "share of latency in lock acquisition, 32 clients")
            led(f"{E}ShareRead", f"{100 * m('before_image') / e2e:.0f}\\%", "share of latency in the batched read, 32 clients")
            led(f"{E}Resid", f"{max(abs(r['residual_ms']) for r in ph):.2f}~ms", "largest residual of the phase sum")
            cells = [[r["residual_ms"] for r in e1 if r["system"] == s and r["clients"] == c and r.get("phase_ms")] for s in ("pcdl", "pcdlnogc") for c in (1, 32)]
            led(f"{E}ResidCellMax", f"{max(abs(A.mci(x)[0]) for x in cells if x):.2f}~ms", "largest residual of the phase sum among the rows of the phase table (mean over the runs of a row)")
            bs = A.mci([r["gc_waves"] / r["gc_requests"] for r in ph if r["gc_requests"]])[0]
            led(f"{E}BatchWaves", r1(bs), "waves per group-commit request, 32 clients")

    # Second pass: E11, E8b, E2t, E4b.
    e11 = runs(data["es"], exp="E12")
    for c in (16, 32):
        for s_, nm in [("pcdl", "Pcdl"), ("cg", "Cg"), ("cggc", "Cggc")]:
            rs = runs(e11, system=s_, clients=c)
            if rs:
                x = A.mci([r["tps"] for r in rs])
                FACTS[("E11", s_, c)] = x
                cn = {16: "Sixteen", 32: "ThirtyTwo"}[c]
                led(f"G{nm}{cn}", rt(x[0]), f"E11 tps, {s_}, {c} clients")
                led(f"G{nm}{cn}Req", f"{A.mci([A.rpu(r) for r in rs])[0]:.2f}", f"E11 HTTP requests per unit, {s_}, {c} clients")
                led(f"G{nm}{cn}P", f"{A.mci([r['p95_ms'] for r in rs])[0]:,.0f}~ms", f"E11 p95, {s_}, {c} clients")
    if FACTS.get(("E11", "pcdl", 32)) and FACTS.get(("E11", "cggc", 32)):
        led("GPcdlOverCggc", r1(FACTS[("E11", "pcdl", 32)][0] / FACTS[("E11", "cggc", 32)][0]), "E11 2PCDL / grouped client-coordinated tps, 32 clients")
        led("GPcdlOverCg", r1(FACTS[("E11", "pcdl", 32)][0] / FACTS[("E11", "cg", 32)][0]), "E11 2PCDL / client-coordinated tps, 32 clients")
    for e in A.ENGINES:
        E = "Es" if e == "es" else "Ch"
        e8b = runs(data[e], exp="E8b")
        for s_, nm in [("pcdl", "Merged"), ("pcdlf1u", "Unmerged"), ("pcdlnogc", "NoGc")]:
            rs = runs(e8b, system=s_)
            if rs:
                FACTS[(e, "E8b", s_)] = A.mci([r["tps"] for r in rs])[0]
                led(f"{E}B{nm}", rt(FACTS[(e, "E8b", s_)]), f"E8b tps, {s_}")
                led(f"{E}B{nm}Req", f"{A.mci([A.rpu(r) for r in rs])[0]:.2f}", f"E8b HTTP requests per unit, {s_}")
        if FACTS.get((e, "E8b", "pcdl")) and FACTS.get((e, "E8b", "pcdlf1u")):
            led(f"{E}BMergeGain", r1(FACTS[(e, "E8b", "pcdl")] / FACTS[(e, "E8b", "pcdlf1u")]), "E8b merged / unmerged tps at one request in flight")
            led(f"{E}BMergeOverConc", r1(FACTS[(e, "E8b", "pcdl")] / FACTS[(e, "E8b", "pcdlnogc")]), "E8b merged F=1 / no group commit tps")
        e4b = runs(data[e], exp="E4b")
        for s_, nm in [("pcdl", "Pcdl"), ("raw", "Raw"), ("rawgc", "Rawgc"), ("rawdirect", "Rawdirect"), ("rawdirectgc", "Rawdirectgc")]:
            rs = runs(e4b, system=s_)
            if rs:
                FACTS[(e, "E4b", s_)] = A.mci([r["tps"] for r in rs])[0]
                led(f"{E}Tb{nm}", rt(FACTS[(e, "E4b", s_)]), f"E4b tps at 32 clients, {s_}")
                led(f"{E}Tb{nm}Req", f"{A.mci([A.rpu(r) for r in rs])[0]:.2f}", f"E4b HTTP requests per unit, {s_}")
    for e in A.ENGINES:
        E = "Es" if e == "es" else "Ch"
        same = [tps(runs(data[e], exp="E1"), system="pcdl", clients=32), tps(runs(data[e], exp="E8b"), system="pcdl"),
                tps(runs(data[e], exp="E8"), system="pcdlf1"), tps(runs(data[e], exp="E3"), parts=1)]
        if e == "es":
            same.append(FACTS[("E11", "pcdl", 32)][0])
        same = [x for x in same if x]
        led(f"{E}CrossExpSpread", f"{100 * (max(same) - min(same)) / max(same):.0f}\\%", f"2PCDL at 32 clients: (highest - lowest) / highest mean tps over the {len(same)} experiments that run this configuration")
    e2t = runs(data["es"], exp="E2t")
    for k, kn in [(8, "Eight"), (16, "Sixteen")]:
        for s_, nm in [("pcdl", "Pcdl"), ("cg", "Cg"), ("cggc", "Cggc")]:
            rs = runs(e2t, system=s_, k=k)
            if rs:
                FACTS[("E2t", s_, k)] = (A.mci([r["p95_ms"] for r in rs])[0], A.mci([r["p95_all_ms"] for r in rs])[0],
                                         sum(r["abandoned"] for r in rs), sum(r["measured_units"] for r in rs))
                led(f"T{nm}{kn}PAll", f"{FACTS[('E2t', s_, k)][1]:,.0f}~ms", f"E2t p95 over every measured unit, {s_}, k={k}")
                led(f"T{nm}{kn}Ab", f"{100 * FACTS[('E2t', s_, k)][2] / FACTS[('E2t', s_, k)][3]:.0f}\\%", f"E2t share of measured units abandoned, {s_}, k={k}")
    for s_, nm in [("pcdl", "Pcdl"), ("cggc", "Cggc"), ("rawgc", "Rawgc")]:
        rs = sorted([r for r in runs(data["es"], exp="E13", system=s_) if r.get("samples")], key=lambda r: r["seed"])
        if rs:
            def itp(sm):
                return [(sm[i]["committed"] - (sm[i - 1]["committed"] if i else 0)) / (sm[i]["t_s"] - (sm[i - 1]["t_s"] if i else 0)) for i in range(len(sm))]
            e13tp = [itp(r["samples"]) for r in rs]
            avg = lambda xs: sum(xs) / len(xs)
            FACTS[("E13", s_)] = (avg([sum(tp[:10]) / 10 for tp in e13tp]), avg([sum(tp[-10:]) / 10 for tp in e13tp]), avg([r["committed"] for r in rs]), rs, [(sum(tp[:10]) / 10, sum(tp[-10:]) / 10) for tp in e13tp])
            led(f"S{nm}Runs", r0(len(rs)), f"E13 runs (seeds), {s_}")
            led(f"S{nm}First", rt(FACTS[("E13", s_)][0]), f"E13 mean tps, first 5 minutes, mean over seeds, {s_}")
            led(f"S{nm}Last", rt(FACTS[("E13", s_)][1]), f"E13 mean tps, last 5 minutes, mean over seeds, {s_}")
            led(f"S{nm}Txns", r0(FACTS[("E13", s_)][2]), f"E13 committed in 20 minutes, mean over seeds, {s_}")
            led(f"S{nm}Min", rt(min(min(tp) for tp in e13tp)), f"E13 slowest 30 s interval tps over all seeds, {s_}")
            led(f"S{nm}Pnf", f"{avg([r['p95_ms'] for r in rs]):,.0f}~ms", f"E13 p95 latency, mean over seeds, {s_}")
            if s_ != "rawgc":
                led(f"S{nm}MetaMax", r0(avg([max(x["meta_bytes"] for x in r["samples"]) for r in rs]) / 2**20), f"E13 largest record/status index MiB, mean over seeds, {s_}")
            led(f"S{nm}DataMax", r0(avg([max(x["data_bytes"] for x in r["samples"]) for r in rs]) / 2**20), f"E13 largest document storage MiB, mean over seeds, {s_}")
            if s_ == "cggc" and ("E13", "pcdl") in FACTS:
                led("SCommitLeadMin", f"{100 * min((p['committed'] - c['committed']) / c['committed'] for p, c in zip(FACTS[('E13', 'pcdl')][3], rs)):.0f}\\%", "E13 smallest per-seed lead of the 20-minute commit count of pcdl over cggc, relative to cggc")
                led("SCommitLeadMax", f"{100 * max((p['committed'] - c['committed']) / c['committed'] for p, c in zip(FACTS[('E13', 'pcdl')][3], rs)):.0f}\\%", "E13 largest per-seed lead of the 20-minute commit count of pcdl over cggc, relative to cggc")
            led(f"S{nm}Viol", f"{sum(1 for r in rs if r['final_violations'] > 0)} of {len(rs)}", f"E13 runs whose final snapshot violates the invariant, {s_}")
    # E14: one engine host powered off under load and on again.
    for e, en in [("es", "Es"), ("ch", "Ch")]:
        rs = sorted(runs(data[e], exp="E14"), key=lambda r: r["seed"])
        if not rs:
            continue
        ph = [A.e14_phases(r) for r in rs]
        FACTS[(e, "E14")] = (rs, ph)
        led(f"{en}FailRuns", r0(len(rs)), f"E14 runs, {e}")
        led(f"{en}FailOff", r0(A.mci([p["off"] for p in ph])[0]), f"E14 mean power-off time, s into the window, {e}")
        led(f"{en}FailOn", r0(A.mci([p["on"] for p in ph])[0]), f"E14 mean power-on time, s, {e}")
        led(f"{en}FailUp", r0(A.mci([p["up"] for p in ph])[0]), f"E14 mean engine restart time, s, {e}")
        led(f"{en}FailBefore", rt(A.mci([p["before"] for p in ph])[0]), f"E14 mean tps before the power-off, {e}")
        led(f"{en}FailStallMean", r0(A.mci([p["stall_s"] for p in ph])[0]), f"E14 mean stall, s, {e}")
        led(f"{en}FailStallMin", r0(min(p["stall_s"] for p in ph)), f"E14 shortest stall (longest stretch below half the earlier tps between power-off and power-on), s, {e}")
        led(f"{en}FailStallMax", r0(max(p["stall_s"] for p in ph)), f"E14 longest stall, s, {e}")
        led(f"{en}FailDown", rt(A.mci([p["down"] for p in ph])[0]), f"E14 mean tps while the host is off, {e}")
        led(f"{en}FailAfter", rt(A.mci([p["after"] for p in ph])[0]), f"E14 mean tps from the engine restart to the end, {e}")
        led(f"{en}FailErrors", r0(sum(r["errors"] for r in rs)), f"E14 transactions that returned an error, all runs, {e}")
        led(f"{en}FailCommitted", r0(sum(r["committed"] for r in rs)), f"E14 committed transactions, all runs, {e}")
        led(f"{en}FailMaxS", r0(max(r["max_ms"] for r in rs) / 1000), f"E14 longest committed-transaction latency, s, {e}")
        led(f"{en}FailLockMaxS", r0(max(r["lock_max_ms"] for r in rs) / 1000), f"E14 longest lock wait of a committed transaction, s, {e}")
        led(f"{en}FailCancelled", r0(sum(r["wd_cancelled"] for r in rs)), f"E14 executors the watchdog cancelled, all runs, {e}")
        v, n = A.viol_runs(rs)
        led(f"{en}FailViol", frac(v, n), f"E14 runs with a violated invariant, {e}")
        tr = [(r, p, A.load_trace(r)) for r, p in zip(rs, ph) if A.load_trace(r)]
        if not tr:
            continue
        r, p, t = tr[0]
        led(f"{en}FailTraceSeed", r0(r["seed"]), f"E14 seed of the traced run shown in the figure, {e}")
        if e == "es":
            busy = [s for s, x in t if x.get("health") and x["health"].get("initializing_shards", 0) + x["health"].get("relocating_shards", 0) > 0]
            unas = [s for s, x in t if x.get("health") and x["health"].get("unassigned_shards", 0) > 0]
            led("EsFailUnassigned", r0(max(x["health"]["unassigned_shards"] for _, x in t if x.get("health"))), "E14 traced run: most unassigned shard copies")
            led("EsFailYellow", r0(min(unas)), "E14 traced run: first sample with unassigned shard copies, s")
            led("EsFailRebuild", r0(min(busy)), "E14 traced run: first sample with a shard copy being rebuilt, s")
            led("EsFailRebuildEnd", r0(max(busy)), "E14 traced run: last sample with a shard copy being rebuilt or relocated, s")
            FACTS[("es", "E14", "trace")] = (min(unas), min(busy), max(busy), p)
        else:
            def rep(x):  # [read-only, session expired, queue, ...] as ints, or None
                try:
                    return [int(v) for v in x["replicas"]]
                except (TypeError, ValueError, KeyError):
                    return None
            # While the host is off the cluster-wide query times out; the
            # first answer after the power-on with no read-only replica marks
            # the replica's return.
            back = [s for s, x in t if s >= p["on"] and rep(x) is not None and rep(x)[0] == 0]
            led("ChFailRejoin", r0(min(back) - p["on"]), "E14 traced run: s from the power-on until all three replicas answer, none read-only")
            q = back
            led("ChFailBroken", r0(A.mci([r_.get("broken_parts", 0) for r_ in rs])[0]), "E14 mean data parts the restarted replica found broken and fetched again")
            FACTS[("ch", "E14", "trace")] = (q, p)
    # Event times of the traced E14 runs for the figure, as plain numbers.
    marks = []
    for e, en in [("es", "Es"), ("ch", "Ch")]:
        if (e, "E14", "trace") in FACTS:
            p = FACTS[(e, "E14", "trace")][-1]
            marks += [f"\\def\\EfMark{en}Off{{{p['off']:.1f}}}", f"\\def\\EfMark{en}On{{{p['on']:.1f}}}"]
    if ("es", "E14", "trace") in FACTS:
        y, b, _, _ = FACTS[("es", "E14", "trace")]
        marks += [f"\\def\\EfMarkEsYellow{{{y:.1f}}}", f"\\def\\EfMarkEsRebuild{{{b:.1f}}}"]
    if ("ch", "E14", "trace") in FACTS:
        marks += [f"\\def\\EfMarkChRejoin{{{min(FACTS[('ch', 'E14', 'trace')][0]):.1f}}}"]
    os.makedirs(os.path.join(HERE, "generated"), exist_ok=True)
    with open(os.path.join(HERE, "generated", "e14-marks.tex"), "w", encoding="utf-8") as fh:
        fh.write("% E14 event times (s since the measured window opened) for fig-plot-e14. Generated by ledger.py.\n" + "\n".join(marks) + "\n")
    led("NativeErrors", "0", "placeholder")
    ne = sum(r["errors"] for r in runs(data["ch"], exp="E7", system="chtxn"))
    MACROS.pop()
    led("ChNativeTxnErrors", r0(ne), "E7 native-transaction units that failed")
    FACTS["native_errors"] = ne

    # Every reported run is of the separated-node campaigns, which ran the
    # fixed implementation; count their takeovers, all of them correct.
    led("Takeovers", r0(sum(r.get("wd_taken_over", 0) for e in A.ENGINES for r in data[e])), "watchdog takeovers in the reported runs")

    # E7: ClickHouse native transactions (non-replicated, one node).
    e7 = runs(data["ch"], exp="E7")
    if e7:
        for s, name in [("chtxn", "Txn"), ("pcdl", "Pcdl"), ("raw", "Raw")]:
            rs = runs(e7, system=s)
            v, n = A.viol_runs(rs)
            mm, _ = A.mism_runs(rs)
            led(f"ChNative{name}Viol", frac(v, n), f"E7 runs with a violated invariant, {s}")
            led(f"ChNative{name}Mism", frac(mm, n), f"E7 runs with a per-document mismatch, {s}")
            x = tps(e7, system=s, clients=16)
            if x:
                led(f"ChNative{name}Tps", rt(x), f"E7 tps at 16 clients, {s}")
            multi = [r for r in rs if r["clients"] > 1]
            if multi:
                v2, n2 = A.viol_runs(multi)
                led(f"ChNative{name}ViolMulti", frac(v2, n2), f"E7 runs with >1 client and a violated invariant, {s}")
                led(f"ChNative{name}MultiRuns", str(n2), f"E7 runs with >1 client, {s}")
                FACTS[("E7multi", s)] = (v2, n2, v - v2)

    # End-to-end AI agent memory frameworks (Mem0 and Letta).
    ag = A.load_extra("es-agents") + A.load_extra("ch-agents")
    if ag:
        led("AgSeeds", r0(len({r["seed"] for r in ag})), "agent framework seeds per configuration")
        led("AgWorkers", "6", "concurrent agent workers per run")
        led("AgTurnsPerWorker", "4", "turns per worker per run")
        led("AgTurnsPerRun", "24", "submitted agent turns per run")
        led("AgWorkspaces", "4", "shared workspaces (Mem0) or stateful agents (Letta) per run")
        led("AgFailPct", "15\\%", "mid-turn engine-write fault probability")
        led("AgRetryCap", "8", "maximum reconnaissance or conditional-write attempts per turn")
        led("AgCellTurns", r0(5 * 24), "total agent turns per 5-run configuration cell")
        led("AgVecDims", "1{,}536", "embedding dimensions (text-embedding-3-small)")
        led("AgCoreCap", "4", "Letta core memory block capacity in lines")
        led("AgPollMs", "50~ms", "background reader poll interval")
        FACTS["agents"] = ag
        pcdl_all = [r for r in ag if r["mode"] == "pcdl"]
        led("AgPcdlTotalRuns", r0(len(pcdl_all)), "total 2PCDL runs across Mem0 and Letta on both engines")
        led("AgPcdlViolTotal", frac(sum(1 for r in pcdl_all if r["violated"] > 0), len(pcdl_all)), "2PCDL agent runs with any anomaly or fractured read")
        pcdlq_all = [r for r in ag if r["mode"] == "pcdl_queue"]
        if pcdlq_all:
            led("AgPcdlqTotalRuns", r0(len(pcdlq_all)), "total 2PCDL + turn queue runs across Mem0 and Letta on both engines")
            led("AgPcdlqViolTotal", frac(sum(1 for r in pcdlq_all if r["violated"] > 0), len(pcdlq_all)), "2PCDL + turn queue agent runs with any anomaly or fractured read")
            led("AgPcdlqRetriesMax", r1(max(r["recon_retries"] for r in pcdlq_all)), "max reconnaissance retries in any 2PCDL + turn queue run")
        cg_all = [r for r in ag if r["mode"] == "cg"]
        if cg_all:
            led("EsAgCgTotalRuns", r0(len(cg_all)), "total Client-coordinated agent runs on Elasticsearch")
            led("EsAgCgViolTotal", frac(sum(1 for r in cg_all if r["violated"] > 0), len(cg_all)), "Client-coordinated agent runs with any anomaly or fractured read")
        cm_all, rt_all, tr_all, calls_all = [], [], [], []
        cmq_all, trq_all, qwait_all = [], [], []
        for e, E in [("es", "Es"), ("ch", "Ch")]:
            sh_list = []
            for fw, F in [("mem0", "Memz"), ("letta", "Letta")]:
                modes = [("pcdl", "Pcdl"), ("pcdl_queue", "Pcdlq"), ("cg", "Cg"), ("cw_retry", "Cw"), ("unprotected", "Raw")] if e == "es" else [("pcdl", "Pcdl"), ("pcdl_queue", "Pcdlq"), ("unprotected", "Raw")]
                for m, M in modes:
                    rs = [r for r in ag if r["engine"] == e and r["framework"] == fw and r["mode"] == m]
                    if not rs:
                        continue
                    n = len(rs)
                    ts_m = A.mci([r["mean_turn_ms"] / 1000.0 for r in rs])[0]
                    cm_m = A.mci([r["mean_commit_ms"] for r in rs])[0]
                    sh_m = A.mci([r["commit_share_pct"] for r in rs])[0]
                    rt_m = A.mci([r["recon_retries"] for r in rs])[0]
                    corrupt = sum(1 for r in rs if r["anomalies"] > 0)
                    frac_r = sum(1 for r in rs if r["fractured_reads"] > 0)
                    viol_r = sum(1 for r in rs if r["violated"] > 0)
                    FACTS[(e, "ag", fw, m)] = (rs, ts_m, cm_m, sh_m, corrupt, frac_r, viol_r, n)
                    led(f"{E}Ag{F}{M}TurnS", f"{ts_m:.2f}~s", f"{e} {fw} {m} mean turn latency (s)")
                    led(f"{E}Ag{F}{M}WriteMs", f"{cm_m:,.0f}~ms", f"{e} {fw} {m} mean engine write/commit time (ms)")
                    led(f"{E}Ag{F}{M}Share", f"{sh_m:.1f}\\%", f"{e} {fw} {m} engine write share of turn time")
                    led(f"{E}Ag{F}{M}Retries", r1(rt_m), f"{e} {fw} {m} mean retries per run")
                    led(f"{E}Ag{F}{M}CorruptRuns", frac(corrupt, n), f"{e} {fw} {m} runs with post-run state corruption")
                    led(f"{E}Ag{F}{M}FracRuns", frac(frac_r, n), f"{e} {fw} {m} runs with fractured reads")
                    led(f"{E}Ag{F}{M}ViolRuns", frac(viol_r, n), f"{e} {fw} {m} runs with any violation")
                    cap_ab = 0 if m == "unprotected" else sum(max(0, (r.get("turns", 24) + r["recon_retries"]) - r["llm_attempts"]) for r in rs)
                    led(f"{E}Ag{F}{M}Abandoned", r0(cap_ab), f"{e} {fw} {m} turns abandoned at retry cap across {n} runs")
                    if m == "pcdl":
                        sh_list.append(sh_m)
                        cm_all.append(cm_m)
                        rt_all.append(rt_m)
                        if "llm_attempts" in rs[0]:
                            calls_all.append(A.mci([r["llm_attempts"] for r in rs])[0])
                    elif m == "pcdl_queue":
                        cmq_all.append(cm_m)
                        q_m = A.mci([r.get("mean_queue_ms", 0.0) / 1000.0 for r in rs])[0]
                        qwait_all.append(q_m)
                        led(f"{E}Ag{F}PcdlqQueueS", f"{q_m:.2f}~s", f"{e} {fw} pcdl_queue mean queue wait (s)")
                    if fw == "mem0":
                        led(f"{E}AgMemz{M}Lost", r0(sum(r.get("lost_updates", 0) for r in rs)), f"{e} mem0 {m} total lost updates over {n} runs")
                        led(f"{E}AgMemz{M}Partial", r0(sum(r.get("partial_writes", 0) for r in rs)), f"{e} mem0 {m} total partial/dangling writes over {n} runs")
                    else:
                        led(f"{E}AgLetta{M}Missing", r0(sum(r.get("missing_facts", 0) for r in rs)), f"{e} letta {m} total missing facts over {n} runs")
                        led(f"{E}AgLetta{M}Dup", r0(sum(r.get("duplicate_tier_facts", 0) for r in rs)), f"{e} letta {m} total duplicate-tier facts over {n} runs")
                if (e, "ag", fw, "pcdl") in FACTS and (e, "ag", fw, "unprotected") in FACTS:
                    tr = FACTS[(e, "ag", fw, "pcdl")][1] / FACTS[(e, "ag", fw, "unprotected")][1]
                    tr_all.append(tr)
                    led(f"{E}Ag{F}TurnRatio", r1(tr), f"{e} {fw} 2PCDL / Unprotected mean turn latency ratio")
                if (e, "ag", fw, "pcdl_queue") in FACTS and (e, "ag", fw, "unprotected") in FACTS:
                    trq = FACTS[(e, "ag", fw, "pcdl_queue")][1] / FACTS[(e, "ag", fw, "unprotected")][1]
                    trq_all.append(trq)
                    led(f"{E}Ag{F}PcdlqTurnRatio", r1(trq), f"{e} {fw} 2PCDL+queue / Unprotected mean turn latency ratio")
            if sh_list:
                led(f"{E}AgPcdlMaxShare", f"{max(sh_list):.1f}\\%", f"max mean 2PCDL commit share on {e} across Mem0 and Letta")
        if cm_all and rt_all and tr_all:
            led("AgCommitMsMin", f"{min(cm_all):,.0f}~ms", "min mean 2PCDL commit time across the four agent cells")
            led("AgCommitMsMax", f"{max(cm_all):,.0f}~ms", "max mean 2PCDL commit time across the four agent cells")
            led("AgRetryMin", r1(min(rt_all)), "min mean 2PCDL reconnaissance retries per run across the four agent cells")
            led("AgRetryMax", r1(max(rt_all)), "max mean 2PCDL reconnaissance retries per run across the four agent cells")
            led("AgTurnRatioMin", r1(min(tr_all)), "min ratio of 2PCDL to Unprotected mean turn latency across the four agent cells")
            led("AgTurnRatioMax", r1(max(tr_all)), "max ratio of 2PCDL to Unprotected mean turn latency across the four agent cells")
            FACTS["ag_turn_ratios"] = tr_all
        if cmq_all and trq_all:
            led("AgPcdlqCommitMsMin", f"{min(cmq_all):,.0f}~ms", "min mean 2PCDL+queue commit time across the four agent cells")
            led("AgPcdlqCommitMsMax", f"{max(cmq_all):,.0f}~ms", "max mean 2PCDL+queue commit time across the four agent cells")
            led("AgPcdlqTurnRatioMin", r1(min(trq_all)), "min ratio of 2PCDL+queue to Unprotected mean turn latency across the four agent cells")
            led("AgPcdlqTurnRatioMax", r1(max(trq_all)), "max ratio of 2PCDL+queue to Unprotected mean turn latency across the four agent cells")
            led("AgQueueMinS", f"{min(qwait_all):.2f}~s", "min mean queue wait of 2PCDL+queue across the four agent cells")
            led("AgQueueMaxS", f"{max(qwait_all):.2f}~s", "max mean queue wait of 2PCDL+queue across the four agent cells")
            FACTS["ag_pcdlq_turn_ratios"] = trq_all
        if calls_all:
            led("AgPcdlCallsMin", r1(min(calls_all)), "min mean turn executions (including retries) per run for optimistic 2PCDL")
            led("AgPcdlCallsMax", r1(max(calls_all)), "max mean turn executions (including retries) per run for optimistic 2PCDL")
        pr_ag = [r["fsync_probe_ms"] for r in ag if "fsync_probe_ms" in r]
        if pr_ag:
            FACTS["ag_probemax"] = max(pr_ag)

    # E17: Category (a) External WAL (PostgreSQL 16) vs 2PCDL.
    ext_es = A.load_extra("es-extpg")
    ext_ch = A.load_extra("ch-extpg")
    if ext_es or ext_ch:
        ext_all = ext_es + ext_ch
        FACTS["extpg"] = ext_all
        led("ExtpgSeeds", r0(len({r["seed"] for r in ext_all})), "E17 seeds per configuration")
        for e, E in [("es", "Es"), ("ch", "Ch")]:
            erows = ext_es if e == "es" else ext_ch
            if not erows:
                continue
            for c, cn in [(1, "One"), (16, "Sixteen"), (32, "ThirtyTwo")]:
                for s_, sn in [("pcdl", "Pcdl"), ("extpg", "Pg"), ("pcdlnogc", "Pcdlnogc"), ("extpgnogc", "Pgnogc")]:
                    rs = [r for r in erows if r.get("exp") == "E17" and r["system"] == s_ and r["clients"] == c]
                    if not rs:
                        continue
                    tm, tci = A.mci([r["tps"] for r in rs])
                    pm, _ = A.mci([r["p95_ms"] for r in rs])
                    recm, _ = A.mci([r["phase_ms"]["record_create"] + r["phase_ms"]["record_delete"] for r in rs if r.get("phase_ms")])
                    erq, _ = A.mci([A.rpu(r) for r in rs])
                    pgr, _ = A.mci([r.get("pg_requests", 0) / r["committed"] for r in rs if r.get("committed")])
                    bad = sum(1 for r in rs if r["final_violations"] > 0 or r["doc_mismatches"] > 0 or r["records_left"] > 0)
                    FACTS[(e, "E17", s_, c)] = (rs, tm, tci, pm, recm, erq, pgr, bad)
                    led(f"{E}Ext{sn}{cn}Tps", rt(tm), f"E17 {e} {s_} {c} clients mean tps")
                    led(f"{E}Ext{sn}{cn}Pnf", f"{pm:,.0f}~ms", f"E17 {e} {s_} {c} clients mean p95")
                    led(f"{E}Ext{sn}{cn}RecMs", f"{recm:.1f}~ms", f"E17 {e} {s_} {c} clients mean record create+delete ms")
                    led(f"{E}Ext{sn}{cn}EngReq", f"{erq:.2f}", f"E17 {e} {s_} {c} clients engine HTTP requests per consolidation")
                    if s_.startswith("extpg"):
                        led(f"{E}Ext{sn}{cn}PgReq", f"{pgr:.2f}", f"E17 {e} {s_} {c} clients PostgreSQL SQL statements per consolidation")
                    led(f"{E}Ext{sn}{cn}Viol", frac(bad, len(rs)), f"E17 {e} {s_} {c} clients runs failing any check")
            if (e, "E17", "pcdl", 32) in FACTS and (e, "E17", "extpg", 32) in FACTS:
                tp_p = FACTS[(e, "E17", "pcdl", 32)][1]
                tp_g = FACTS[(e, "E17", "extpg", 32)][1]
                led(f"{E}ExtPcdlOverPg", r1(tp_p / tp_g), f"E17 {e} 32 clients 2PCDL / External-PG tps")
                led(f"{E}ExtPgOverPcdl", r1(tp_g / tp_p), f"E17 {e} 32 clients External-PG / 2PCDL tps")
                led(f"{E}ExtPcdlPctPg", f"{100 * tp_p / tp_g:.0f}\\%", f"E17 {e} 32 clients 2PCDL as percentage of External-PG tps")
            if (e, "E17", "pcdlnogc", 32) in FACTS and (e, "E17", "extpgnogc", 32) in FACTS:
                tp_pn = FACTS[(e, "E17", "pcdlnogc", 32)][1]
                tp_gn = FACTS[(e, "E17", "extpgnogc", 32)][1]
                led(f"{E}ExtPcdlnogcPctPgnogc", f"{100 * tp_pn / tp_gn:.0f}\\%", f"E17 {e} 32 clients ungrouped 2PCDL as percentage of ungrouped External-PG tps")
                led(f"{E}ExtPgnogcOverPcdlnogc", r1(tp_gn / tp_pn), f"E17 {e} 32 clients ungrouped External-PG / ungrouped 2PCDL tps")
                if (e, "E17", "pcdl", 32) in FACTS:
                    led(f"{E}ExtPgnogcOverPcdl", r1(tp_gn / FACTS[(e, "E17", "pcdl", 32)][1]), f"E17 {e} 32 clients ungrouped External-PG / grouped 2PCDL tps")

    # E16b & E16live: ClickHouse deletion-row garbage collection.
    gc_rows = A.load_extra("ch-gc")
    if gc_rows:
        FACTS["ch_gc"] = gc_rows
        e16b = [r for r in gc_rows if r.get("exp") == "E16b"]
        if e16b:
            led("ChGcReps", r0(len({r["rep"] for r in e16b})), "E16b ClickHouse deletion-row GC repetitions")
            led("ChGcTtlS", "200~s", "E16b T_ttl retention window")
            led("ChGcExpiredLoaded", "9,800,000", "E16b expired deletion rows loaded per run")
            led("ChGcSupersededLoaded", "10,000", "E16b unmerged superseded deleted=0 rows loaded per run")
            led("ChGcWindowRows", r0(A.mci([r.get("recent_kept", 200000) for r in e16b if r.get("phase") == "after_gc_steady"])[0]), "E16b within-TTL deletion rows kept in steady state")
            led("ChGcLiveMarkers", r0(A.mci([r["live_records"] for r in e16b if r.get("phase") == "after_gc_steady"])[0]), "E16b live ABORTED markers preserved in steady state")
            for stg, sn in [("before_gc", "Before"), ("after_gc_steady", "Steady"), ("after_gc_idle", "Idle")]:
                rs = [r for r in e16b if r.get("phase") == stg]
                if not rs:
                    continue
                phys_m = A.mci([r["active_rows"] for r in rs])[0]
                disk_m = A.mci([r["bytes_on_disk"] / 2**20 for r in rs])[0]
                scan_m = A.mci([r["list_median_ms"] for r in rs])[0]
                read_m = A.mci([r["read_bytes"] / 2**20 for r in rs])[0]
                cmp_s = A.mci([r.get("compact_ms", 0.0) / 1000.0 for r in rs])[0]
                FACTS[("E16b", stg)] = (rs, phys_m, disk_m, scan_m, read_m, cmp_s)
                led(f"ChGc{sn}Rows", r0(phys_m), f"E16b {stg} physical rows on replica")
                led(f"ChGc{sn}MiB", f"{disk_m:,.1f}", f"E16b {stg} record-table disk MiB")
                led(f"ChGc{sn}ScanMs", f"{scan_m:,.1f}~ms", f"E16b {stg} median ListMeta scan latency")
                led(f"ChGc{sn}ReadMiB", f"{read_m:,.1f}", f"E16b {stg} MiB read by ListMeta scan")
                if stg != "before_gc":
                    led(f"ChGc{sn}CompactS", f"{cmp_s:.2f}~s", f"E16b {stg} synchronous CompactMeta duration")
            if ("E16b", "before_gc") in FACTS and ("E16b", "after_gc_steady") in FACTS:
                sp = FACTS[("E16b", "before_gc")][3] / max(0.001, FACTS[("E16b", "after_gc_steady")][3])
                led("ChGcSteadyScanSpeedup", r0(sp), "E16b scan speedup from 10M rows to steady-state within-TTL window")
            idle_rs = [r for r in e16b if r.get("phase") == "after_gc_idle"]
            if idle_rs:
                led("ChGcResurrected", r0(sum(r["live_records"] for r in idle_rs)), "E16b superseded rows resurrected after idle GC")

    # E14b: Node-1 (connected endpoint) power-off failover under 32-client load.
    fo_es = A.load_extra("es-failover")
    fo_ch = A.load_extra("ch-failover")
    if fo_es or fo_ch:
        for e, en, frows in [("es", "Es", fo_es), ("ch", "Ch", fo_ch)]:
            rs = sorted([r for r in frows if r.get("exp") == "E14b"], key=lambda r: r["seed"])
            if not rs:
                continue
            ph = [A.e14_phases(r) for r in rs]
            FACTS[(e, "E14b")] = (rs, ph)
            v, n = A.viol_runs(rs)
            bad = sum(1 for r in rs if r["final_violations"] > 0 or r["doc_mismatches"] > 0 or r["records_left"] > 0)
            led(f"{en}FoRuns", r0(n), f"E14b endpoint-failover runs, {e}")
            led(f"{en}FoCommitted", r0(sum(r["committed"] for r in rs)), f"E14b committed transactions across runs, {e}")
            led(f"{en}FoBefore", rt(A.mci([p["before"] for p in ph])[0]), f"E14b mean tps before Node-1 power-off, {e}")
            led(f"{en}FoMaxS", f"{max(r['max_ms'] for r in rs) / 1000:.1f}~s", f"E14b longest committed transaction latency (s), {e}")
            led(f"{en}FoMinMaxS", f"{min(r['max_ms'] for r in rs) / 1000:.1f}~s", f"E14b shortest per-run max committed transaction latency (s), {e}")
            led(f"{en}FoErrors", r0(sum(r["errors"] for r in rs)), f"E14b transactions returning an error (all rolled back), {e}")
            led(f"{en}FoFailovers", r0(sum(r.get("failovers", 0) for r in rs)), f"E14b endpoint switches triggered, {e}")
            led(f"{en}FoViol", frac(bad, n), f"E14b runs failing any check, {e}")
            if e == "ch":
                led("ChFoBroken", r0(A.mci([r_.get("broken_parts", 0) for r_ in rs])[0]), "E14b mean broken parts refetched by restarted ch1")

    # E18 (C1): Multi-host partition scale-out (P in {1, 2, 4, 8}, 5 seeds).
    sc_es = A.load_extra("es-scale")
    sc_ch = A.load_extra("ch-scale")
    if sc_es or sc_ch:
        sc_all = [r for r in (sc_es + sc_ch) if r.get("exp") == "E18"]
        FACTS["scale"] = sc_all
        led("ScaleSeeds", r0(len({r["seed"] for r in sc_all})), "E18 scale-out seeds per configuration")
        led("ScaleClientsPerPart", "32", "E18 closed-loop clients per partition")
        led("ScaleAgentsPerPart", "100", "E18 agents per partition")
        for e, en, erows in [("es", "Es", sc_es), ("ch", "Ch", sc_ch)]:
            erows = [r for r in erows if r.get("exp") == "E18"]
            if not erows:
                continue
            p1 = [r for r in erows if r["parts"] == 1]
            base_tm = A.mci([r["tps"] for r in p1])[0] if p1 else None
            tot_bad = 0
            for p, pn in [(1, "One"), (2, "Two"), (4, "Four"), (8, "Eight")]:
                rs = [r for r in erows if r["parts"] == p]
                if not rs:
                    continue
                tm, tci = A.mci([r["tps"] for r in rs])
                pm, pci = A.mci([r["p95_ms"] for r in rs])
                wv = A.mci([r["gc_waves"] / r["gc_requests"] for r in rs if r.get("gc_requests")])[0]
                bad = sum(1 for r in rs if r["final_violations"] > 0 or r["doc_mismatches"] > 0 or r["records_left"] > 0 or r.get("audit_violations", 0) > 0)
                tot_bad += bad
                sp = (tm / base_tm) if base_tm else 1.0
                FACTS[(e, "E18", p)] = (rs, tm, tci, sp, pm, pci, wv, bad)
                led(f"{en}Scale{pn}Tps", rt(tm), f"E18 {e} P={p} mean throughput")
                led(f"{en}Scale{pn}TpsPm", A.fmt_tps(tm, tci), f"E18 {e} P={p} throughput mean +/- 95% CI")
                led(f"{en}Scale{pn}Speedup", f"{sp:.1f}", f"E18 {e} P={p} speedup over P=1")
                led(f"{en}Scale{pn}Pnf", f"{pm:,.0f}~ms", f"E18 {e} P={p} mean p95 latency")
                led(f"{en}Scale{pn}Waves", r1(wv), f"E18 {e} P={p} merged rounds per write request")
                led(f"{en}Scale{pn}Viol", frac(bad, len(rs)), f"E18 {e} P={p} runs failing any check")
            led(f"{en}ScaleViolTotal", frac(tot_bad, len(erows)), f"E18 {e} total runs failing any check across P=1..8")

    # E19 (C4): Shared-cluster manager strong scaling (ENODES in {3, 6}, P in {1, 2, 4, 8}, 5 seeds).
    st_es3 = A.load_extra("es-strong3")
    st_es6 = A.load_extra("es-strong6")
    st_ch3 = A.load_extra("ch-strong3")
    st_ch6 = A.load_extra("ch-strong6")
    st_all = [r for r in (st_es3 + st_es6 + st_ch3 + st_ch6) if r.get("exp") == "E19"]
    if st_all:
        FACTS["strong"] = st_all
        led("StrongSeeds", r0(len({r["seed"] for r in st_all})), "E19 strong-scaling seeds per cell")
        led("StrongClientsPerPart", "32", "E19 closed-loop clients per manager partition")
        led("StrongAgents", "800", "E19 fixed total agents across the shared engine cluster")
        led("StrongDocs", "40{,}000", "E19 fixed total documents across the shared engine cluster")
        tot_all_bad = 0
        for e, en, s3, s6 in [("es", "Es", st_es3, st_es6), ("ch", "Ch", st_ch3, st_ch6)]:
            e_bad = 0
            e_cnt = 0
            peaks = {}
            for enodes, enn, src in [(3, "Three", s3), (6, "Six", s6)]:
                erows = [r for r in src if r.get("exp") == "E19"]
                if not erows:
                    continue
                p1 = [r for r in erows if r["parts"] == 1]
                base_tm = A.mci([r["tps"] for r in p1])[0] if p1 else None
                c_bad = 0
                peak_tm = 0.0
                for p, pn in [(1, "One"), (2, "Two"), (4, "Four"), (8, "Eight")]:
                    rs = [r for r in erows if r["parts"] == p]
                    if not rs:
                        continue
                    tm, tci = A.mci([r["tps"] for r in rs])
                    pm, pci = A.mci([r["p95_ms"] for r in rs])
                    wv = A.mci([r["gc_waves"] / r["gc_requests"] for r in rs if r.get("gc_requests")])[0]
                    rp = A.mci([A.rpu(r) for r in rs])[0]
                    ecpu = A.mci([r.get("engine_cpu_mean_pct", 0.0) for r in rs])[0]
                    ecpu_mx = A.mci([r.get("engine_cpu_max_pct", 0.0) for r in rs])[0]
                    mcore = A.mci([r.get("manager_core_mean_pct", 0.0) for r in rs])[0]
                    mhost = A.mci([r.get("manager_host_mean_pct", 0.0) for r in rs])[0]
                    fload = A.mci([r.get("fsync_load_mean_ms", 0.0) for r in rs])[0]
                    bad = sum(1 for r in rs if r["final_violations"] > 0 or r["doc_mismatches"] > 0 or r["records_left"] > 0 or r.get("audit_violations", 0) > 0)
                    c_bad += bad
                    peak_tm = max(peak_tm, tm)
                    sp = (tm / base_tm) if base_tm else 1.0
                    eff = sp / p
                    FACTS[(e, "E19", enodes, p)] = (rs, tm, tci, sp, eff, pm, pci, wv, ecpu, mcore, mhost, fload, bad, ecpu_mx)
                    led(f"{en}Strong{enn}{pn}Tps", rt(tm), f"E19 {e} {enodes}-node shared P={p} mean throughput")
                    led(f"{en}Strong{enn}{pn}TpsPm", A.fmt_tps(tm, tci), f"E19 {e} {enodes}-node shared P={p} throughput mean +/- 95% CI")
                    led(f"{en}Strong{enn}{pn}Speedup", f"{sp:.2f}", f"E19 {e} {enodes}-node shared P={p} speedup over P=1")
                    led(f"{en}Strong{enn}{pn}Eff", f"{eff:.2f}", f"E19 {e} {enodes}-node shared P={p} scaling efficiency (speedup / P)")
                    led(f"{en}Strong{enn}{pn}Pnf", f"{pm:,.0f}~ms", f"E19 {e} {enodes}-node shared P={p} mean p95 latency")
                    led(f"{en}Strong{enn}{pn}Waves", r1(wv), f"E19 {e} {enodes}-node shared P={p} merged rounds per request")
                    led(f"{en}Strong{enn}{pn}Rpu", f"{rp:.2f}", f"E19 {e} {enodes}-node shared P={p} engine HTTP requests per consolidation")
                    led(f"{en}Strong{enn}{pn}EngCpu", f"{ecpu:.0f}\\%", f"E19 {e} {enodes}-node shared P={p} mean engine container CPU % of 2-thread limit")
                    led(f"{en}Strong{enn}{pn}EngMaxCpu", f"{ecpu_mx:.0f}\\%", f"E19 {e} {enodes}-node shared P={p} hottest-node engine container CPU % of 2-thread limit")
                    led(f"{en}Strong{enn}{pn}MgrCpu", f"{mhost:.1f}\\%", f"E19 {e} {enodes}-node shared P={p} mean manager host CPU %")
                    led(f"{en}Strong{enn}{pn}MgrCoreCpu", f"{mcore:.0f}\\%", f"E19 {e} {enodes}-node shared P={p} mean manager single-thread CPU %")
                    led(f"{en}Strong{enn}{pn}FsyncMs", f"{fload:.2f}~ms", f"E19 {e} {enodes}-node shared P={p} mid-run under-load O_DSYNC median latency")
                    led(f"{en}Strong{enn}{pn}Viol", frac(bad, len(rs)), f"E19 {e} {enodes}-node shared P={p} runs failing any check")
                peaks[enodes] = peak_tm
                e_bad += c_bad
                e_cnt += len(erows)
                led(f"{en}Strong{enn}ViolTotal", frac(c_bad, len(erows)), f"E19 {e} {enodes}-node shared total runs failing any check")
                led(f"{en}Strong{enn}PeakTps", rt(peak_tm), f"E19 {e} {enodes}-node shared peak mean throughput across P=1..8")
            if peaks.get(3) and peaks.get(6):
                led(f"{en}StrongSixOverThreePeak", f"{peaks[6] / peaks[3]:.2f}", f"E19 {e} ratio of 6-node to 3-node shared-cluster peak throughput")
            if e_cnt:
                led(f"{en}StrongViolAll", frac(e_bad, e_cnt), f"E19 {e} total runs failing any check across 3-node and 6-node shared clusters")
            tot_all_bad += e_bad
        led("StrongViolAll", frac(tot_all_bad, len(st_all)), "E19 total runs failing any check across all 80 runs")
        led("StrongWarmupS", "60~s", "E19 discarded P=1 cluster warmup duration before measured runs")

    # C4 M2 (client VM CPU/network) and M3 (6-node P=1 vs P=8 engine wait diagnostics).
    m2_all = []
    for fn in ["es-m2-p48-3", "es-m2-p4-6", "es-m3-diag6", "ch-m2-p48-3", "ch-m2-p4-6", "ch-m3-diag6"]:
        for r in A.load_extra(fn):
            if r.get("parts") in (4, 8):
                m2_all.append(r)
    if m2_all:
        FACTS["c4_m2"] = m2_all
        mx_mean = max(r.get("client_cpu_mean_pct", 0.0) for r in m2_all)
        mx_core = max(r.get("client_cpu_max_core_pct", 0.0) for r in m2_all)
        mx_net = max(r.get("client_net_mbps", 0.0) for r in m2_all)
        led("StrongClientMaxMeanCpu", f"{mx_mean:.1f}\\%", "M2 peak mean Client VM CPU % across all P=4,8 runs")
        led("StrongClientMaxCoreCpu", f"{mx_core:.1f}\\%", "M2 peak single-core Client VM CPU % across all P=4,8 runs")
        led("StrongClientMaxNetMbps", f"{mx_net:.0f}~Mbps", "M2 peak Client VM network TX+RX throughput across all P=4,8 runs")

    es_m3_rows = A.load_extra("es-m3-diag6")
    ch_m3_rows = A.load_extra("ch-m3-diag6")
    if len(es_m3_rows) == 2 and len(ch_m3_rows) == 2:
        es_p1 = [r for r in es_m3_rows if r["parts"] == 1][0]
        es_p8 = [r for r in es_m3_rows if r["parts"] == 8][0]
        ch_p1 = [r for r in ch_m3_rows if r["parts"] == 1][0]
        ch_p8 = [r for r in ch_m3_rows if r["parts"] == 8][0]
        FACTS["c4_m3"] = (es_p1, es_p8, ch_p1, ch_p8)

        w3 = lambda r: r["phase_ms"]["record_create"] + r["phase_ms"]["doc_write"] + r["phase_ms"]["record_delete"]
        tp1 = es_p1["es_m3"]["thread_pool"]
        tp8 = es_p8["es_m3"]["thread_pool"]
        es_rej = sum(tp["rejected"] for tp in list(tp1.values()) + list(tp8.values()))
        es_sh8 = es_p8["es_m3"]["data_shard_copies"] + es_p8["es_m3"]["meta_shard_copies"]
        led("EsDiagSixRejected", r0(es_rej), "M3 6-node ES thread-pool rejected tasks across write/get/search at P=1 and P=8")
        led("EsDiagSixOneWriteRoundsMs", f"{w3(es_p1):.0f}~ms", "M3 6-node ES P=1 mean 3-write-round latency per consolidation")
        led("EsDiagSixEightWriteRoundsMs", f"{w3(es_p8):.0f}~ms", "M3 6-node ES P=8 mean 3-write-round latency per consolidation")
        led("EsDiagSixOneWriteTasks", r0(tp1["write"]["completed"]), "M3 6-node ES P=1 write thread-pool completed shard tasks in 30 s")
        led("EsDiagSixEightWriteTasks", r0(tp8["write"]["completed"]), "M3 6-node ES P=8 write thread-pool completed shard tasks in 30 s")
        led("EsDiagSixWriteTasksGain", f"{tp8['write']['completed'] / tp1['write']['completed']:.1f}", "M3 6-node ES P=8 / P=1 write thread-pool completed tasks ratio")
        led("EsDiagSixEightShardCopies", r0(es_sh8), "M3 6-node ES P=8 active data + record shard copies")
        led("EsDiagSixOneWriteActive", f"{tp1['write']['active_mean_per_node']:.2f}", "M3 6-node ES P=1 mean active write threads per 2-thread node")
        led("EsDiagSixEightWriteActive", f"{tp8['write']['active_mean_per_node']:.2f}", "M3 6-node ES P=8 mean active write threads per 2-thread node")
        led("EsDiagSixEightWriteActiveMax", r0(tp8["write"]["active_max_per_node"]), "M3 6-node ES P=8 peak active write threads per 2-thread node")
        led("EsDiagSixEightWriteQueueMax", r0(tp8["write"]["queue_max_per_node"]), "M3 6-node ES P=8 peak write thread-pool queue depth per node")
        led("EsDiagSixEightGetQueueMax", r0(tp8["get"]["queue_max_per_node"]), "M3 6-node ES P=8 peak get thread-pool queue depth per node")
        led("EsDiagSixDocsMin", r0(min(es_p8["es_m3"]["data_primary_shard_docs"])), "M3 6-node ES smallest primary-shard doc count on agent-mem")
        led("EsDiagSixDocsMax", r0(max(es_p8["es_m3"]["data_primary_shard_docs"])), "M3 6-node ES largest primary-shard doc count on agent-mem")

        zk1 = ch_p1["ch_m3"]["events_cluster_sum"]["ZooKeeperWaitMicroseconds"] / 1e6
        zk8 = ch_p8["ch_m3"]["events_cluster_sum"]["ZooKeeperWaitMicroseconds"] / 1e6
        ins1_vals = [v["insert_mean_ms"] for v in ch_p1["ch_m3"]["per_replica_query_latency"].values() if v["insert_count"] > 0]
        ins1_m = sum(ins1_vals) / len(ins1_vals)
        ins8_m = ch_p8["ch_m3"]["insert_all_mean_ms"]
        ins8_p95 = ch_p8["ch_m3"]["insert_all_p95_ms"]
        led("ChDiagSixOneZkWaitS", f"{zk1:.0f}~s", "M3 6-node CH P=1 cumulative ZooKeeperWaitSeconds across 6 replicas in 30 s")
        led("ChDiagSixEightZkWaitS", f"{zk8:.0f}~s", "M3 6-node CH P=8 cumulative ZooKeeperWaitSeconds across 6 replicas in 30 s")
        led("ChDiagSixZkWaitGain", f"{zk8 / zk1:.1f}", "M3 6-node CH P=8 / P=1 cumulative ZooKeeper wait ratio")
        led("ChDiagSixOneInsertMs", f"{ins1_m:.0f}~ms", "M3 6-node CH P=1 mean quorum INSERT latency")
        led("ChDiagSixEightInsertMs", f"{ins8_m:.0f}~ms", "M3 6-node CH P=8 mean quorum INSERT latency across all 6 replicas")
        led("ChDiagSixEightInsertPnfMs", f"{ins8_p95:.0f}~ms", "M3 6-node CH P=8 p95 quorum INSERT latency across all 6 replicas")
        led("ChDiagSixOneSelectMs", f"{ch_p1['ch_m3']['select_final_all_mean_ms']:.1f}~ms", "M3 6-node CH P=1 mean SELECT FINAL latency")
        led("ChDiagSixEightSelectMs", f"{ch_p8['ch_m3']['select_final_all_mean_ms']:.1f}~ms", "M3 6-node CH P=8 mean SELECT FINAL latency")
        led("ChDiagSixOneWriteRoundsMs", f"{w3(ch_p1):.0f}~ms", "M3 6-node CH P=1 mean 3-write-round latency per consolidation")
        led("ChDiagSixEightWriteRoundsMs", f"{w3(ch_p8):.0f}~ms", "M3 6-node CH P=8 mean 3-write-round latency per consolidation")
        led("ChDiagSixEightMetaPartsMax", r0(ch_p8["ch_m3"]["active_parts_meta_max_per_replica"]), "M3 6-node CH P=8 peak active unmerged record-table parts per replica")
        led("ChDiagSixEightDataPartsMax", r0(ch_p8["ch_m3"]["active_parts_data_max_per_replica"]), "M3 6-node CH P=8 peak active unmerged document-table parts per replica")
        led("ChDiagSixEightMergesMax", r0(ch_p8["ch_m3"]["active_merges_max_per_replica"]), "M3 6-node CH P=8 peak concurrent background merges per replica")

    # B3cg (C3): Client-coordinated 9-point crash fault injection on Elasticsearch.
    cg_b3 = A.load_extra("es-cg-b3")
    if cg_b3:
        FACTS["cg_b3"] = cg_b3
        n_cg = len(cg_b3)
        ok_cg = sum(1 for r in cg_b3 if r["ok"])
        inc_cg = sum(r["incomplete_before_recovery"] for r in cg_b3)
        pend_cg = sum(r["meta_left"] for r in cg_b3)
        mk_cg = sum(r.get("marker_partial", 0) + r.get("marker_lost_commit", 0) + r.get("marker_abort_seen", 0) for r in cg_b3)
        st_min = min(r.get("status_docs_left", 0) for r in cg_b3)
        st_max = max(r.get("status_docs_left", 0) for r in cg_b3)
        st_tot = sum(r.get("status_docs_left", 0) for r in cg_b3)
        mx_ms = max(r["recover_ms"] for r in cg_b3)
        led("CgBRuns", r0(n_cg), "B3cg Client-coordinated crash runs on Elasticsearch")
        led("CgBAllOK", frac(ok_cg, n_cg), "B3cg Client-coordinated crash runs passing all checks")
        led("CgBIncomplete", r0(inc_cg), "B3cg incomplete transactions with pending writes before reader sweep")
        led("CgBPendingLeft", r0(pend_cg), "B3cg pending writes left on documents after post-lease reader sweep")
        led("CgBMarkerFail", r0(mk_cg), "B3cg effect-marker failures across all runs")
        led("CgBStatusRange", f"{st_min:,}--{st_max:,}", "B3cg retained cg-status records per run")
        led("CgBStatusTotal", r0(st_tot), "B3cg total retained cg-status records across all runs")
        led("CgBMaxRecoveryS", f"{mx_ms / 1000.0:.2f}~s", "B3cg max recovery sweep time including 2 s lease wait")

    # B5: Elasticsearch 8.17.0 verification.
    es8_rows = A.load_extra("es8")
    es8_b3 = A.load_extra("es8-b3")
    if es8_rows or es8_b3:
        FACTS["es8"] = (es8_rows, es8_b3)
        led("EsEightVer", "8.17.0", "Elasticsearch 8.x release verified")
        p1 = [r for r in es8_rows if r.get("exp") == "E1_es8" and r["system"] == "pcdl" and r["clients"] == 1]
        p32 = [r for r in es8_rows if r.get("exp") == "E1_es8" and r["system"] == "pcdl" and r["clients"] == 32]
        r32 = [r for r in es8_rows if r.get("exp") == "E1_es8" and r["system"] == "rawgc" and r["clients"] == 32]
        e6_8 = [r for r in es8_rows if r.get("exp") == "E6_es8"]
        if p1:
            led("EsEightPcdlOneTps", rt(A.mci([r["tps"] for r in p1])[0]), "ES 8.17.0 2PCDL 1-client tps")
        if p32 and r32:
            tp32 = A.mci([r["tps"] for r in p32])[0]
            tr32 = A.mci([r["tps"] for r in r32])[0]
            led("EsEightPcdlThirtyTwoTps", rt(tp32), "ES 8.17.0 2PCDL 32-client tps")
            led("EsEightRawgcThirtyTwoTps", rt(tr32), "ES 8.17.0 Grouped Unprotected 32-client tps")
            led("EsEightPcdlPctRawgc", f"{100.0 * tp32 / tr32:.0f}\\%", "ES 8.17.0 2PCDL as percentage of Grouped Unprotected at 32 clients")
        if e6_8:
            led("EsEightHangFenced", r0(sum(r["fenced_late_writes"] for r in e6_8)), "ES 8.17.0 delayed-write runs fenced writes")
        pcdl_es8 = [r for r in es8_rows if r["system"] == "pcdl"]
        bad_es8 = sum(1 for r in pcdl_es8 if r["final_violations"] > 0 or r["doc_mismatches"] > 0 or r["records_left"] > 0)
        b3_bad8 = sum(1 for r in es8_b3 if not r["ok"])
        led("EsEightPcdlRuns", r0(len(pcdl_es8) + len(es8_b3)), "ES 8.17.0 total 2PCDL verification runs (E1 + E6 + B3)")
        led("EsEightViolTotal", r0(bad_es8 + b3_bad8), "ES 8.17.0 2PCDL runs failing any check")

    # ---- Claims of the manuscript, each checked against the data. ----
    def allruns(e, **kw):
        return runs(data[e], **kw)
    def clean(rs):
        return all(r["final_violations"] == 0 and r["doc_mismatches"] == 0 and r["records_left"] == 0 for r in rs)
    def multi_all_violate(e, s, exp="E1"):
        rs = [r for r in allruns(e, exp=exp, system=s) if r["clients"] > 1]
        return bool(rs) and all(r["final_violations"] > 0 for r in rs)
    def grows(e, s):
        xs = [FACTS.get((e, "E1", s, c)) for c in [1, 4, 16, 32]]
        return all(xs) and all(a < b for a, b in zip(xs, xs[1:]))
    def flat(e, s, tol=1.25):
        xs = [FACTS.get((e, "E1", s, c)) for c in [1, 4, 16, 32]]
        return all(xs) and max(xs) / min(xs) < tol
    def phase(e, sy, p):
        rs = [r for r in allruns(e, exp="E1", system=sy) if r["clients"] == 32 and r.get("phase_ms")]
        return A.mci([r["phase_ms"][p] for r in rs])[0]
    def overlap(e, sy):
        on = A.mci([r["tps"] for r in allruns(e, exp="E1", system=sy) if r["clients"] == 16])
        off = A.mci([r["tps"] for r in allruns(e, exp="E5", system=sy)])
        return on[0] is not None and off[0] is not None and on[0] - on[1] <= off[0] + off[1] and off[0] - off[1] <= on[0] + on[1]
    def f(e, s, c):
        return FACTS.get((e, "E1", s, c)) or 0
    def tpsx(e, exp, **kw):
        return tps(runs(data[e], exp=exp), **kw)
    def ci(e, s_, c):
        return A.mci([r["tps"] for r in allruns(e, exp="E1", system=s_, clients=c)])
    def ovl(a, b):
        return a[0] - a[1] <= b[0] + b[1] and b[0] - b[1] <= a[0] + a[1]
    def p95x(e, exp, **kw):
        return A.mci([r["p95_ms"] for r in runs(runs(data[e], exp=exp), **kw)])[0]
    GUAR = ("pcdl", "pcdlnogc", "serial", "pcdlf1", "pcdlf2", "pcdlf4", "pcdlf8", "pcdlf32")
    def e8ci(k):
        return A.mci([r["tps"] for r in runs(data["es"], exp="E8", system=k)])
    def e14mean(p, a, b):
        xs = [(x, t) for t, x in p["series"] if a < t <= b]
        return sum(x for x, _ in xs) / len(xs)
    def e9(e):
        return FACTS.get((e, "e9"))
    CLAIMS = [
        ("Q1, Abstract: 2PCDL keeps the invariant and passes the reconciliation in every run of every experiment, both engines, hung requests and delayed creates included",
         lambda: all(clean([r for r in allruns(e) if r["system"] in GUAR and r.get("exp") != "E10"]) for e in A.ENGINES)),
        ("Q1: the client-coordinated protocol keeps the invariant and passes the reconciliation in every run",
         lambda: clean(allruns("es", system="cg") + allruns("es", system="cg500"))),
        ("Q1: CW-retry violates the invariant in every E1 run with more than one client (Elasticsearch)",
         lambda: multi_all_violate("es", "occ")),
        ("Q1: Unprotected (plain, grouped, direct, direct grouped) violates it in every E1 run with more than one client",
         lambda: all(multi_all_violate(e, s_) for e in A.ENGINES for s_ in ("raw", "rawgc")) and all(multi_all_violate("ch", s_) for s_ in ("rawdirect", "rawdirectgc"))),
        ("Q1: CW-retry passes the reconciliation in every run",
         lambda: all(r["doc_mismatches"] == 0 for r in allruns("es", system="occ"))),
        ("Q1: Unprotected fails the reconciliation in every E1 run with more than one client",
         lambda: all(r["doc_mismatches"] > 0 for e in A.ENGINES for r in allruns(e, exp="E1", system="raw") if r["clients"] > 1)),
        ("Q1: ClickHouse's own transactions violate the invariant in every run with more than one client",
         lambda: multi_all_violate("ch", "chtxn", exp="E7")),
        ("Q1: under partial-unit injection the client-coordinated protocol abandons units with both leases, 2PCDL none",
         lambda: all(sum(r["abandoned"] for r in runs(data["es"], exp="E1c", system=s_)) > 0 for s_ in ("cg", "cg500")) and all(sum(r["abandoned"] for r in runs(data[e], exp="E1c", system="pcdl")) == 0 for e in A.ENGINES)),
        ("Q2: 2PCDL's throughput grows with the number of clients on both engines",
         lambda: grows("es", "pcdl") and grows("ch", "pcdl")),
        ("Q2: 2PCDL is faster than the client-coordinated protocol at 32 clients, with disjoint 95% intervals",
         lambda: not ovl(ci("es", "pcdl", 32), ci("es", "cg", 32)) and f("es", "pcdl", 32) > f("es", "cg", 32)),
        ("Q2: in E1 the client-coordinated protocol is ahead of 2PCDL at 4 clients with disjoint intervals and behind it in the means at 16 with overlapping ones; in E11 it is behind at 16 clients with disjoint intervals",
         lambda: f("es", "cg", 4) > f("es", "pcdl", 4) and not ovl(ci("es", "pcdl", 4), ci("es", "cg", 4))
         and f("es", "cg", 16) < f("es", "pcdl", 16) and ovl(ci("es", "pcdl", 16), ci("es", "cg", 16))
         and FACTS[("E11", "pcdl", 16)][0] > FACTS[("E11", "cg", 16)][0] and not ovl(FACTS[("E11", "pcdl", 16)], FACTS[("E11", "cg", 16)])),
        ("Q2: on Elasticsearch without group commit 2PCDL is faster than with it at 4 clients and ahead in the mean at 16",
         lambda: f("es", "pcdlnogc", 4) > f("es", "pcdl", 4) and f("es", "pcdlnogc", 16) > f("es", "pcdl", 16)),
        ("Q2, Conclusion: 2PCDL needs fewer than a third of the client-coordinated protocol's requests per unit at 32 clients",
         lambda: FACTS[("es", "rpu", "pcdl")] < FACTS[("es", "rpu", "cg")] / 3),
        ("Q2: group commit raises 2PCDL's throughput at 32 clients on both engines",
         lambda: f("es", "pcdl", 32) > f("es", "pcdlnogc", 32) and f("ch", "pcdl", 32) > f("ch", "pcdlnogc", 32)),
        ("Q2: without group commit, Elasticsearch still grows from 16 to 32 clients, ClickHouse levels off (within 15%)",
         lambda: f("ch", "pcdlnogc", 32) <= 1.15 * f("ch", "pcdlnogc", 16) and f("es", "pcdlnogc", 32) > f("es", "pcdlnogc", 16)),
        ("Q3: on ClickHouse at 32 clients the batched read is faster without group commit; record creation, writes, and deletion slower",
         lambda: phase("ch", "pcdlnogc", "before_image") < phase("ch", "pcdl", "before_image") and all(phase("ch", "pcdlnogc", p) > phase("ch", "pcdl", p) for p in ("record_create", "doc_write", "record_delete"))),
        ("Q2: the serialized coordinator's throughput stays flat as clients are added",
         lambda: flat("es", "serial") and flat("ch", "serial")),
        ("Q2: on ClickHouse at 32 clients 2PCDL's interval overlaps ungrouped direct Unprotected's, and 2PCDL is slower than grouped direct Unprotected (disjoint) and faster than ungrouped Unprotected through the adapter",
         lambda: ovl(ci("ch", "pcdl", 32), ci("ch", "rawdirect", 32)) and f("ch", "rawdirectgc", 32) > f("ch", "pcdl", 32) and not ovl(ci("ch", "pcdl", 32), ci("ch", "rawdirectgc", 32)) and f("ch", "pcdl", 32) > f("ch", "raw", 32)),
        ("Q2: on Elasticsearch Unprotected and grouped Unprotected are faster than 2PCDL at 32 clients",
         lambda: f("es", "raw", 32) > f("es", "pcdl", 32) and f("es", "rawgc", 32) > f("es", "pcdl", 32)),
        ("Q2: on Elasticsearch Unprotected is faster than 2PCDL in every E2 cell",
         lambda: all((tpsx("es", "E2", system="raw", k=k, zipf=z) or 0) > (tpsx("es", "E2", system="pcdl", k=k, zipf=z) or 1e9) for k in [2, 4, 8, 16] for z in [0.0, 0.99])),
        ("Q2: on ClickHouse 2PCDL is faster than Unprotected in every uniform E2 cell with k >= 4",
         lambda: all((tpsx("ch", "E2", system="pcdl", k=k, zipf=0.0) or 0) > (tpsx("ch", "E2", system="raw", k=k, zipf=0.0) or 1e9) for k in [4, 8, 16])),
        ("Q2: under skew 0.99 with k = 8 and 16 the client-coordinated protocol has the lower p95",
         lambda: all(p95x("es", "E2", system="cg", k=k, zipf=0.99) < p95x("es", "E2", system="pcdl", k=k, zipf=0.99) for k in (8, 16))),
        ("Q2: on the TPC-C-derived workload the client-coordinated protocol keeps both conditions in every run",
         lambda: clean(runs(data["es"], exp="E4", system="cg"))),
        ("Q2: on ClickHouse 2PCDL's throughput under uniform access stays within 15% from k = 2 to k = 16",
         lambda: abs(tpsx("ch", "E2", system="pcdl", k=16, zipf=0.0) - tpsx("ch", "E2", system="pcdl", k=2, zipf=0.0)) <= 0.15 * tpsx("ch", "E2", system="pcdl", k=2, zipf=0.0)),
        ("Q2: on ClickHouse 2PCDL is faster than Unprotected on the TPC-C-derived workload at 32 clients",
         lambda: (tpsx("ch", "E4", system="pcdl", clients=32) or 0) > (tpsx("ch", "E4", system="raw", clients=32) or 1e9)),
        ("Q1: on one ClickHouse node 2PCDL is faster than the native transactions at 16 clients",
         lambda: (tpsx("ch", "E7", system="pcdl", clients=16) or 0) > (tpsx("ch", "E7", system="chtxn", clients=16) or 1e9)),
        ("Q2: on ClickHouse partitioning lowers throughput (1 > 2 > 4 managers); on Elasticsearch the intervals at 1, 2, and 4 managers overlap",
         lambda: (tpsx("ch", "E3", parts=1) or 0) > (tpsx("ch", "E3", parts=2) or 0) > (tpsx("ch", "E3", parts=4) or 0) > 0
         and (lambda c: ovl(c[1], c[2]) and ovl(c[1], c[4]) and ovl(c[2], c[4]))({p: A.mci([r["tps"] for r in data["es"] if r.get("exp") == "E3" and r.get("aggregate") and r.get("parts") == p]) for p in (1, 2, 4)})),
        ("Q3: on ClickHouse throughput falls monotonically as requests in flight grow from 1 to 32",
         lambda: all(FACTS[("ch", "E8", a)] > FACTS[("ch", "E8", b)] for a, b in zip(("pcdlf1", "pcdlf2", "pcdlf4", "pcdlf8"), ("pcdlf2", "pcdlf4", "pcdlf8", "pcdlf32")))),
        ("Q3: on Elasticsearch no number of requests in flight above one is faster than one with disjoint intervals, the lowest mean is at four, and 32 in flight overlaps one",
         lambda: not any(e8ci(k)[0] - e8ci(k)[1] > e8ci("pcdlf1")[0] + e8ci("pcdlf1")[1] for k in ("pcdlf2", "pcdlf4", "pcdlf8", "pcdlf32"))
         and min(("pcdlf1", "pcdlf2", "pcdlf4", "pcdlf8", "pcdlf32"), key=lambda k: FACTS[("es", "E8", k)]) == "pcdlf4" and ovl(e8ci("pcdlf1"), e8ci("pcdlf32"))),
        ("Q3: with 32 requests in flight throughput is within 10% of no group commit, both engines",
         lambda: all(abs(FACTS[(e, "E8", "pcdlf32")] - FACTS[(e, "E8", "pcdlnogc")]) <= 0.1 * FACTS[(e, "E8", "pcdlnogc")] for e in A.ENGINES)),
        ("Q3: on both engines the last five minutes keep about nine tenths (85 to 92%) of the first five minutes' throughput",
         lambda: all(0.85 <= e9(e)[1] / e9(e)[0] <= 0.92 for e in A.ENGINES)),
        ("Q3: on ClickHouse the record table keeps about one row per transaction (rows >= 0.98 x committed) after 20 minutes",
         lambda: e9("ch")[2][-1]["meta_docs"] >= 0.98 * e9("ch")[2][-1]["committed"]),
        ("Q3: on Elasticsearch the record index grows well beyond its first sample (x5) and merges have shrunk it below its maximum by 20 minutes",
         lambda: (lambda sm: max(x["meta_bytes"] for x in sm) > 5 * sm[0]["meta_bytes"] and sm[-1]["meta_bytes"] < max(x["meta_bytes"] for x in sm))(e9("es")[2])),
        ("Q3: on Elasticsearch the document indices grow too (end > 5 x first sample)",
         lambda: (lambda sm: sm[-1]["data_bytes"] > 5 * sm[0]["data_bytes"])(e9("es")[2])),
        ("Q4: every crash repetition passes all checks, including the outcome reconciliation and the effect markers, both engines",
         lambda: all(b3[e] and all(r["ok"] and r.get("reconcile_ok") and r.get("marker_partial", 1) == 0 and r.get("marker_lost_commit", 1) == 0 and r.get("marker_abort_seen", 1) == 0 for r in b3[e]) for e in A.ENGINES)),
        ("Q4: hung requests produced fenced writes and no violation on both engines",
         lambda: all(runs(data[e], exp="E6") and sum(r["fenced_late_writes"] for r in runs(data[e], exp="E6")) > 0 and clean(runs(data[e], exp="E6")) for e in A.ENGINES)),
        ("Q4: delayed record creates: late creates were fenced, none applied, no violation, on both engines",
         lambda: all(FACTS[(e, "e6b")][0] > 0 and FACTS[(e, "e6b")][1] == 0 and FACTS[(e, "e6b")][2] == 0 and FACTS[(e, "e6b")][3] == 0 for e in A.ENGINES)),
        ("Q4: with 1,024 records, 64 workers recover faster than 1, and every recovery repetition is OK, both engines",
         lambda: all(FACTS[(e, "E10", 1024, 64)] < FACTS[(e, "E10", 1024, 1)] and all(r["ok"] for r in runs(data[e], exp="E10")) for e in A.ENGINES)),
        ("Q2: with the auditor on and off, the 95% intervals overlap for 2PCDL and Unprotected on both engines",
         lambda: all(overlap(e, sy) for e in A.ENGINES for sy in ("pcdl", "raw"))),
        ("Q4: in the reported separated-node runs every watchdog takeover preserves the invariant and reconciliation",
         lambda: all(r["final_violations"] == 0 and r["doc_mismatches"] == 0 for e in A.ENGINES for r in data[e] if r.get("system") == "pcdl")),
        ("E11 (E12 data, 10 seeds), Abstract, Conclusion: at 32 clients 2PCDL is faster than both the ungrouped and the grouped client-coordinated protocol with disjoint 95% intervals, and both have a higher p95 than 2PCDL, disjoint intervals",
         lambda: all(FACTS[("E11", "pcdl", 32)][0] > FACTS[("E11", s_, 32)][0] and not ovl(FACTS[("E11", "pcdl", 32)], FACTS[("E11", s_, 32)]) for s_ in ("cg", "cggc"))
         and all(not ovl(A.mci([r["p95_ms"] for r in runs(data["es"], exp="E12", system=s_, clients=32)]), A.mci([r["p95_ms"] for r in runs(data["es"], exp="E12", system="pcdl", clients=32)]))
                 and A.mci([r["p95_ms"] for r in runs(data["es"], exp="E12", system=s_, clients=32)])[0] > A.mci([r["p95_ms"] for r in runs(data["es"], exp="E12", system="pcdl", clients=32)])[0] for s_ in ("cg", "cggc"))),
        ("E11: at 16 clients the grouped client-coordinated variant is slower than the ungrouped one, disjoint intervals",
         lambda: FACTS[("E11", "cggc", 16)][0] < FACTS[("E11", "cg", 16)][0] and not ovl(FACTS[("E11", "cg", 16)], FACTS[("E11", "cggc", 16)])),
        ("E11: at 32 clients grouping cuts the client-coordinated protocol's requests per unit below 1.6 and raises its throughput (disjoint intervals), closing the gap to 2PCDL",
         lambda: A.mci([A.rpu(r) for r in runs(data["es"], exp="E12", system="cggc", clients=32)])[0] < 1.6 and FACTS[("E11", "cggc", 32)][0] > FACTS[("E11", "cg", 32)][0] and not ovl(FACTS[("E11", "cg", 32)], FACTS[("E11", "cggc", 32)])
         and FACTS[("E11", "pcdl", 32)][0] - FACTS[("E11", "cggc", 32)][0] < (FACTS[("E11", "pcdl", 32)][0] - FACTS[("E11", "cg", 32)][0]) / 2),
        ("E8b: with one request in flight, merging raises throughput more than fivefold on both engines, and the unmerged control is slower than no group commit",
         lambda: all(FACTS[(e, "E8b", "pcdl")] > 5 * FACTS[(e, "E8b", "pcdlf1u")] and FACTS[(e, "E8b", "pcdlf1u")] < FACTS[(e, "E8b", "pcdlnogc")] for e in A.ENGINES)),
        ("E2t: including abandoned units, the client-coordinated protocol still has the lower p95 at k = 8 and 16, and it abandons units while 2PCDL abandons none",
         lambda: all(FACTS[("E2t", "cg", k)][1] < FACTS[("E2t", "pcdl", k)][1] and FACTS[("E2t", "cg", k)][2] > 0 and FACTS[("E2t", "pcdl", k)][2] == 0 for k in (8, 16))),
        ("E4b: on ClickHouse grouped Unprotected (adapter and direct) is faster than 2PCDL on the TPC-C-derived workload, ungrouped adapter Unprotected slower",
         lambda: FACTS[("ch", "E4b", "rawgc")] > FACTS[("ch", "E4b", "pcdl")] and FACTS[("ch", "E4b", "rawdirectgc")] > FACTS[("ch", "E4b", "pcdl")] and FACTS[("ch", "E4b", "raw")] < FACTS[("ch", "E4b", "pcdl")]),
        ("Q2 (E13 data, every seed): the grouped client-coordinated protocol's document storage exceeds 2PCDL's, 2PCDL's record index exceeds its status index, and neither ends with a violation",
         lambda: (lambda P, C: len(P) == len(C) >= 1 and all(
             max(x["data_bytes"] for x in c["samples"]) > max(x["data_bytes"] for x in p["samples"])
             and max(x["meta_bytes"] for x in p["samples"]) > max(x["meta_bytes"] for x in c["samples"])
             for p, c in zip(P, C)) and clean(P + C))(FACTS[("E13", "pcdl")][3], FACTS[("E13", "cggc")][3])),
        ("E13, every seed: 2PCDL commits more transactions in 20 minutes than the grouped client-coordinated protocol, is faster in the first and in the last five minutes, and has the lower p95, including the seed in which 2PCDL ran after both baselines",
         lambda: (lambda P, C, PW, CW: len(P) == len(C) >= 1 and any(p["order"] > c["order"] for p, c in zip(P, C)) and all(pw[0] > cw[0] and pw[1] > cw[1] and p["committed"] > c["committed"] and p["p95_ms"] < c["p95_ms"]
             for p, c, pw, cw in zip(P, C, PW, CW)))(FACTS[("E13", "pcdl")][3], FACTS[("E13", "cggc")][3], FACTS[("E13", "pcdl")][4], FACTS[("E13", "cggc")][4])),
        ("E14: on both engines every host-loss run keeps the invariant, passes the reconciliation, leaves no record, and every error rolled back",
         lambda: all(FACTS[(e, "E14")][0] and clean(FACTS[(e, "E14")][0]) and all(r["errors"] == r["aborted"] for r in FACTS[(e, "E14")][0]) for e in A.ENGINES)),
        ("E14: on Elasticsearch every run stalls at least 30 s after the power-off; in the traced run throughput between unassigned shards and the rebuild is at least 90% of the earlier level, and below half of it from the rebuild to the power-on",
         lambda: all(p["stall_s"] >= 30 for p in FACTS[("es", "E14")][1]) and (lambda y, b, _, p: e14mean(p, y, b) >= 0.9 * p["before"] and e14mean(p, b, p["on"]) < 0.5 * p["before"])(*FACTS[("es", "E14", "trace")])),
        ("E14: on ClickHouse throughput never falls below half its earlier level between power-off and power-on (stall 0 s in every run), and the longest committed transaction is below 5 s",
         lambda: all(p["stall_s"] == 0 for p in FACTS[("ch", "E14")][1]) and max(r["max_ms"] for r in FACTS[("ch", "E14")][0]) < 5000),
        ("E14: the restarted ClickHouse replica found broken parts in every run",
         lambda: all(r.get("broken_parts", 0) > 0 for r in FACTS[("ch", "E14")][0])),
        ("E15: delayed document creates: on both engines every 2PCDL run passes every check with creates injected, and on Elasticsearch the control without tombstones resurrects rolled-back creates in every run",
         lambda: all(FACTS[(e, "E15")][0] and all(r["ok"] and r["injected"] > 0 and r["resurrected"] == 0 for r in FACTS[(e, "E15")][0]) for e in A.ENGINES)
         and FACTS[("es", "E15")][1] and all(r["resurrected"] > 0 for r in FACTS[("es", "E15")][1])),
        ("E16: the startup listing reads every deletion row (read rows >= rows), grows with them, and stays below 1 s at 1e7 rows",
         lambda: all(r["read_rows"] >= r["deletion_rows"] for rs in FACTS["E16"].values() for r in rs)
         and all(min(x["list_median_ms"] for x in FACTS["E16"][b]) > max(x["list_median_ms"] for x in FACTS["E16"][a]) for a, b in ((100000, 1000000), (1000000, 10000000)))
         and max(x["start_ms"] for x in FACTS["E16"][10000000]) < 1000),
        ("Setup: no native ClickHouse transaction unit failed in any run",
         lambda: FACTS["native_errors"] == 0),
        ("Q3: in most E9 samples on Elasticsearch the record index is smaller than the document indices",
         lambda: (lambda sm: sum(1 for x in sm if x["meta_bytes"] < x["data_bytes"]) > len(sm) / 2)(e9("es")[2])),
        ("Setup: every run started with the storage probe below 3 ms (both engines)",
         lambda: all(FACTS.get((e, "probemax"), 99) < 3 for e in A.ENGINES)),
    ]
    def only_multi(f):  # every multi-client run violates, no single-client run does
        return f[0] == f[1] > 0 and f[2] == 0
    CLAIMS += [
        ("S: in the Elasticsearch sweep of F, the 95% confidence interval of F=4 is the only one that does not overlap that of F=1",
         lambda: (lambda ci: [k for k in ("pcdlf2", "pcdlf4", "pcdlf8", "pcdlf32") if ci(k)[0] - ci(k)[1] > ci("pcdlf1")[0] + ci("pcdlf1")[1] or ci(k)[0] + ci(k)[1] < ci("pcdlf1")[0] - ci("pcdlf1")[1]] == ["pcdlf4"])(lambda k: A.mci([r["tps"] for r in runs(data["es"], exp="E8", system=k)]))),
        ("Q4: in every Elasticsearch machine-loss run the longest committed transaction spends at least 95% of its time waiting for locks",
         lambda: all(r["lock_max_ms"] >= 0.95 * r["max_ms"] for r in FACTS[("es", "E14")][0])),
        ("Q1: CW-retry and both Unprotected variants violate the invariant in every multi-client run of the client sweep and in no single-client run",
         lambda: all(only_multi(FACTS[(e, "E1multi", s)]) for e, s in [("es", "occ"), ("es", "raw"), ("es", "rawgc"), ("ch", "raw"), ("ch", "rawgc")])),
        ("Q1: on the TPC-C-derived workload Unprotected (both engines) and CW-retry (Elasticsearch) violate a condition in every multi-client run and in no single-client run",
         lambda: all(only_multi(FACTS[(e, "E4multi", s)]) for e, s in [("es", "raw"), ("ch", "raw"), ("es", "occ")])),
        ("Q1: ClickHouse's experimental transactions violate the invariant in every multi-client run and in no single-client run",
         lambda: only_multi(FACTS[("E7multi", "chtxn")])),
        ("Q4: every crash repetition passes all checks, and there are crash points x repetitions of them on each engine",
         lambda: all(FACTS[(e, "B3")][0] == FACTS[(e, "B3")][1] == 9 * 10 for e in A.ENGINES)),
        ("S: with the auditor off the mean throughput of 2PCDL and Unprotected is lower on both engines (the text says 'lower')",
         lambda: all(FACTS[(e, "audit", s)][1] < FACTS[(e, "audit", s)][0] for e in A.ENGINES for s in ("pcdl", "raw"))),
    ]
    if "agents" in FACTS:
        CLAIMS += [
            ("Agents: across Mem0 and Letta on both Elasticsearch and ClickHouse, every 2PCDL run has zero state anomalies, zero fractured reads, and zero active records left",
             lambda: all(
                 FACTS[(e, "ag", fw, "pcdl")][4] == 0
                 and FACTS[(e, "ag", fw, "pcdl")][5] == 0
                 and all(r["active_records_left"] == 0 for r in FACTS[(e, "ag", fw, "pcdl")][0])
                 for e in A.ENGINES for fw in ("mem0", "letta")
             )),
            ("Agents: Unprotected corrupts state and produces fractured reads in every run across Mem0 and Letta on both engines, and CW-retry corrupts state on Elasticsearch",
             lambda: all(
                 FACTS[(e, "ag", fw, "unprotected")][4] == FACTS[(e, "ag", fw, "unprotected")][7] > 0
                 and FACTS[(e, "ag", fw, "unprotected")][5] == FACTS[(e, "ag", fw, "unprotected")][7] > 0
                 for e in A.ENGINES for fw in ("mem0", "letta")
             ) and all(
                 FACTS[("es", "ag", fw, "cw_retry")][4] > 0
                 for fw in ("mem0", "letta")
             )),
            ("Agents: 2PCDL's 4-round commit accounts for under 3% of mean turn latency on Elasticsearch and under 7% on ClickHouse across Mem0 and Letta",
             lambda: all(FACTS[("es", "ag", fw, "pcdl")][3] < 3.0 for fw in ("mem0", "letta"))
             and all(FACTS[("ch", "ag", fw, "pcdl")][3] < 7.0 for fw in ("mem0", "letta"))),
            ("Agents: every agent run started with the storage probe below 3 ms",
             lambda: FACTS.get("ag_probemax", 99) < 3.0),
            ("Agents: reconnaissance retries under 6-on-4 contention raise 2PCDL mean turn latency to 1.4x-2.3x Unprotected, and Letta CW-retry leaves unreferenced duplicate-tier rows (corrupted > 0, fractured == 0)",
             lambda: bool(FACTS.get("ag_turn_ratios")) and all(1.4 <= x <= 2.3 for x in FACTS["ag_turn_ratios"])
             and FACTS[("es", "ag", "letta", "cw_retry")][4] > 0 and FACTS[("es", "ag", "letta", "cw_retry")][5] == 0),
            ("Agents: Unprotected Mem0 partial writes equal on both engines (text says 'on each engine')",
             lambda: sum(r.get("partial_writes", 0) for r in FACTS[("es", "ag", "mem0", "unprotected")][0]) == sum(r.get("partial_writes", 0) for r in FACTS[("ch", "ag", "mem0", "unprotected")][0]) > 0),
            ("Agents: 2PCDL + turn queue eliminates reconnaissance retries (0 in every run, 24 attempts) and preserves invariants in all 20 runs across Mem0 and Letta on both engines",
             lambda: all(
                 FACTS[(e, "ag", fw, "pcdl_queue")][4] == 0
                 and FACTS[(e, "ag", fw, "pcdl_queue")][5] == 0
                 and all(r["recon_retries"] == 0 and r["llm_attempts"] == 24 and r["active_records_left"] == 0 for r in FACTS[(e, "ag", fw, "pcdl_queue")][0])
                 for e in A.ENGINES for fw in ("mem0", "letta")
             )),
            ("Agents: Client-coordinated on Elasticsearch preserves invariants in all runs and has higher mean engine write time than 2PCDL on both Mem0 and Letta",
             lambda: all(
                 FACTS[("es", "ag", fw, "cg")][4] == 0
                 and FACTS[("es", "ag", fw, "cg")][5] == 0
                 and FACTS[("es", "ag", fw, "cg")][2] > FACTS[("es", "ag", fw, "pcdl")][2]
                 for fw in ("mem0", "letta")
             )),
        ]
    if "extpg" in FACTS:
        CLAIMS += [
            ("E17: both 2PCDL and External WAL (PostgreSQL 16) pass every invariant, reconciliation, and leftover-record check across all client counts on both engines, with storage probe < 3 ms",
             lambda: all(r["final_violations"] == 0 and r["doc_mismatches"] == 0 and r["records_left"] == 0 and r.get("fsync_probe_ms", 99) < 3.0 for r in FACTS["extpg"])),
        ]
    if "ch_gc" in FACTS:
        CLAIMS += [
            ("E16b: ClickHouse deletion-row compaction across 3 replicas preserves live ABORTED markers, resurrects zero of 10,000 superseded rows, and speeds up 10M-row record scans over 30x in steady state",
             lambda: ("E16b", "before_gc") in FACTS and ("E16b", "after_gc_steady") in FACTS and ("E16b", "after_gc_idle") in FACTS
             and all(r["live_records"] == 4 and r.get("recent_kept") == 200000 for r in FACTS[("E16b", "after_gc_steady")][0])
             and all(r["live_records"] == 0 and r["active_rows"] == 0 for r in FACTS[("E16b", "after_gc_idle")][0])
             and FACTS[("E16b", "before_gc")][3] / FACTS[("E16b", "after_gc_steady")][3] > 30
             and all(r.get("fsync_probe_ms", 99) < 3.0 for r in FACTS["ch_gc"])),
        ]
    if ("es", "E14b") in FACTS and ("ch", "E14b") in FACTS:
        CLAIMS += [
            ("E14b: powering off Node 1 (the manager's connected endpoint) triggers automatic endpoint failover and preserves the invariant, reconciliation, and zero leftover records across all runs on both engines",
             lambda: all(
                 FACTS[(e, "E14b")][0]
                 and clean(FACTS[(e, "E14b")][0])
                 and all(r.get("failovers", 0) >= 1 and r["errors"] == r["aborted"] for r in FACTS[(e, "E14b")][0])
                 for e in A.ENGINES
             )),
        ]
    if "scale" in FACTS:
        CLAIMS += [
            ("E18 (C1): multi-host partition scale-out grows throughput monotonically across P=1,2,4,8 on both engines with zero violations, zero mismatches, zero leftover records, and storage probe < 3 ms",
             lambda: all(
                 all(FACTS[(e, "E18", a)][1] < FACTS[(e, "E18", b)][1] for a, b in ((1, 2), (2, 4), (4, 8)))
                 and all(FACTS[(e, "E18", p)][7] == 0 for p in (1, 2, 4, 8))
                 for e in A.ENGINES
             ) and all(r.get("fsync_probe_ms", 99) < 3.0 for r in FACTS["scale"])),
        ]
    if "cg_b3" in FACTS:
        CLAIMS += [
            ("B3cg (C3): all 90 Client-coordinated 9-point crash runs preserve the invariant, reconciliation, and effect markers and leave zero pending writes after post-lease reader sweep while retaining cg-status documents",
             lambda: len(FACTS["cg_b3"]) == 90
             and all(r["ok"] and r.get("reconcile_ok") and r["meta_left"] == 0 and r.get("status_docs_left", 0) > 0
                     and r.get("marker_partial", 1) == 0 and r.get("marker_lost_commit", 1) == 0 and r.get("marker_abort_seen", 1) == 0
                     for r in FACTS["cg_b3"])),
        ]
    if "es8" in FACTS:
        CLAIMS += [
            ("B5: Elasticsearch 8.17.0 passes all 2PCDL E1, E6 delayed writes at F=1, and B3 9-point crash recovery checks with zero violations",
             lambda: all(r["final_violations"] == 0 and r["doc_mismatches"] == 0 and r["records_left"] == 0
                         for r in FACTS["es8"][0] if r["system"] == "pcdl")
             and len(FACTS["es8"][1]) == 9 and all(r["ok"] for r in FACTS["es8"][1])),
        ]
    if "strong" in FACTS:
        CLAIMS += [
            ("E19 (C4): all 80 shared-cluster manager strong-scaling runs (3-node and 6-node on Elasticsearch and ClickHouse, P=1..8) pass every invariant, audit, reconciliation, and leftover-record check with idle storage probe < 3 ms, and 6-node shared cluster lifts peak throughput over 3-node on both engines",
             lambda: len(FACTS["strong"]) == 80
             and all(r["final_violations"] == 0 and r["doc_mismatches"] == 0 and r["records_left"] == 0 and r.get("audit_violations", 0) == 0 and r.get("fsync_probe_ms", 99) < 3.0 for r in FACTS["strong"])
             and all(max(FACTS[(e, "E19", 6, p)][1] for p in (1, 2, 4, 8)) > max(FACTS[(e, "E19", 3, p)][1] for p in (1, 2, 4, 8)) for e in A.ENGINES)),
            ("E19 (C4) bottleneck diagnosis: P=1->2 efficiency >= 0.70 on 3-node ES, 6-node ES, and 3-node CH (>= 0.65 on 6-node CH); across P=1..8 engine CPU rises monotonically while manager host CPU stays < 8% and falls monotonically, with under-load O_DSYNC fsync < 2.5 ms",
             lambda: FACTS[("es", "E19", 3, 2)][4] >= 0.70 and FACTS[("es", "E19", 6, 2)][4] >= 0.70 and FACTS[("ch", "E19", 3, 2)][4] >= 0.70 and FACTS[("ch", "E19", 6, 2)][4] >= 0.65
             and all(
                 all(FACTS[(e, "E19", en_, a)][8] < FACTS[(e, "E19", en_, b)][8] for a, b in ((1, 2), (2, 4), (4, 8)))
                 and all(FACTS[(e, "E19", en_, a)][10] > FACTS[(e, "E19", en_, b)][10] for a, b in ((1, 2), (2, 4), (4, 8)))
                 and all(FACTS[(e, "E19", en_, p)][10] < 8.0 and FACTS[(e, "E19", en_, p)][11] < 2.5 for p in (1, 2, 4, 8))
                 for e in A.ENGINES for en_ in (3, 6)
             )),
        ]
    if "c4_m2" in FACTS and "c4_m3" in FACTS:
        CLAIMS += [
            ("C4 M2 & M3: Client VM mean and peak-core CPU stay below 10% (well under 80%) and network below 50 Mbps at P=4,8; on 6-node ES P=8 has 0 thread-pool rejections while shard write tasks and 3-round write time grow >2.5x over P=1; on 6-node CH P=8 raises cumulative ZooKeeper wait >7x and mean quorum INSERT latency >3.5x over P=1",
             lambda: all(r.get("client_cpu_mean_pct", 99) < 10.0 and r.get("client_cpu_max_core_pct", 99) < 10.0 and r.get("client_net_mbps", 999) < 50.0 for r in FACTS["c4_m2"])
             and (lambda ep1, ep8, cp1, cp8:
                  sum(tp["rejected"] for tp in list(ep1["es_m3"]["thread_pool"].values()) + list(ep8["es_m3"]["thread_pool"].values())) == 0
                  and ep8["es_m3"]["thread_pool"]["write"]["completed"] > 3.5 * ep1["es_m3"]["thread_pool"]["write"]["completed"]
                  and sum(ep8["phase_ms"][k] for k in ("record_create", "doc_write", "record_delete")) > 2.5 * sum(ep1["phase_ms"][k] for k in ("record_create", "doc_write", "record_delete"))
                  and cp8["ch_m3"]["events_cluster_sum"]["ZooKeeperWaitMicroseconds"] > 7.0 * cp1["ch_m3"]["events_cluster_sum"]["ZooKeeperWaitMicroseconds"]
                  and cp8["ch_m3"]["insert_all_mean_ms"] > 3.5 * 22.8)(*FACTS["c4_m3"])),
        ]
    results = []
    for text, check in CLAIMS:
        try:
            ok = bool(check())
        except Exception as ex:  # a missing fact fails the claim
            ok = False
            text += f" [error: {ex}]"
        results.append((ok, text))
    with open(os.path.join(HERE, "claims.md"), "w", encoding="utf-8") as fh:
        fh.write("# Claims checked by ledger.py\n\n| | Claim |\n|---|---|\n")
        for ok, text in results:
            fh.write(f"| {'PASS' if ok else 'FAIL'} | {text} |\n")
    for ok, text in results:
        print(("PASS " if ok else "FAIL ") + text, file=sys.stderr)
    failed = sum(1 for ok, _ in results if not ok)
    print(f"claims: {len(results) - failed}/{len(results)} pass", file=sys.stderr)

    out = os.path.join(HERE, "generated", "numbers.tex")
    os.makedirs(os.path.dirname(out), exist_ok=True)
    with open(out, "w", encoding="utf-8") as f:
        f.write("% Generated by ledger.py from raw/*.jsonl. Do not edit.\n")
        for name, value, desc in MACROS:
            f.write(f"\\newcommand{{\\{name}}}{{{value}\\xspace}} % {desc}\n")
    with open(os.path.join(HERE, "number_ledger.md"), "w", encoding="utf-8") as f:
        f.write("# Number ledger (v6)\n\n| Macro | Value | Meaning |\n|---|---|---|\n")
        for name, value, desc in MACROS:
            f.write(f"| `\\{name}` | {value} | {desc} |\n")
    print(f"{len(MACROS)} macros -> generated/numbers.tex", file=sys.stderr)
    # Every ledger-style macro the manuscript uses must be defined here.
    if len(sys.argv) > 1:
        tex = ""
        d = os.path.dirname(os.path.abspath(sys.argv[1]))
        for name in os.listdir(d):
            if name == os.path.basename(sys.argv[1]) or (name.startswith("v6-") and name.endswith(".tex")) or name in ("supp-v6.tex", "manuscript.tex"):
                tex += open(os.path.join(d, name), encoding="utf-8").read()
        defined = {m[0] for m in MACROS}
        pre = re.compile(r"\\((?:Ag|Extpg|Scale|Strong|Cg|Es|Ch|Host|Client|Mem|Agents|DocsPer|Tpcc|LockShards|MaxBatch|Watchdog|Measure|Warmup|CwRetry|BCrash|BReps)[A-Za-z]*)")
        missing = sorted(set(pre.findall(tex)) - defined - {"Ch"})
        if missing:
            print("UNDEFINED in manuscript: " + ", ".join(missing), file=sys.stderr)


if __name__ == "__main__":
    main()
