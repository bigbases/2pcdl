#!/usr/bin/env python3
"""
End-to-end agent memory benchmark on 3-node Elasticsearch and 3-replica ClickHouse:
  1. Mem0 (upstream `mem0ai` Memory.add fact-extraction + ADD/UPDATE/DELETE pipeline)
  2. Letta-style (two-tool Core Memory `core_memory_replace` + Archival `archival_memory_insert` loop)

Modes compared:
  - unprotected : stock per-operation writes directly to the engine
  - cw_retry    : per-document conditional writes with retry on conflict (Elasticsearch)
  - cg          : client-coordinated two-phase protocol (Elasticsearch)
  - pcdl        : 2PCDL 4-round transaction with optimistic reconnaissance revalidation
  - pcdl_queue  : 2PCDL with per-scope FIFO turn queue
"""

import argparse
import concurrent.futures
import copy
import json
import math
import os
os.environ["MEM0_TELEMETRY"] = "false"
import random
import re
import statistics
import shutil
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request
import uuid
from typing import Dict, List, Optional, Tuple

from dataclasses import dataclass
from openai import OpenAI
from mem0 import Memory
from mem0.vector_stores.base import VectorStoreBase


@dataclass
class OutputData:
    id: str
    score: float
    payload: dict


# ---------------------------------------------------------------------------
# Low-level HTTP client to pcdld
# ---------------------------------------------------------------------------

class PcdlClient:
    def __init__(self, base_url: str = "http://127.0.0.1:18080"):
        self.base_url = base_url.rstrip("/")
        self._lease_lock = threading.Lock()
        self._held_leases: Dict[Tuple[str, str], object] = {}

    def post(self, path: str, payload: dict, timeout: float = 45.0) -> Tuple[int, dict]:
        data = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(
            self.base_url + path,
            data=data,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", errors="replace")
            try:
                return e.code, json.loads(body)
            except Exception:
                return e.code, {"error": body}

    def get(self, path: str, timeout: float = 45.0) -> Tuple[int, dict]:
        req = urllib.request.Request(self.base_url + path, method="GET")
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))

    def reset(self, indices: List[str], vector_dims: int = 0) -> None:
        st, out = self.post("/reset", {"indices": indices, "vector_dims": vector_dims}, timeout=90.0)
        if st != 200:
            raise RuntimeError(f"reset failed ({st}): {out}")

    def list_docs(self, index: str, user_id: str = "", mode: str = "") -> List[dict]:
        q = f"?index={index}" + (f"&user_id={user_id}" if user_id else "") + (f"&mode={mode}" if mode else "")
        st, out = self.get("/list" + q, timeout=60.0)
        if st != 200:
            raise RuntimeError(f"list failed ({st}): {out}")
        return out.get("items") or []

    def mget(self, refs: List[dict], locked: bool = False, cg: bool = False) -> Tuple[List[Optional[dict]], List[dict]]:
        ep = "/cg_mget" if cg else ("/read_txn" if locked else "/mget")
        st, out = self.post(ep, {"refs": refs}, timeout=60.0)
        if st != 200:
            raise RuntimeError(f"{ep} failed ({st}): {out}")
        return out["docs"], out["versions"]

    def acquire_lease(self, scope: str, ttl_ms: int = 90000) -> Tuple[str, float]:
        data = json.dumps({"scope": scope, "ttl_ms": ttl_ms}).encode("utf-8")
        req = urllib.request.Request(
            self.base_url + "/turn_lease/acquire?hold=1",
            data=data,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        resp = urllib.request.urlopen(req, timeout=120.0)
        line = resp.readline().decode("utf-8").strip()
        if not line:
            resp.close()
            raise RuntimeError("lease acquire returned empty stream")
        out = json.loads(line)
        lid = out["lease_id"]
        with self._lease_lock:
            self._held_leases[(scope, lid)] = resp
        return lid, float(out.get("queue_wait_ms", 0.0))

    def release_lease(self, scope: str, lease_id: str) -> None:
        with self._lease_lock:
            held = self._held_leases.pop((scope, lease_id), None)
        try:
            self.post("/turn_lease/release", {"scope": scope, "lease_id": lease_id}, timeout=30.0)
        finally:
            if held is not None:
                try:
                    held.close()
                except Exception:
                    pass

    def meta_count(self) -> dict:
        st, out = self.get("/meta_count")
        if st != 200:
            raise RuntimeError(f"meta_count failed ({st}): {out}")
        return out


# ---------------------------------------------------------------------------
# Thread-local staging context for Mem0 VectorStoreBase
# ---------------------------------------------------------------------------

_TLS = threading.local()


def cosine_sim(a: List[float], b: List[float]) -> float:
    if not a or not b or len(a) != len(b):
        return 0.0
    dot = sum(x * y for x, y in zip(a, b))
    na = math.sqrt(sum(x * x for x in a))
    nb = math.sqrt(sum(y * y for y in b))
    if na == 0.0 or nb == 0.0:
        return 0.0
    return dot / (na * nb)


class PcdlMem0Store(VectorStoreBase):
    """
    Mem0 VectorStoreBase backed by Elasticsearch or ClickHouse via pcdld.
    Attached to both Memory.vector_store (mem0_docs) and Memory._entity_store (mem0_entities)
    so unmodified Memory.add() stages all cross-index reads and writes per turn.
    """

    def __init__(self, client: PcdlClient, collection_name: str = "mem0_docs"):
        self.client = client
        self.index = collection_name

    def create_col(self, name: str = None, vector_size: int = None, distance: str = None):
        pass

    def _observe(self, doc_id: str, doc: Optional[dict], ver: Optional[dict]):
        ctx = getattr(_TLS, "ctx", None)
        key = (self.index, doc_id)
        if ctx is not None and key not in ctx["observed"]:
            ctx["observed"][key] = {
                "exists": doc is not None,
                "rev": int(doc.get("rev", 1)) if doc is not None else None,
                "epoch": str(doc.get("epoch", "")) if doc is not None else "",
                "ver": ver,
                "doc": copy.deepcopy(doc) if doc is not None else None,
            }

    def _merged_items(self, user_id: str = "") -> List[Tuple[str, dict]]:
        ctx = getattr(_TLS, "ctx", None)
        cmode = ctx["mode"] if ctx is not None else ""
        items = self.client.list_docs(self.index, user_id=user_id, mode=cmode)
        by_id: Dict[str, dict] = {}
        for it in items:
            self._observe(it["id"], it["doc"], it["ver"])
            by_id[it["id"]] = it["doc"]
        if ctx is not None:
            for (ix, vid), sdoc in ctx["staged"].items():
                if ix != self.index:
                    continue
                if sdoc is None:
                    by_id.pop(vid, None)
                elif not user_id or sdoc.get("user_id") == user_id:
                    by_id[vid] = sdoc
        return list(by_id.items())

    def search(self, query: str, vectors: List[float] = None, top_k: int = 5, filters: Dict = None, limit: int = None, **kwargs) -> List[OutputData]:
        k = limit if limit is not None else (top_k or 5)
        uid = (filters or {}).get("user_id", "")
        scored = []
        for vid, doc in self._merged_items(user_id=uid):
            if filters:
                if any(doc.get(fk) != fv for fk, fv in filters.items() if fv is not None):
                    continue
            emb = doc.get("embedding") or []
            sc = max(0.0, cosine_sim(vectors, emb)) if (vectors and emb) else 0.5
            payload = {k2: v2 for k2, v2 in doc.items() if k2 != "embedding"}
            scored.append((sc, OutputData(id=vid, score=sc, payload=payload)))
        scored.sort(key=lambda x: x[0], reverse=True)
        return [x[1] for x in scored[:k]]

    def get(self, vector_id: str) -> Optional[OutputData]:
        ctx = getattr(_TLS, "ctx", None)
        key = (self.index, vector_id)
        if ctx is not None and key in ctx["staged"]:
            st = ctx["staged"][key]
            if st is None:
                return None
            payload = {k: v for k, v in st.items() if k != "embedding"}
            return OutputData(id=vector_id, score=1.0, payload=payload)
        use_locked = ctx["locked"] if ctx is not None else False
        use_cg = (ctx["mode"] == "cg") if ctx is not None else False
        docs, vers = self.client.mget([{"index": self.index, "id": vector_id}], locked=use_locked, cg=use_cg)
        doc, ver = docs[0], vers[0]
        if doc is None:
            self._observe(vector_id, None, ver)
            return None
        self._observe(vector_id, doc, ver)
        payload = {k: v for k, v in doc.items() if k != "embedding"}
        return OutputData(id=vector_id, score=1.0, payload=payload)

    def list(self, filters: Dict = None, top_k: int = 100, limit: int = None) -> List[List[OutputData]]:
        k = limit if limit is not None else (top_k or 100)
        uid = (filters or {}).get("user_id", "")
        out = []
        for vid, doc in self._merged_items(user_id=uid)[:k]:
            if filters:
                if any(doc.get(fk) != fv for fk, fv in filters.items() if fv is not None):
                    continue
            payload = {k2: v2 for k2, v2 in doc.items() if k2 != "embedding"}
            out.append(OutputData(id=vid, score=1.0, payload=payload))
        return [out]

    def list_cols(self):
        return [self.index]

    def insert(self, vectors: List[List[float]], payloads: List[Dict] = None, ids: List[str] = None):
        payloads = payloads or [{} for _ in vectors]
        ids = ids or [str(uuid.uuid4()) for _ in vectors]
        ctx = getattr(_TLS, "ctx", None)
        turn_tag = ctx["turn_tag"] if ctx is not None else "raw"
        for vid, vec, pay in zip(ids, vectors, payloads):
            doc = dict(pay)
            doc["embedding"] = vec
            doc["rev"] = 1
            doc["epoch"] = str(uuid.uuid4())
            doc["chain"] = [turn_tag]
            key = (self.index, vid)
            if ctx is not None:
                if key not in ctx["observed"]:
                    ctx["observed"][key] = {"exists": False, "rev": None, "epoch": "", "ver": {"seq_no": 0, "primary_term": 0}, "doc": None}
                ctx["staged"][key] = doc
                ctx["events"].append(("ADD", self.index, vid, doc.get("data", ""), list(doc.get("linked_memory_ids") or [])))
            else:
                self.client.post("/raw_seq", {"mode": "unprotected", "ops": [{"kind": "put", "index": self.index, "id": vid, "doc": doc}]})

    def update(self, vector_id: str, vector: List[float] = None, payload: Dict = None):
        ctx = getattr(_TLS, "ctx", None)
        turn_tag = ctx["turn_tag"] if ctx is not None else "raw"
        key = (self.index, vector_id)
        cur_doc = None
        if ctx is not None and key in ctx["staged"] and ctx["staged"][key] is not None:
            cur_doc = copy.deepcopy(ctx["staged"][key])
        elif ctx is not None and key in ctx["observed"] and ctx["observed"][key]["doc"] is not None:
            cur_doc = copy.deepcopy(ctx["observed"][key]["doc"])
        else:
            use_locked = ctx["locked"] if ctx is not None else False
            use_cg = (ctx["mode"] == "cg") if ctx is not None else False
            docs, vers = self.client.mget([{"index": self.index, "id": vector_id}], locked=use_locked, cg=use_cg)
            cur_doc = docs[0] or {}
            self._observe(vector_id, docs[0], vers[0])
        new_doc = dict(cur_doc or {})
        prev_rev = int(new_doc.get("rev", 0))
        prev_chain = list(new_doc.get("chain") or [])
        if payload:
            new_doc.update(payload)
        if vector is not None:
            new_doc["embedding"] = vector
        new_doc["rev"] = prev_rev + 1
        new_doc["epoch"] = str(uuid.uuid4())
        if turn_tag not in prev_chain:
            prev_chain.append(turn_tag)
        new_doc["chain"] = prev_chain
        if ctx is not None:
            ctx["staged"][key] = new_doc
            ctx["events"].append(("UPDATE", self.index, vector_id, new_doc.get("data", ""), list(new_doc.get("linked_memory_ids") or [])))
        else:
            self.client.post("/raw_seq", {"mode": "unprotected", "ops": [{"kind": "put", "index": self.index, "id": vector_id, "doc": new_doc}]})

    def delete(self, vector_id: str):
        ctx = getattr(_TLS, "ctx", None)
        key = (self.index, vector_id)
        if ctx is not None:
            if key not in ctx["observed"]:
                docs, vers = self.client.mget([{"index": self.index, "id": vector_id}], locked=ctx["locked"], cg=(ctx["mode"] == "cg"))
                self._observe(vector_id, docs[0], vers[0])
            ctx["staged"][key] = None
            ctx["events"].append(("DELETE", self.index, vector_id, "", []))
        else:
            self.client.post("/raw_seq", {"mode": "unprotected", "ops": [{"kind": "delete", "index": self.index, "id": vector_id}]})

    def delete_col(self):
        pass

    def col_info(self):
        return {"name": self.index}

    def reset(self):
        pass


def make_mem0(pcdl_client: PcdlClient, api_key: str, base_url: str, model: str, embed_model: str, tmp_dir: str) -> Memory:
    """
    Instantiate upstream Mem0 (LLM + embedder + spaCy entity extraction) and attach PcdlMem0Store
    to both vector_store (mem0_docs) and _entity_store (mem0_entities).
    """
    cfg_dict = {
        "vector_store": {
            "provider": "qdrant",
            "config": {
                "collection_name": "mem0_dummy",
                "path": tmp_dir,
                "embedding_model_dims": 1536,
            },
        },
        "llm": {
            "provider": "openai",
            "config": {
                "model": model,
                "api_key": api_key,
                "openai_base_url": base_url,
                "temperature": 0.0,
            },
        },
        "embedder": {
            "provider": "openai",
            "config": {
                "model": embed_model,
                "api_key": api_key,
                "openai_base_url": base_url,
                "embedding_dims": 1536,
            },
        },
        "history_db_path": os.path.join(tmp_dir, "hist.db"),
        "version": "v1.1",
    }
    m = Memory.from_config(cfg_dict)
    m.vector_store = PcdlMem0Store(pcdl_client, "mem0_docs")
    m._entity_store = PcdlMem0Store(pcdl_client, "mem0_entities")
    return m


# ---------------------------------------------------------------------------
# Workload 1: Real Mem0 Multi-Agent Shared Workspace Memory + Entity Graph
# ---------------------------------------------------------------------------

MEM0_SLOTS = [
    ("deployment city", ["Tokyo", "Frankfurt", "Seoul", "Austin"]),
    ("analytics engine", ["ClickHouse", "Elasticsearch", "PostgreSQL", "DuckDB"]),
    ("cloud provider", ["Google Cloud", "Amazon Web Services", "Microsoft Azure", "Oracle Cloud"]),
    ("backend runtime", ["Rust", "Python", "Go", "TypeScript"]),
]


def run_mem0_experiment(
    pcdl: PcdlClient,
    engine: str,
    mode: str,
    api_key: str,
    base_url: str,
    model: str,
    embed_model: str,
    seed: int,
    users: int = 4,
    workers: int = 6,
    turns_per_worker: int = 4,
    fail_p: float = 0.15,
) -> dict:
    rng = random.Random(seed * 1009 + 17)
    pcdl.reset(["mem0_docs", "mem0_entities", "mem0_hist"], vector_dims=1536)

    oai = OpenAI(api_key=api_key, base_url=base_url)
    seed_texts = [
        "Our Tokyo cluster runs ClickHouse on Google Cloud.",
        "Our Frankfurt service runs Python on Amazon Web Services.",
    ]
    emb_resp = oai.embeddings.create(model=embed_model, input=seed_texts)
    seed_vecs = [d.embedding for d in emb_resp.data]

    init_writes = []
    for u in range(users):
        uid = f"workspace_{u}"
        s_ids = []
        for s_idx, (txt, vec) in enumerate(zip(seed_texts, seed_vecs)):
            mid = f"seed_{u}_{s_idx}"
            s_ids.append(mid)
            doc = {
                "user_id": uid,
                "data": txt,
                "embedding": vec,
                "rev": 1,
                "epoch": f"seed-ep-{u}-{s_idx}",
                "chain": ["seed"],
            }
            init_writes.append({"index": "mem0_docs", "id": mid, "doc": doc})
        init_writes.append({
            "index": "mem0_hist",
            "id": f"manifest_{uid}",
            "doc": {
                "user_id": uid,
                "kind": "manifest",
                "doc_ids": s_ids,
                "ent_ids": [],
                "expected_chains": {f"mem0_docs/{mid}": ["seed"] for mid in s_ids},
                "rev": 1,
                "epoch": f"seed-man-{u}",
            },
        })

    seed_ep = "/cg_txn" if mode == "cg" else "/txn"
    st, out = pcdl.post(seed_ep, {"txn_id": f"seed-mem0-{seed}", "writes": init_writes})
    if st != 200:
        raise RuntimeError(f"seed txn failed: {out}")

    audit_lock = threading.Lock()
    committed_turns_log: List[Tuple[str, Dict[Tuple[str, str], Optional[dict]]]] = []
    aborted_turn_tags: set = set()

    stop_probe = threading.Event()
    fractured_reads = 0

    def reader_probe():
        nonlocal fractured_reads
        use_locked = mode in ("pcdl", "pcdl_queue")
        use_cg = mode == "cg"
        while not stop_probe.is_set():
            try:
                u = random.randrange(users)
                uid = f"workspace_{u}"
                mdocs, _ = pcdl.mget([{"index": "mem0_hist", "id": f"manifest_{uid}"}], locked=use_locked, cg=use_cg)
                manifest = mdocs[0]
                if manifest:
                    dids = manifest.get("doc_ids") or []
                    eids = manifest.get("ent_ids") or []
                    exp_chains = manifest.get("expected_chains") or {}
                    refs = (
                        [{"index": "mem0_hist", "id": f"manifest_{uid}"}]
                        + [{"index": "mem0_docs", "id": vid} for vid in dids]
                        + [{"index": "mem0_entities", "id": eid} for eid in eids]
                    )
                    rdocs, _ = pcdl.mget(refs, locked=use_locked, cg=use_cg)
                    m2 = rdocs[0]
                    if m2 and m2.get("epoch") == manifest.get("epoch"):
                        doc_slice = rdocs[1:1 + len(dids)]
                        ent_slice = rdocs[1 + len(dids):]
                        live_doc_set = set()
                        bad = False
                        for vid, d in zip(dids, doc_slice):
                            if d is None or not set(exp_chains.get(f"mem0_docs/{vid}", [])).issubset(set(d.get("chain") or [])):
                                bad = True
                                break
                            live_doc_set.add(vid)
                        if not bad:
                            for eid, ed in zip(eids, ent_slice):
                                if ed is None or not set(exp_chains.get(f"mem0_entities/{eid}", [])).issubset(set(ed.get("chain") or [])):
                                    bad = True
                                    break
                                if not set(ed.get("linked_memory_ids") or []).issubset(live_doc_set):
                                    bad = True
                                    break
                        if bad:
                            fractured_reads += 1
            except Exception:
                pass
            time.sleep(0.05)

    probe_th = threading.Thread(target=reader_probe, daemon=True)
    probe_th.start()

    seq_counter = 0
    seq_lock = threading.Lock()

    def next_seq() -> int:
        nonlocal seq_counter
        with seq_lock:
            seq_counter += 1
            return seq_counter

    turn_lats = []
    commit_lats = []
    queue_lats = []
    committed_turns = 0
    aborted_turns = 0
    recon_retries = 0
    llm_attempts = 0
    stats_lock = threading.Lock()

    tasks = []
    for w in range(workers):
        for t in range(turns_per_worker):
            u = rng.randrange(users)
            s1, s2, s3 = rng.sample(MEM0_SLOTS, 3)
            v1 = rng.choice(s1[1])
            v2 = rng.choice(s2[1])
            v3 = rng.choice(s3[1])
            inject_fail = rng.random() < fail_p
            msg = (
                f"Workspace status update: our {s1[0]} is {v1}, "
                f"our {s2[0]} is {v2}, and our {s3[0]} is {v3}."
            )
            tasks.append((w, t, f"workspace_{u}", msg, inject_fail))

    shared_tmp = tempfile.mkdtemp(prefix=f"mem0_qdrant_{seed}_")
    mem: Optional[Memory] = None

    def worker_fn(worker_id: int):
        nonlocal committed_turns, aborted_turns, recon_retries, llm_attempts
        my_tasks = [x for x in tasks if x[0] == worker_id]
        use_locked = mode in ("pcdl", "pcdl_queue")
        use_cg = mode == "cg"

        for _, t_idx, uid, msg, inject_fail in my_tasks:
            t_start = time.perf_counter()
            max_attempts = 8 if mode in ("pcdl", "pcdl_queue", "cg", "cw_retry") else 1
            success = False
            c_ms_total = 0.0
            q_ms = 0.0
            lease_id = ""
            scope = f"mem0/{uid}"
            if mode == "pcdl_queue":
                lease_id, q_ms = pcdl.acquire_lease(scope)

            try:
                for attempt in range(max_attempts):
                    if attempt > 0:
                        time.sleep(random.uniform(0.02, 0.08))
                    with stats_lock:
                        llm_attempts += 1
                    turn_tag = f"T_{worker_id}_{t_idx}_a{attempt}"
                    man_docs, man_vers = pcdl.mget([{"index": "mem0_hist", "id": f"manifest_{uid}"}], locked=use_locked, cg=use_cg)
                    cur_man = man_docs[0] or {"doc_ids": [], "ent_ids": [], "expected_chains": {}, "rev": 0, "epoch": ""}
                    cur_man_ver = man_vers[0]
                    cur_man_rev = int(cur_man.get("rev", 0))
                    cur_man_epoch = str(cur_man.get("epoch", ""))

                    _TLS.ctx = {"turn_tag": turn_tag, "mode": mode, "locked": use_locked, "observed": {}, "staged": {}, "events": []}
                    try:
                        mem.add([{"role": "user", "content": msg}], user_id=uid)
                        ctx = _TLS.ctx
                    finally:
                        _TLS.ctx = None

                    staged: Dict[Tuple[str, str], Optional[dict]] = ctx["staged"]
                    observed: Dict[Tuple[str, str], dict] = ctx["observed"]
                    events = ctx["events"]

                    if not staged:
                        success = True
                        break

                    seq = next_seq()
                    hist_id = f"h_{seed}_{worker_id}_{t_idx}_{attempt}"
                    hist_doc = {
                        "user_id": uid,
                        "kind": "event",
                        "man_rev": cur_man_rev + 1,
                        "seq": seq,
                        "turn_tag": turn_tag,
                        "events": [{"op": op, "index": ix, "id": vid, "data": txt, "links": lnks} for (op, ix, vid, txt, lnks) in events],
                    }
                    new_docs_set = set(cur_man.get("doc_ids") or [])
                    new_ents_set = set(cur_man.get("ent_ids") or [])
                    new_chains = {k2: list(v2) for k2, v2 in (cur_man.get("expected_chains") or {}).items()}
                    for (ix, vid), doc in staged.items():
                        full_k = f"{ix}/{vid}"
                        target_set = new_docs_set if ix == "mem0_docs" else new_ents_set
                        if doc is None:
                            target_set.discard(vid)
                            new_chains.pop(full_k, None)
                        else:
                            target_set.add(vid)
                            new_chains[full_k] = list(doc.get("chain") or [])
                    new_man = {
                        "user_id": uid,
                        "kind": "manifest",
                        "doc_ids": sorted(new_docs_set),
                        "ent_ids": sorted(new_ents_set),
                        "expected_chains": new_chains,
                        "rev": cur_man_rev + 1,
                        "epoch": str(uuid.uuid4()),
                    }

                    if mode in ("pcdl", "pcdl_queue", "cg"):
                        expect_map = {f"mem0_hist/manifest_{uid}": {"exists": True, "rev": cur_man_rev, "epoch": cur_man_epoch}}
                        reads = [{"index": "mem0_hist", "id": f"manifest_{uid}"}]
                        for (ix, vid), obs in observed.items():
                            full_k = f"{ix}/{vid}"
                            if obs["exists"]:
                                reads.append({"index": ix, "id": vid})
                                expect_map[full_k] = {"exists": True, "rev": obs["rev"], "epoch": obs["epoch"]}
                            else:
                                expect_map[full_k] = {"exists": False}
                        writes = [{"index": ix, "id": vid, "doc": doc} for (ix, vid), doc in staged.items()]
                        writes.append({"index": "mem0_hist", "id": hist_id, "doc": hist_doc})
                        writes.append({"index": "mem0_hist", "id": f"manifest_{uid}", "doc": new_man})

                        do_abort = inject_fail and attempt == 0 and len(writes) >= 2
                        ep = "/cg_txn" if mode == "cg" else "/txn"
                        st, resp = pcdl.post(ep, {
                            "txn_id": f"mem0-{mode}-{seed}-{worker_id}-{t_idx}-{attempt}",
                            "reads": reads,
                            "expect": expect_map,
                            "writes": writes,
                            "abort_midway": do_abort,
                        })
                        c_ms_total += float(resp.get("commit_ms", 0.0))
                        if st == 200 and resp.get("committed"):
                            with audit_lock:
                                committed_turns_log.append((turn_tag, staged))
                            success = True
                            break
                        elif st == 409 and resp.get("stale_recon"):
                            with audit_lock:
                                aborted_turn_tags.add(turn_tag)
                            with stats_lock:
                                recon_retries += 1
                            continue
                        else:
                            with audit_lock:
                                aborted_turn_tags.add(turn_tag)
                            break

                    elif mode == "cw_retry":
                        ops = []
                        for (ix, vid), doc in staged.items():
                            obs = observed.get((ix, vid))
                            ver = obs["ver"] if obs else {"seq_no": 0, "primary_term": 0}
                            if doc is None:
                                ops.append({"kind": "delete_if", "index": ix, "id": vid, "ver": ver})
                            elif obs and obs["exists"]:
                                ops.append({"kind": "put_if", "index": ix, "id": vid, "doc": doc, "ver": ver})
                            else:
                                ops.append({"kind": "create", "index": ix, "id": vid, "doc": doc})
                        ops.append({"kind": "put_if", "index": "mem0_hist", "id": f"manifest_{uid}", "doc": new_man, "ver": cur_man_ver})
                        ops.append({"kind": "create", "index": "mem0_hist", "id": hist_id, "doc": hist_doc})
                        fail_at = 1 if (inject_fail and attempt == 0 and len(ops) >= 2) else 0
                        st, resp = pcdl.post("/raw_seq", {"mode": "cw_retry", "ops": ops, "fail_after_op": fail_at})
                        c_ms_total += float(resp.get("write_ms", 0.0))
                        if st == 200:
                            with audit_lock:
                                committed_turns_log.append((turn_tag, staged))
                            success = True
                            break
                        elif resp.get("conflict"):
                            with audit_lock:
                                aborted_turn_tags.add(turn_tag)
                            with stats_lock:
                                recon_retries += 1
                            continue
                        else:
                            with audit_lock:
                                aborted_turn_tags.add(turn_tag)
                            break

                    else:  # unprotected: follows Memory.add() Phase 6 (mem0_docs) -> Phase 7 (mem0_entities) -> history
                        ops = []
                        for (ix, vid), doc in staged.items():
                            if doc is None:
                                ops.append({"kind": "delete", "index": ix, "id": vid})
                            else:
                                ops.append({"kind": "put", "index": ix, "id": vid, "doc": doc})
                        ops.append({"kind": "put", "index": "mem0_hist", "id": hist_id, "doc": hist_doc})
                        ops.append({"kind": "put", "index": "mem0_hist", "id": f"manifest_{uid}", "doc": new_man})
                        fail_at = 1 if (inject_fail and len(ops) >= 2) else 0
                        st, resp = pcdl.post("/raw_seq", {"mode": "unprotected", "ops": ops, "fail_after_op": fail_at})
                        c_ms_total += float(resp.get("write_ms", 0.0))
                        if st == 200:
                            with audit_lock:
                                committed_turns_log.append((turn_tag, staged))
                            success = True
                        else:
                            with audit_lock:
                                aborted_turn_tags.add(turn_tag)
                        break
            finally:
                if lease_id:
                    pcdl.release_lease(scope, lease_id)

            t_ms = (time.perf_counter() - t_start) * 1000.0
            with stats_lock:
                if success:
                    committed_turns += 1
                    turn_lats.append(t_ms)
                    commit_lats.append(c_ms_total)
                    queue_lats.append(q_ms)
                else:
                    aborted_turns += 1

    try:
        mem = make_mem0(pcdl, api_key, base_url, model, embed_model, shared_tmp)
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
            futs = [ex.submit(worker_fn, w) for w in range(workers)]
            for f in futs:
                f.result()
    finally:
        stop_probe.set()
        probe_th.join(timeout=2.0)
        shutil.rmtree(shared_tmp, ignore_errors=True)

    # Deterministic post-run audit across mem0_docs, mem0_entities, and mem0_hist:
    final_docs = {it["id"]: it["doc"] for it in pcdl.list_docs("mem0_docs", mode=mode)}
    final_ents = {it["id"]: it["doc"] for it in pcdl.list_docs("mem0_entities", mode=mode)}
    final_by_key: Dict[Tuple[str, str], dict] = {}
    for vid, d in final_docs.items():
        final_by_key[("mem0_docs", vid)] = d
    for eid, d in final_ents.items():
        final_by_key[("mem0_entities", eid)] = d
    hist_items = pcdl.list_docs("mem0_hist", mode=mode)

    # 1. Lost updates (e.g., concurrent overwrite of linked_memory_ids on shared entity docs in mem0_entities)
    committed_deletes = set()
    committed_writes: Dict[Tuple[str, str], set] = {}
    for ttag, st_map in committed_turns_log:
        for k_pair, doc in st_map.items():
            if doc is None:
                committed_deletes.add(k_pair)
            else:
                committed_writes.setdefault(k_pair, set()).add(ttag)

    lost_updates = 0
    for k_pair, expected_tags in committed_writes.items():
        if k_pair in committed_deletes:
            continue
        if k_pair not in final_by_key:
            lost_updates += len(expected_tags)
        else:
            actual_chain = set(final_by_key[k_pair].get("chain") or [])
            lost_updates += len(expected_tags - actual_chain)

    # 2. Partial / uncommitted writes & broken entity->memory referential links
    partial_writes = 0
    for k_pair, doc in final_by_key.items():
        for ttag in (doc.get("chain") or []):
            if ttag in aborted_turn_tags:
                partial_writes += 1
    for eid, edoc in final_ents.items():
        for mid in (edoc.get("linked_memory_ids") or []):
            if mid not in final_docs:
                partial_writes += 1

    # 3. Store vs. in-engine mem0_hist event log divergence
    event_items = [h for h in hist_items if h["doc"].get("kind") == "event"]
    hist_replayed: Dict[Tuple[str, str], Tuple[str, Tuple[str, ...]]] = {
        ("mem0_docs", f"seed_{u}_{s_idx}"): (seed_texts[s_idx], ())
        for u in range(users) for s_idx in range(len(seed_texts))
    }
    for h in sorted(event_items, key=lambda x: (x["doc"].get("user_id", ""), int(x["doc"].get("man_rev", 0)), int(x["doc"].get("seq", 0)))):
        for ev in h["doc"].get("events", []):
            kp = (ev["index"], ev["id"])
            if ev["op"] == "DELETE":
                hist_replayed.pop(kp, None)
            else:
                hist_replayed[kp] = (ev["data"], tuple(sorted(ev.get("links") or [])))
    hist_mismatches = 0
    for kp in set(final_by_key.keys()) | set(hist_replayed.keys()):
        d = final_by_key.get(kp)
        in_store = (d.get("data", ""), tuple(sorted(d.get("linked_memory_ids") or []))) if d is not None else None
        in_hist = hist_replayed.get(kp)
        if in_store != in_hist:
            hist_mismatches += 1

    meta = pcdl.meta_count()
    mean_turn = statistics.mean(turn_lats) if turn_lats else 0.0
    mean_commit = statistics.mean(commit_lats) if commit_lats else 0.0
    anomalies = lost_updates + partial_writes + hist_mismatches

    return {
        "framework": "mem0",
        "engine": engine,
        "mode": mode,
        "seed": seed,
        "committed_turns": committed_turns,
        "aborted_turns": aborted_turns,
        "recon_retries": recon_retries,
        "lost_updates": lost_updates,
        "partial_writes": partial_writes,
        "hist_mismatches": hist_mismatches,
        "anomalies": anomalies,
        "fractured_reads": fractured_reads,
        "violated": int(anomalies > 0 or fractured_reads > 0),
        "active_records_left": meta["active_records"],
        "mean_turn_ms": round(mean_turn, 2),
        "p95_turn_ms": round(sorted(turn_lats)[int(0.95 * (len(turn_lats) - 1))], 2) if turn_lats else 0.0,
        "mean_commit_ms": round(mean_commit, 2),
        "mean_queue_ms": round(statistics.mean(queue_lats), 2) if queue_lats else 0.0,
        "llm_attempts": llm_attempts,
        "commit_share_pct": round(100.0 * mean_commit / mean_turn, 2) if mean_turn > 0 else 0.0,
    }


# ---------------------------------------------------------------------------
# Workload 2: Letta (MemGPT) Two-Tool Core + Archival Memory Eviction
# ---------------------------------------------------------------------------

LETTA_BUILTINS = [
    {
        "type": "function",
        "function": {
            "name": "archival_memory_insert",
            "description": "Insert evicted fact line(s) verbatim (keeping [Fk] tags) into long-term Archival Memory.",
            "parameters": {
                "type": "object",
                "properties": {
                    "content": {
                        "type": "string",
                        "description": "Verbatim fact line(s) evicted from Core Memory, preserving their [Fk] tags.",
                    }
                },
                "required": ["content"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "core_memory_replace",
            "description": "Replace old line(s) in a Core Memory block with updated content.",
            "parameters": {
                "type": "object",
                "properties": {
                    "label": {"type": "string", "enum": ["task"]},
                    "old_content": {
                        "type": "string",
                        "description": "Exact line being evicted from the Core Memory block.",
                    },
                    "new_content": {
                        "type": "string",
                        "description": "New [Fk] fact line replacing the evicted entry in Core Memory.",
                    },
                },
                "required": ["label", "old_content", "new_content"],
            },
        },
    },
]

FACT_ID_RE = re.compile(r"\[(F\d+)\]")


def extract_fact_ids(text: str) -> List[str]:
    return sorted(set(FACT_ID_RE.findall(text or "")))


def run_letta_experiment(
    pcdl: PcdlClient,
    engine: str,
    mode: str,
    api_key: str,
    base_url: str,
    model: str,
    embed_model: str,
    seed: int,
    agents: int = 4,
    workers: int = 6,
    turns_per_worker: int = 4,
    fail_p: float = 0.15,
) -> dict:
    rng = random.Random(seed * 2003 + 31)
    pcdl.reset(["letta_core", "letta_archival", "letta_recall"], vector_dims=1536)
    oai = OpenAI(api_key=api_key, base_url=base_url)

    init_writes = []
    expected_facts: Dict[str, set] = {}
    fact_lock = threading.Lock()
    next_fact_num: Dict[str, int] = {}

    for a in range(agents):
        aid = f"agent_{a}"
        lines = [
            f"[F1] {aid} primary language is Go.",
            f"[F2] {aid} cluster runs on 3 nodes.",
            f"[F3] {aid} backup schedule is daily at 02:00 UTC.",
            f"[F4] {aid} alert channel is #ops-oncall.",
        ]
        init_writes.append({
            "index": "letta_core",
            "id": aid,
            "doc": {"user_id": aid, "core_text": "\n".join(lines), "arch_ids": [], "rev": 1, "epoch": f"seed-l-{a}", "chain": ["seed"]},
        })
        expected_facts[aid] = {"F1", "F2", "F3", "F4"}
        next_fact_num[aid] = 5

    seed_ep = "/cg_txn" if mode == "cg" else "/txn"
    st, out = pcdl.post(seed_ep, {"txn_id": f"seed-letta-{seed}", "writes": init_writes})
    if st != 200:
        raise RuntimeError(f"seed letta failed: {out}")

    stop_probe = threading.Event()
    fractured_reads = 0

    def reader_probe():
        nonlocal fractured_reads
        use_locked = mode in ("pcdl", "pcdl_queue")
        use_cg = mode == "cg"
        while not stop_probe.is_set():
            try:
                a = random.randrange(agents)
                aid = f"agent_{a}"
                cdocs, _ = pcdl.mget([{"index": "letta_core", "id": aid}], locked=use_locked, cg=use_cg)
                cdoc = cdocs[0]
                if cdoc:
                    arch_ids = cdoc.get("arch_ids") or []
                    refs = [{"index": "letta_core", "id": aid}] + [{"index": "letta_archival", "id": x} for x in arch_ids]
                    rdocs, _ = pcdl.mget(refs, locked=use_locked, cg=use_cg)
                    c2 = rdocs[0]
                    if c2 and c2.get("epoch") == cdoc.get("epoch"):
                        c_ids = set(extract_fact_ids(c2.get("core_text", "")))
                        a_ids = set()
                        missing_arch = False
                        for ad in rdocs[1:]:
                            if ad is None:
                                missing_arch = True
                                break
                            a_ids.update(extract_fact_ids(ad.get("passage", "")))
                        if missing_arch or (c_ids & a_ids) or not {"F1", "F2", "F3", "F4"}.issubset(c_ids | a_ids):
                            fractured_reads += 1
            except Exception:
                pass
            time.sleep(0.05)

    probe_th = threading.Thread(target=reader_probe, daemon=True)
    probe_th.start()

    tasks = []
    for w in range(workers):
        for t in range(turns_per_worker):
            a = rng.randrange(agents)
            inject_fail = rng.random() < fail_p
            topic = rng.choice([
                "retention policy is 90 days",
                "read timeout is 500 ms",
                "TLS 1.3 is mandatory",
                "canary traffic share is 5%",
                "region failover target is us-east-2",
            ])
            tasks.append((w, t, f"agent_{a}", topic, inject_fail))

    turn_lats = []
    commit_lats = []
    queue_lats = []
    committed_turns = 0
    aborted_turns = 0
    recon_retries = 0
    llm_attempts = 0
    stats_lock = threading.Lock()

    def alloc_fact_id(aid: str) -> str:
        with fact_lock:
            n = next_fact_num[aid]
            next_fact_num[aid] = n + 1
            return f"F{n}"

    def worker_fn(worker_id: int):
        nonlocal committed_turns, aborted_turns, recon_retries, llm_attempts
        my_tasks = [x for x in tasks if x[0] == worker_id]
        use_locked = mode in ("pcdl", "pcdl_queue")
        use_cg = mode == "cg"

        for _, t_idx, aid, topic, inject_fail in my_tasks:
            fid = alloc_fact_id(aid)
            new_fact_line = f"[{fid}] {aid} {topic}."
            t_start = time.perf_counter()
            max_attempts = 8 if mode in ("pcdl", "pcdl_queue", "cg", "cw_retry") else 1
            success = False
            c_ms_total = 0.0
            q_ms = 0.0
            lease_id = ""
            scope = f"letta/{aid}"
            if mode == "pcdl_queue":
                lease_id, q_ms = pcdl.acquire_lease(scope)

            try:
                for attempt in range(max_attempts):
                    if attempt > 0:
                        time.sleep(random.uniform(0.02, 0.08))
                    with stats_lock:
                        llm_attempts += 1
                    turn_tag = f"L_{worker_id}_{t_idx}_a{attempt}"
                    docs, vers = pcdl.mget([{"index": "letta_core", "id": aid}], locked=use_locked, cg=use_cg)
                    core_doc, core_ver = docs[0], vers[0]
                    core_text = core_doc.get("core_text", "")
                    core_rev = int(core_doc.get("rev", 1))
                    core_epoch = str(core_doc.get("epoch", ""))
                    core_lines = [ln for ln in core_text.splitlines() if ln.strip()]

                    prompt = (
                        f"Letta Core Memory block `task` (capacity 4 lines) for {aid}:\n{core_text}\n\n"
                        f"Incoming observation: `{new_fact_line}`\n"
                        f"In this single turn, call BOTH `archival_memory_insert` (moving the oldest line "
                        f"`{core_lines[0]}` verbatim into Archival Memory) AND `core_memory_replace` "
                        f"(replacing `old_content` = `{core_lines[0]}` with `new_content` = `{new_fact_line}` "
                        f"in block `task`)."
                    )
                    resp_llm = oai.chat.completions.create(
                        model=model,
                        temperature=0.0,
                        messages=[{"role": "user", "content": prompt}],
                        tools=LETTA_BUILTINS,
                        parallel_tool_calls=True,
                    )
                    tcalls = resp_llm.choices[0].message.tool_calls or []

                    arch_content = None
                    old_line = None
                    rep_line = None
                    for tc in tcalls:
                        fn = tc.function.name
                        fargs = json.loads(tc.function.arguments or "{}")
                        if fn == "archival_memory_insert":
                            arch_content = fargs.get("content", "")
                        elif fn == "core_memory_replace":
                            old_line = fargs.get("old_content", "")
                            rep_line = fargs.get("new_content", "")

                    # Validate exact substring match on core_memory_replace (standard Letta tool rule)
                    if not old_line or old_line not in core_text:
                        old_line = core_lines[0]
                    if not arch_content or not extract_fact_ids(arch_content):
                        arch_content = old_line
                    if not rep_line or f"[{fid}]" not in rep_line:
                        rep_line = new_fact_line

                    new_core_text = core_text.replace(old_line, rep_line, 1)
                    emb = oai.embeddings.create(model=embed_model, input=arch_content).data[0].embedding

                    arch_id = f"arch_{seed}_{worker_id}_{t_idx}_{attempt}"
                    rec_id = f"rec_{seed}_{worker_id}_{t_idx}_{attempt}"
                    prev_chain = list(core_doc.get("chain") or []) + [turn_tag]
                    prev_archs = list(core_doc.get("arch_ids") or []) + [arch_id]
                    new_core_doc = {"user_id": aid, "core_text": new_core_text, "arch_ids": prev_archs, "rev": core_rev + 1, "epoch": str(uuid.uuid4()), "chain": prev_chain}
                    arch_doc = {"user_id": aid, "passage": arch_content, "embedding": emb, "rev": 1, "turn_tag": turn_tag}
                    rec_doc = {"user_id": aid, "added_fact": fid, "arch_id": arch_id, "turn_tag": turn_tag, "rev": 1}

                    if mode in ("pcdl", "pcdl_queue", "cg"):
                        do_abort = inject_fail and attempt == 0
                        ep = "/cg_txn" if mode == "cg" else "/txn"
                        st, r_txn = pcdl.post(ep, {
                            "txn_id": f"letta-{mode}-{seed}-{worker_id}-{t_idx}-{attempt}",
                            "reads": [{"index": "letta_core", "id": aid}],
                            "expect": {
                                f"letta_core/{aid}": {"exists": True, "rev": core_rev, "epoch": core_epoch},
                                f"letta_archival/{arch_id}": {"exists": False},
                            },
                            "writes": [
                                {"index": "letta_core", "id": aid, "doc": new_core_doc},
                                {"index": "letta_archival", "id": arch_id, "doc": arch_doc},
                                {"index": "letta_recall", "id": rec_id, "doc": rec_doc},
                            ],
                            "abort_midway": do_abort,
                        })
                        c_ms_total += float(r_txn.get("commit_ms", 0.0))
                        if st == 200 and r_txn.get("committed"):
                            with fact_lock:
                                expected_facts[aid].add(fid)
                            success = True
                            break
                        elif st == 409 and r_txn.get("stale_recon"):
                            with stats_lock:
                                recon_retries += 1
                            continue
                        else:
                            break

                    elif mode == "cw_retry":
                        ops = [
                            {"kind": "create", "index": "letta_archival", "id": arch_id, "doc": arch_doc},
                            {"kind": "put_if", "index": "letta_core", "id": aid, "doc": new_core_doc, "ver": core_ver},
                            {"kind": "create", "index": "letta_recall", "id": rec_id, "doc": rec_doc},
                        ]
                        fail_at = 1 if (inject_fail and attempt == 0) else 0
                        st, r_raw = pcdl.post("/raw_seq", {"mode": "cw_retry", "ops": ops, "fail_after_op": fail_at})
                        c_ms_total += float(r_raw.get("write_ms", 0.0))
                        if st == 200:
                            with fact_lock:
                                expected_facts[aid].add(fid)
                            success = True
                            break
                        elif r_raw.get("conflict"):
                            with stats_lock:
                                recon_retries += 1
                            continue
                        else:
                            break

                    else:  # unprotected
                        ops = [
                            {"kind": "put", "index": "letta_core", "id": aid, "doc": new_core_doc},
                            {"kind": "put", "index": "letta_archival", "id": arch_id, "doc": arch_doc},
                            {"kind": "put", "index": "letta_recall", "id": rec_id, "doc": rec_doc},
                        ]
                        fail_at = 1 if inject_fail else 0
                        st, r_raw = pcdl.post("/raw_seq", {"mode": "unprotected", "ops": ops, "fail_after_op": fail_at})
                        c_ms_total += float(r_raw.get("write_ms", 0.0))
                        if st == 200:
                            with fact_lock:
                                expected_facts[aid].add(fid)
                            success = True
                        break
            finally:
                if lease_id:
                    pcdl.release_lease(scope, lease_id)

            t_ms = (time.perf_counter() - t_start) * 1000.0
            with stats_lock:
                if success:
                    committed_turns += 1
                    turn_lats.append(t_ms)
                    commit_lats.append(c_ms_total)
                    queue_lats.append(q_ms)
                else:
                    aborted_turns += 1

    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(worker_fn, w) for w in range(workers)]
        for f in futs:
            f.result()

    stop_probe.set()
    probe_th.join(timeout=2.0)

    cores = {it["id"]: it["doc"] for it in pcdl.list_docs("letta_core", mode=mode)}
    archs = pcdl.list_docs("letta_archival", mode=mode)

    missing_facts = 0
    duplicate_tier_facts = 0
    uncommitted_leaks = 0

    for a in range(agents):
        aid = f"agent_{a}"
        c_ids = set(extract_fact_ids(cores.get(aid, {}).get("core_text", "")))
        a_ids = set()
        for it in archs:
            if it["doc"].get("user_id") == aid:
                a_ids.update(extract_fact_ids(it["doc"].get("passage", "")))
        exp = expected_facts[aid]
        present = c_ids | a_ids
        missing_facts += len(exp - present)
        duplicate_tier_facts += len(c_ids & a_ids)
        uncommitted_leaks += len(present - exp)

    meta = pcdl.meta_count()
    mean_turn = statistics.mean(turn_lats) if turn_lats else 0.0
    mean_commit = statistics.mean(commit_lats) if commit_lats else 0.0
    anomalies = missing_facts + duplicate_tier_facts + uncommitted_leaks

    return {
        "framework": "letta",
        "engine": engine,
        "mode": mode,
        "seed": seed,
        "committed_turns": committed_turns,
        "aborted_turns": aborted_turns,
        "recon_retries": recon_retries,
        "missing_facts": missing_facts,
        "duplicate_tier_facts": duplicate_tier_facts,
        "uncommitted_leaks": uncommitted_leaks,
        "anomalies": anomalies,
        "fractured_reads": fractured_reads,
        "violated": int(anomalies > 0 or fractured_reads > 0),
        "active_records_left": meta["active_records"],
        "mean_turn_ms": round(mean_turn, 2),
        "p95_turn_ms": round(sorted(turn_lats)[int(0.95 * (len(turn_lats) - 1))], 2) if turn_lats else 0.0,
        "mean_commit_ms": round(mean_commit, 2),
        "mean_queue_ms": round(statistics.mean(queue_lats), 2) if queue_lats else 0.0,
        "llm_attempts": llm_attempts,
        "commit_share_pct": round(100.0 * mean_commit / mean_turn, 2) if mean_turn > 0 else 0.0,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pcdld", default="http://127.0.0.1:18080")
    ap.add_argument("--engine", required=True, choices=["es", "ch"])
    ap.add_argument("--out", required=True, help="JSONL output file")
    ap.add_argument("--start-seed", type=int, default=1)
    ap.add_argument("--seeds", type=int, default=5)
    ap.add_argument("--modes", default="", help="comma-separated modes override")
    ap.add_argument("--base-url", default=os.environ.get("OPENAI_BASE_URL", ""), help="OpenAI-compatible base URL")
    ap.add_argument("--model", default="", help="chat model (default: gpt-4o-mini, or openai/gpt-4o-mini on OpenRouter)")
    ap.add_argument("--embed-model", default="", help="embedding model (default: text-embedding-3-small)")
    args = ap.parse_args()

    or_key = os.environ.get("OPENROUTER_API_KEY", "").strip()
    oa_key = os.environ.get("OPENAI_API_KEY", "").strip()
    if oa_key and not or_key:
        api_key = oa_key
        base_url = args.base_url or "https://api.openai.com/v1"
        model = args.model or "gpt-4o-mini"
        embed_model = args.embed_model or "text-embedding-3-small"
    elif or_key:
        api_key = or_key
        base_url = args.base_url or "https://openrouter.ai/api/v1"
        model = args.model or "openai/gpt-4o-mini"
        embed_model = args.embed_model or "openai/text-embedding-3-small"
    else:
        raise SystemExit("OPENAI_API_KEY or OPENROUTER_API_KEY is required")

    client = PcdlClient(args.pcdld)
    if args.modes:
        modes = [x.strip() for x in args.modes.split(",") if x.strip()]
    else:
        modes = ["pcdl", "pcdl_queue", "cg", "cw_retry", "unprotected"] if args.engine == "es" else ["pcdl", "pcdl_queue", "unprotected"]

    os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
    here = os.path.dirname(os.path.abspath(__file__))
    remote_nodes = os.environ.get("NODES", "").strip()
    remote_probe = os.path.join(here, "..", "results", "wait-disk-nodes.sh")
    local_probe = os.path.join(here, "..", "results", "wait-disk.sh")
    local_data = os.environ.get("PROBE_DIR", os.path.join(here, "..", "deploy", "data"))

    with open(args.out, "a", encoding="utf-8") as out_f:
        for seed in range(args.start_seed, args.start_seed + args.seeds):
            rot = modes[(seed - 1) % len(modes):] + modes[:(seed - 1) % len(modes)]
            for fw in ("mem0", "letta"):
                for m in rot:
                    probe_ms = None
                    if remote_nodes and os.path.exists(remote_probe):
                        env_p = dict(os.environ, NODES=remote_nodes)
                        p_out = subprocess.check_output(["bash", remote_probe], env=env_p, text=True).strip()
                        probe_ms = float(p_out.splitlines()[-1])
                    elif os.path.exists(local_probe):
                        p_out = subprocess.check_output(["bash", local_probe, local_data], text=True).strip()
                        probe_ms = float(p_out.splitlines()[-1])
                    print(f"[{args.engine}] seed={seed} framework={fw} mode={m} (probe={probe_ms} ms) ...", flush=True)
                    if fw == "mem0":
                        res = run_mem0_experiment(client, args.engine, m, api_key, base_url, model, embed_model, seed)
                    else:
                        res = run_letta_experiment(client, args.engine, m, api_key, base_url, model, embed_model, seed)
                    if probe_ms is not None:
                        res["fsync_probe_ms"] = probe_ms
                    out_f.write(json.dumps(res) + "\n")
                    out_f.flush()
                    print("  ->", json.dumps(res), flush=True)


if __name__ == "__main__":
    main()
