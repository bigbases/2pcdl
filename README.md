# 2PCDL: Multi-Document Transactions for Agent Memory on Search and Analytical Engines

Authors: Jae Gyu Lee, Jeonghwan Im, Kisung Lee, and Hyuk-Yoon Kwon (corresponding author: `hyukyoon.kwon@seoultech.ac.kr`)
Affiliations:
- Graduate School of Data Science, Seoul National University of Science and Technology, Seoul, South Korea (J. G. Lee, J. Im, H.-Y. Kwon)
- Division of Computer Science and Engineering, Louisiana State University, Baton Rouge, LA, United States (K. Lee)

This repository contains the Go reference implementation of 2PCDL (two-phase commit using dwell locks), the baseline protocols, the synthetic and model-driven agent-memory harnesses, the cluster configurations, the raw experimental logs, and the analysis scripts for our manuscript submitted to Future Generation Computer Systems.

2PCDL adds atomic, serializable multi-document transactions to unmodified search and analytical engines without operating an external coordinator database. A per-partition manager holds volatile in-memory dwell locks, records before- and after-images in a single in-engine write-ahead-log (WAL) transaction record, runs each read-write transaction in four request rounds regardless of transaction size, and merges concurrent write rounds through a timer-free group committer. Two fencing modes allow the same manager to run on Elasticsearch (conditional mode, native sequence-number compare-and-swap) and on replicated ClickHouse (versioned mode, `ReplicatedReplacingMergeTree` with per-key striped mutexes and hybrid-logical-clock versions).

## 1. Repository Layout and Paper Sections

| Path | Description | Paper Section |
|---|---|---|
| `lock/` | Striped in-memory dwell lock manager: all-or-nothing lock-set acquisition, ascending-stripe mutex ordering, arrival-ordered grant scan, and owner-checked idempotent release (`lock.go`, `lock_test.go`, `bench_test.go`). | Sec. 4.2, Sec. S2 |
| `txn/` | Transaction manager, 4-round protocol, in-engine WAL transaction records (`PREPARED`, `ROLLING-BACK`, `ABORTED`), timer-free group committer, stall watchdog, and parallel recovery (`manager.go`, `groupcommit.go`, `recovery.go`, `txn_test.go`, `compute_test.go`, `stale_test.go`). | Sec. 4.3-4.8 |
| `store/` | Engine-independent `Store` interface (`store.go`), Elasticsearch adapter (`esstore.go`, `esbatch.go`, `essearch.go`), ClickHouse adapter with HLC versioning, multi-shard striping, and expired deletion-row compaction (`chstore.go`, `chbatch.go`, `chshard.go`), PostgreSQL 16 External WAL store (`pgmeta.go`), endpoint failover (`httpclient.go`), and in-memory test store (`memstore.go`). | Sec. 5.1, Sec. 5.2, Sec. 6.4, Sec. S2 |
| `internal/workload/` | Agent memory consolidation (`workload.go`: fact-conservation invariant, numeric reconciliation, live auditor) and TPC-C-derived Payment/New-Order workload (`tpcc.go`: consistency conditions C1 and C2). | Sec. 6.1, Sec. S1.1-S1.2 |
| `internal/benchfx/` | Fault-injection HTTP transport: held write requests, delayed record/document creates, and mid-operation client disconnects. | Sec. 6.5 |
| `cmd/agentbench/` | Closed-loop benchmark harness and remote multi-host partition-manager server (`-serve`), implementing 2PCDL and every compared system in Table 3 (`main.go`, `cg.go`, `chdirect.go`, `chtxn.go`, `recscan.go`, `remote.go`). | Sec. 6.1-6.5 |
| `cmd/tmcrash/` | Abrupt process-kill (`os.Exit(3)`) and recovery harness across 9 protocol crash points for 2PCDL (`main.go`, `outcomes.go`) and the client-coordinated protocol (`cgcrash.go`). | Sec. 6.5, Sec. S3.4, Table S11 |
| `cmd/latecreate/` | Delayed document-create fault injector testing document tombstones on Elasticsearch (including `-notomb` physical-delete control) and higher-version deletion rows on ClickHouse. | Sec. 6.5, Sec. S3.4 |
| `cmd/metascan/` | ClickHouse record-table deletion-row accumulation (`0` to `10^7` rows), startup scan timing, and `ALTER TABLE ... DELETE` compaction benchmark (`-gc`). | Sec. 5.2, Sec. 6.4, Sec. S3.3 |
| `cmd/pcdld/` | HTTP daemon exposing 2PCDL (optimistic reconnaissance and per-scope turn queue), client-coordinated, CW-retry, and Unprotected endpoints to Python agent workloads. | Sec. 4.4, Sec. 6.6 |
| `cmd/demo/` | Minimal self-contained example running a multi-document transaction against Elasticsearch or ClickHouse. | Sec. 4.4 |
| `agents/` | End-to-end agent memory benchmark (`run_agents.py`, `run-agents.sh`, `requirements.txt`) driving upstream Mem0 and a Letta-style Core-and-Archival loop with live `gpt-4o-mini` and `text-embedding-3-small` calls. | Sec. 6.6, Sec. S1.3, Fig. 11, Table S15 |
| `deploy/` | Docker Compose files with pinned SHA-256 image digests and container resource caps (2 hardware threads, 3 GiB RAM, 1.5 GiB JVM heap), ClickHouse 3-replica Keeper configs (`deploy/ch3/`), single-node experimental-transaction config (`deploy/ch1/`), PostgreSQL 16 config, and multi-VM setup scripts (`deploy/separated/node-setup.sh`, `deploy/separated/scale-setup.sh`). | Sec. 6.1, Sec. 6.3, Sec. S2 |
| `results/` | Raw per-run JSONL logs (`results/raw/`), aggregated and per-run CSV summaries (`results/summary/`), benchmark scripts (`campaign.sh`, `run-*.sh`), testbed profiles (`env-es.md`, `env-ch.md`), and deterministic analysis and claim-verification scripts (`analyze.py`, `derive_main.py`, `ledger.py`, `claims.md`, `number_ledger.md`). | Sec. 6, Sec. S3 |

## 2. Requirements

### Software and Engine Versions
- Go 1.24 or later (tested with Go 1.25.3; the only external Go dependency is `github.com/lib/pq v1.12.3` for the PostgreSQL External WAL baseline).
- Python 3.10 or later:
  - `results/analyze.py`, `results/derive_main.py`, and `results/ledger.py` use only the Python standard library.
  - `agents/run_agents.py` (Section 6.6 only) uses the pinned packages in `agents/requirements.txt`: `mem0ai[nlp]==2.2.1`, `openai==3.62.2`, `qdrant-client==1.20.0`, and `spacy==3.8.18` (`en_core_web_sm`), calling `gpt-4o-mini` (temperature `0`) and `text-embedding-3-small` (`1536` dimensions) via `OPENAI_API_KEY` (or an OpenAI-compatible endpoint via `OPENROUTER_API_KEY` / `OPENAI_BASE_URL`).
- Docker and Docker Compose v2 with the pinned images used in the paper:
  - Elasticsearch 7.10.1: `docker.elastic.co/elasticsearch/elasticsearch:7.10.1@sha256:5d8f1962907ef60746a8cf61c8a7f2b8755510ee36bdee0f65417f90a38a0139`
  - Elasticsearch 8.17.0: `docker.elastic.co/elasticsearch/elasticsearch:8.17.0@sha256:2f602552550869fb29b6fd5848c5118d3ef3a2e1d5d45802e3ab9088cb2de8e2`
  - ClickHouse 24.8.14: `clickhouse/clickhouse-server:24.8@sha256:1ffa82edee000a42c09313bd9f1293d94c570aee74babc1b3ca9983a35fa597b` (`24.8.14.39`, embedded ClickHouse Keeper)
  - PostgreSQL 16 (External WAL baseline): `postgres:16@sha256:ce81150802644ddfac1db4da9e63be6f2a3818aa6ee98a7a28838aeea65dc37a` (`fsync=on`, `synchronous_commit=on`)

### Hardware
- Local functional runs and single-host quickstart: any Linux or macOS machine with at least 8 CPU threads, 12 GiB free RAM, and Docker (`vm.max_map_count >= 262144` on Linux for Elasticsearch).
- Paper testbed (Section 6.1, Section S2): Oracle Cloud Infrastructure `VM.Standard.E5.Flex` instances (AMD EPYC 9J14):
  - Engine nodes (3 VMs across 3 fault domains): 4 cores (8 hardware threads), 16 GiB RAM, 200 GB Balanced ext4 block volume mounted with `nodiscard` (`fstrim.timer` disabled); each engine container capped at 2 hardware threads and 3 GiB RAM (1.5 GiB JVM heap on Elasticsearch).
  - Client harness VM: 8 cores (16 hardware threads), 32 GiB RAM in the same subnet (`results/env-es.md`, `results/env-ch.md`).
  - Multi-host scale-out (Section 6.3, Figure 8, Table S7): 1 dedicated client VM, `P` in `{1, 2, 4, 8}` dedicated manager VMs, and either 3 or 6 shared engine VMs (15 VMs) or `3P` weak-scaling engine containers across 12 engine VMs (21 VMs, 24 block volumes).

## 3. Quickstart: Build, Test, Check Claims, and Run `agentbench`

### 3.1 Build All Binaries and Run Unit Tests
From the repository root:

```bash
mkdir -p bin
go build -o bin/ ./cmd/...
go test ./... -race
```

### 3.2 Regenerate Summary CSVs, Tables, Plot Data, and Check All 81 Claims
From `results/` (on Windows CMD or PowerShell, set `PYTHONUTF8=1` first: `set PYTHONUTF8=1` or `$env:PYTHONUTF8=1`):

```bash
cd results
python3 analyze.py
python3 derive_main.py
python3 ledger.py
cd ..
```

Expected final lines from `ledger.py`:

```text
claims: 81/81 pass
1243 macros -> generated/numbers.tex
```

### 3.3 Start a 3-Node Cluster and Run `agentbench` Once

#### Option A: Three-Node Elasticsearch Cluster
```bash
# On Linux hosts, ensure vm.max_map_count >= 262144:
#   sudo sysctl -w vm.max_map_count=262144
mkdir -p deploy/data/es1 deploy/data/es2 deploy/data/es3
chmod -R 777 deploy/data

docker compose -f deploy/docker-compose.es.yml -p pcdl-es up -d

# Wait until all 3 nodes report green
until curl -sf "http://localhost:19401/_cluster/health?wait_for_status=green&wait_for_nodes=3&timeout=30s" | grep -q '"status":"green"'; do
  sleep 2
done

# 1) Load initial dataset (100 agents x 50 documents = 5,000 documents)
./bin/agentbench -engine es -es http://localhost:19401 \
  -workload memory -agents 100 -docs 50 -k 4 -text 512 -load

# 2) Run one 30 s 2PCDL benchmark at 32 clients (5 s warm-up, live auditor, post-run checks)
./bin/agentbench -engine es -es http://localhost:19401 \
  -workload memory -agents 100 -docs 50 -k 4 -text 512 \
  -mode pcdl -gc=true -flushers 1 -clients 32 \
  -warmupdur 5s -duration 30s -timeout 20s -poll 5s -seed 1
```

#### Option B: Three-Replica ClickHouse Cluster (`insert_quorum=2`)
```bash
mkdir -p deploy/data/ch1 deploy/data/ch2 deploy/data/ch3
docker compose -f deploy/docker-compose.ch3.yml -p pcdl-ch3 up -d

# Wait until all 3 replicas register in cluster 'pcdl'
until [ "$(curl -sf "http://localhost:18123/?query=SELECT+count()+FROM+system.clusters+WHERE+cluster='pcdl'")" = "3" ]; do
  sleep 2
done

# 1) Load initial dataset across the 3-replica ReplicatedReplacingMergeTree tables
./bin/agentbench -engine ch -ch http://localhost:18123 -chcluster pcdl -chquorum 2 \
  -workload memory -agents 100 -docs 50 -k 4 -text 512 -load

# 2) Run one 30 s 2PCDL benchmark at 32 clients
./bin/agentbench -engine ch -ch http://localhost:18123 -chcluster pcdl -chquorum 2 \
  -workload memory -agents 100 -docs 50 -k 4 -text 512 \
  -mode pcdl -gc=true -flushers 1 -clients 32 \
  -warmupdur 5s -duration 30s -timeout 20s -poll 5s -seed 1
```

In the JSON summary printed by `agentbench`, check that `"final_violations": 0`, `"doc_mismatches": 0`, `"audit_violations": 0`, and `"records_left": 0`. Re-run step 1 (`-load`) before each subsequent `agentbench` invocation, as numeric reconciliation compares document totals against the freshly loaded initial dataset.

To stop and remove the local containers:

```bash
docker compose -f deploy/docker-compose.es.yml -p pcdl-es down -v
docker compose -f deploy/docker-compose.ch3.yml -p pcdl-ch3 down -v
```

## 4. Reproducing Every Table and Figure

Figures 1-6 and Table 1 are protocol diagrams and design-space summaries; Table 2 and Table S1 list the experiments below; Table 3 specifies the compared systems (`-mode pcdl`, `-mode pcdl -gc=false`, `-mode extpg`, `-mode serial`, `-mode cg`, `-mode cggc`, `-mode occ`, `-mode raw`, `-mode rawgc`, `-mode rawdirect`, `-mode rawdirectgc`, and `-mode chtxn`).

All commands below run from `results/` unless noted otherwise. Each script skips cells already recorded in `raw/*.jsonl`; move or rename `results/raw/` before re-running a campaign from scratch.

### 4.1 Main-Text Tables and Figures

| Paper Item | Experiment and Section | Execution Command (from `results/`) | Raw Log, Summary, and Generated Files |
|---|---|---|---|
| Table 4, Figure 7 (and Table S5) | Agent memory consolidation correctness and client-count scalability (`E1`, Sec. 6.2-6.3) | `PHASES="E1" ENGINE=es ./campaign.sh`<br>`PHASES="E1" ENGINE=ch ./campaign.sh` | Raw: `raw/es.jsonl`, `raw/ch.jsonl`<br>Summary: `summary/e1.csv`, `summary/e1_raw.csv`<br>Generated: `generated/tab-e1.tex`, `generated/plot-e1-*.csv` |
| Table 5 | 2PCDL vs. ungrouped and grouped client-coordinated protocol on Elasticsearch (`E12`, 10 runs, Sec. 6.3) | `PHASES="E12" ENGINE=es ./campaign.sh` | Raw: `raw/es.jsonl`<br>Summary: `summary/e11.csv`<br>Generated: `generated/tab-e11.tex` |
| Figure 8 (and Table S7) | Multi-host manager strong scaling (3- and 6-node shared clusters + M2/M3 diagnostics) and proportional weak scaling (`3P` nodes) (`E19`, `E18`, Sec. 6.3; provision engine clusters on `eng1..eng12` via `deploy/separated/scale-setup.sh` with `MODE=strong` or `MODE=weak`, and clone/build at `~/2pcdl` on `mgr1..mgr8`) | `ENGINE=es ENODES=3 ./run-strong.sh`<br>`ENGINE=es ENODES=6 ./run-strong.sh`<br>`ENGINE=ch ENODES=3 ./run-strong.sh`<br>`ENGINE=ch ENODES=6 ./run-strong.sh`<br>`ENGINE=es ./run-m3-diag.sh && ENGINE=ch ./run-m3-diag.sh`<br>`ENGINE=es ./run-scale.sh && ENGINE=ch ./run-scale.sh` | Raw: `raw/{es,ch}-strong{3,6}.jsonl`, `raw/{es,ch}-scale.jsonl`, `raw/{es,ch}-m2-*.jsonl`, `raw/{es,ch}-m3-diag6.jsonl`<br>Summary: `summary/strong.csv`, `summary/scale.csv`, `summary/c4_client_m2.csv`, `summary/c4_engine_m3.csv`<br>Generated: `generated/tab-scale.tex`, `generated/plot-scale-*.csv` |
| Table 6 | Separating request merging from in-flight concurrency at `F = 1` (`E8b`, Sec. 6.4) | `PHASES="E8b" ENGINE=es ./campaign.sh`<br>`PHASES="E8b" ENGINE=ch ./campaign.sh` | Raw: `raw/es.jsonl`, `raw/ch.jsonl`<br>Summary: `summary/e8b.csv`<br>Generated: `generated/tab-e8b.tex` |
| Figure 9 (and Table S10) | In-engine WAL (2PCDL) vs. external PostgreSQL 16 WAL (`E17`, Sec. 6.4; start `deploy/docker-compose.es.yml` or `deploy/docker-compose.ch3.yml` plus `deploy/docker-compose.pg.yml`) | `PGDSN="postgres://postgres:pcdl@localhost:15432/pcdl?sslmode=disable" ESURL=http://localhost:19401 ENGINE=es ./run-extpg.sh`<br>`PGDSN="postgres://postgres:pcdl@localhost:15432/pcdl?sslmode=disable" CHURL=http://localhost:18123 ENGINE=ch ./run-extpg.sh` | Raw: `raw/es-extpg.jsonl`, `raw/ch-extpg.jsonl`<br>Summary: `summary/extpg.csv`, `summary/extpg_raw.csv`<br>Generated: `generated/tab-extpg.tex`, `generated/plot-extpg-*.csv` |
| Table 7 | Delayed document writes held 3 s past 1 s watchdog timeout (`E6`, Sec. 6.5) | `PHASES="E6" ENGINE=es ./campaign.sh`<br>`PHASES="E6" ENGINE=ch ./campaign.sh` | Raw: `raw/es.jsonl`, `raw/ch.jsonl`<br>Summary: `summary/e6.csv`<br>Generated: `generated/tab-e6.tex` |
| Figure 10 (and Table S13) | Loss of a non-endpoint engine node under 32-client load (`E14`, Sec. 6.5) | `ROLE=es ./run-e14.sh`<br>`ROLE=ch ./run-e14.sh` | Raw: `raw/{es,ch}.jsonl` (`exp="E14"`), `raw/e14-trace-{es,ch}-{1..3}.jsonl`<br>Summary: `summary/e14.csv`<br>Generated: `generated/plot-e14-{es,ch}.csv`, `generated/tab-e14.tex`, `generated/e14-marks.tex` |
| Figure 11 (and Table S15) | End-to-end Mem0 and Letta-style agent memory workloads with `gpt-4o-mini` (`Sec. 6.6`; run from `agents/`) | `pip install -r agents/requirements.txt`<br>`python3 -m spacy download en_core_web_sm`<br>`cd agents && OPENAI_API_KEY=... ENGINE=es ./run-agents.sh`<br>`cd agents && OPENAI_API_KEY=... ENGINE=ch ./run-agents.sh` | Raw: `results/raw/es-agents.jsonl`, `results/raw/ch-agents.jsonl`<br>Summary: `results/summary/agents.csv`, `results/summary/agents_raw.csv`<br>Generated: `results/generated/fig-agents-data.tex`, `results/generated/tab-agents.tex` |

### 4.2 Supplementary Tables and Additional Experiments

| Supplement Item | Experiment | Execution Command (from `results/`) | Raw Log, Summary, and Generated Files |
|---|---|---|---|
| Table S2 | ClickHouse experimental multi-statement transactions on one node (`E7`, Sec. 6.2; start `deploy/docker-compose.ch1.yml`) | `PHASES="E7" ENGINE=ch CHURL=http://localhost:18123 ./campaign.sh` | Raw: `raw/ch.jsonl` (`exp="E7"`)<br>Summary: `summary/e7.csv`, `generated/tab-e7.tex` |
| Table S3 | TPC-C-derived workload (`E4` and `E4b`, Sec. 6.2-6.3) | `PHASES="E4 E4b" ENGINE=es ./campaign.sh`<br>`PHASES="E4 E4b" ENGINE=ch ./campaign.sh` | Raw: `raw/es.jsonl`, `raw/ch.jsonl`<br>Summary: `summary/e4.csv`, `summary/e4b.csv`, `generated/tab-e4.tex` |
| Table S4 | Interrupted consolidations (`p = 0.05` mid-operation stop, `E1c`, Sec. 6.2) | `PHASES="E1c" ENGINE=es ./campaign.sh`<br>`PHASES="E1c" ENGINE=ch ./campaign.sh` | Raw: `raw/es.jsonl`, `raw/ch.jsonl`<br>Summary: `summary/e1c.csv`, `generated/tab-e1c.tex` |
| Table S6 | Transaction size `k` in `{2, 4, 8, 16}` and Zipf skew `0.99` (`E2` and `E2t`, Sec. 6.3) | `PHASES="E2 E2t" ENGINE=es ./campaign.sh`<br>`PHASES="E2" ENGINE=ch ./campaign.sh` | Raw: `raw/es.jsonl`, `raw/ch.jsonl`<br>Summary: `summary/e2.csv`, `summary/e2t.csv`, `generated/tab-e2.tex` |
| Table S8 | Group-commit in-flight request limit `F` in `{1, 2, 4, 8, 32}` (`E8`, Sec. 6.4) | `PHASES="E8" ENGINE=es ./campaign.sh`<br>`PHASES="E8" ENGINE=ch ./campaign.sh` | Raw: `raw/es.jsonl`, `raw/ch.jsonl`<br>Summary: `summary/e8.csv`, `generated/tab-e8.tex` |
| Table S9 | Per-phase transaction latency breakdown (`E1`, Sec. 6.4) | `PHASES="E1" ENGINE=es ./campaign.sh`<br>`PHASES="E1" ENGINE=ch ./campaign.sh` | Raw: `raw/es.jsonl`, `raw/ch.jsonl`<br>Summary: `summary/phases.csv`, `generated/tab-phases.tex` |
| Table S11 (plus client-coordinated crash test) | Abrupt manager crashes across 9 protocol points x 10 repetitions (`B3`, Sec. 6.5), plus 9-point client-coordinated crash test (`B3cg`, Sec. 6.5 and Sec. S3.4) | `PHASES="B3" ENGINE=es ./campaign.sh`<br>`PHASES="B3" ENGINE=ch ./campaign.sh`<br>`ESURL=http://localhost:19401 ./run-cgb3.sh` | Raw: `raw/{es,ch}-b3.jsonl`, `raw/es-cg-b3.jsonl`<br>Summary: `summary/b3.csv`, `summary/cgb3.csv`, `generated/tab-b3.tex` |
| Table S12 (plus delayed document creates) | Delayed record creates (`E6b`) and delayed document creates (`E15`, `cmd/latecreate` with and without tombstones, Sec. 6.5) | `PHASES="E6b E15" ENGINE=es ./campaign.sh`<br>`PHASES="E6b E15" ENGINE=ch ./campaign.sh` | Raw: `raw/{es,ch}.jsonl` (`exp="E6b"`), `raw/{es,ch}-late.jsonl`<br>Summary and macros: `summary/e6b.csv`, `generated/tab-e6b.tex`, `generated/numbers.tex` |
| Table S14 | Loss of the connected engine endpoint (Node 1) with automatic failover (`E14b`, Sec. 6.5) | `ROLE=es ./run-e14b.sh`<br>`ROLE=ch ./run-e14b.sh` | Raw: `raw/{es,ch}-failover.jsonl`, `raw/e14b-trace-{es,ch}-{1..3}.jsonl`<br>Summary: `summary/e14b.csv`, `generated/tab-failover.tex` |
| Text (Sec. 6.1, 6.3, 6.4, S2, S3.2, S3.3) | Single-host partitioned managers (`E3`), auditor overhead (`E5`), 20-min sustained load (`E9`, `E13`), parallel recovery (`E10`), ClickHouse deletion-row scan and GC (`E16`, `E16b`), and Elasticsearch 8.17.0 verification (`deploy/docker-compose.es8.yml`) | `PHASES="E3 E5 E9 E10 E13" ENGINE=es ./campaign.sh`<br>`PHASES="E3 E5 E9 E10 E16" ENGINE=ch ./campaign.sh`<br>`CHURL=http://localhost:18123 ./run-chgc.sh`<br>`ESURL=http://localhost:19401 ./run-es8.sh` | Raw: `raw/{es,ch}.jsonl`, `raw/ch-scan.jsonl`, `raw/ch-gc.jsonl`, `raw/es8.jsonl`, `raw/es8-b3.jsonl`<br>Summary and macros: `summary/{e3,e5,e9,e10,e13,chgc,es8}.csv`, `generated/numbers.tex` |

## 5. Citation

```bibtex
@unpublished{lee2026pcdl,
  title  = {{2PCDL}: Multi-Document Transactions for Agent Memory on Search and Analytical Engines},
  author = {Lee, Jae Gyu and Im, Jeonghwan and Lee, Kisung and Kwon, Hyuk-Yoon},
  year   = {2026},
  note   = {Manuscript submitted to Future Generation Computer Systems},
  url    = {https://github.com/bigbases/2pcdl}
}
```

## 6. License

All source code, benchmark harnesses, deployment configurations, and experimental datasets in this repository are authored by the Big Data Management and Application Lab (Seoul National University of Science and Technology) and collaborators. The open-source license will be finalized upon public release of the repository.
