# Number ledger (v6)

| Macro | Value | Meaning |
|---|---|---|
| `\LockShards` | 16 | lock map shards |
| `\ChKeyStripes` | 64 | ClickHouse adapter key-mutex stripes |
| `\MaxBatchOps` | 512 | writes per group-commit request |
| `\WatchdogTimeout` | 20~s | watchdog timeout |
| `\WatchdogPoll` | 5~s | watchdog scan interval |
| `\TombstoneTtl` | 200~s | default time-to-live of a record tombstone: 10 x WatchdogTimeout (txn/recovery.go) |
| `\MeasureS` | 30~s | measured window per run |
| `\WarmupS` | 5~s | warm-up per run |
| `\CwRetryCap` | 10 | CW-retry retry cap |
| `\AgentsN` | 100 | agents |
| `\DocsPerAgent` | 50 | memory documents per agent |
| `\MemDocs` | 5{,}000 | memory documents in total |
| `\MemK` | 4 | documents per consolidation (default) |
| `\TpccWh` | 8 | TPC-C-derived warehouses |
| `\BCrashPoints` | 9 | crash points |
| `\BReps` | 10 | repetitions per crash point and engine |
| `\ChBrokenPartsDefault` | 100 | ClickHouse default max_suspicious_broken_parts |
| `\ChBrokenPartsLimit` | 1{,}000{,}000 | ClickHouse max_suspicious_broken_parts configured on each replica |
| `\ChScanZeroMs` | 2 | E16 record listing (median ms) with 0 deletion rows |
| `\ChScanZeroStartMs` | 2 | E16 manager start (median ms) with 0 deletion rows |
| `\ChScanHundredKMs` | 6 | E16 record listing (median ms) with 100000 deletion rows |
| `\ChScanHundredKStartMs` | 5 | E16 manager start (median ms) with 100000 deletion rows |
| `\ChScanMillionMs` | 34 | E16 record listing (median ms) with 1000000 deletion rows |
| `\ChScanMillionStartMs` | 33 | E16 manager start (median ms) with 1000000 deletion rows |
| `\ChScanTenMillionMs` | 216 | E16 record listing (median ms) with 10000000 deletion rows |
| `\ChScanTenMillionStartMs` | 210 | E16 manager start (median ms) with 10000000 deletion rows |
| `\ChScanTenMillionMiB` | 371 | E16 MiB the listing reads with 1e7 deletion rows |
| `\ChScanTenMillionMiBps` | 74 | E16 MiB/s the watchdog would read with 1e7 deletion rows at one scan per 5 s (WatchdogPoll) |
| `\ChScanTenMillionDiskMiB` | 78 | E16 record table on disk with 1e7 deletion rows (MiB) |
| `\ChScanNsPerRow` | 22 | E16 listing time per deletion row at 1e7 rows (ns) |
| `\ChScanReps` | 3 | E16 repetitions |
| `\HostCores` | 4 | cores per engine host |
| `\HostThreads` | 8 | hardware threads per engine host |
| `\HostMemory` | 16~GiB | memory per engine host (shape configuration) |
| `\ClientCores` | 8 | cores per client host |
| `\ClientThreads` | 16 | hardware threads per client host |
| `\ClientMemory` | 32~GiB | memory per client host (shape configuration) |
| `\HostCPU` | AMD EPYC 9J14 | CPU model |
| `\EsNodeVcpu` | 2 | vCPUs per engine node |
| `\EsNodeMemory` | 3~GiB | memory per engine node |
| `\ChNodeVcpu` | 2 | vCPUs per engine node |
| `\ChNodeMemory` | 3~GiB | memory per engine node |
| `\EsHeap` | 1.5~GiB | Elasticsearch heap per node (_cat/nodes heap.max) |
| `\EsProbeRange` | 1.091--1.481~ms | storage probe range before runs, largest over the three engine hosts |
| `\EsRefFirst` | 997 | reference cell (2PCDL, 32 clients, seed 1) at the start of the campaign, tps |
| `\EsRefLast` | 777 | the same reference cell at the end of the campaign, tps |
| `\ChProbeRange` | 1.130--2.714~ms | storage probe range before runs, largest over the three engine hosts |
| `\ChRefFirst` | 106 | reference cell (2PCDL, 32 clients, seed 1) at the start of the campaign, tps |
| `\ChRefLast` | 114 | the same reference cell at the end of the campaign, tps |
| `\EsPcdlViolRuns` | 0 of 20 | E1 runs with a violated invariant, pcdl |
| `\EsPcdlMismRuns` | 0 of 20 | E1 runs with a per-document mismatch, pcdl |
| `\EsPcdlViolRunsMulti` | 0 of 15 | E1 runs with >1 client and a violated invariant, pcdl |
| `\EsPcdlMultiRuns` | 15 | E1 runs with >1 client, pcdl |
| `\EsNogcViolRuns` | 0 of 20 | E1 runs with a violated invariant, pcdlnogc |
| `\EsNogcMismRuns` | 0 of 20 | E1 runs with a per-document mismatch, pcdlnogc |
| `\EsNogcViolRunsMulti` | 0 of 15 | E1 runs with >1 client and a violated invariant, pcdlnogc |
| `\EsNogcMultiRuns` | 15 | E1 runs with >1 client, pcdlnogc |
| `\EsSerialViolRuns` | 0 of 20 | E1 runs with a violated invariant, serial |
| `\EsSerialMismRuns` | 0 of 20 | E1 runs with a per-document mismatch, serial |
| `\EsSerialViolRunsMulti` | 0 of 15 | E1 runs with >1 client and a violated invariant, serial |
| `\EsSerialMultiRuns` | 15 | E1 runs with >1 client, serial |
| `\EsCgViolRuns` | 0 of 20 | E1 runs with a violated invariant, cg |
| `\EsCgMismRuns` | 0 of 20 | E1 runs with a per-document mismatch, cg |
| `\EsCgViolRunsMulti` | 0 of 15 | E1 runs with >1 client and a violated invariant, cg |
| `\EsCgMultiRuns` | 15 | E1 runs with >1 client, cg |
| `\EsCwViolRuns` | 15 of 20 | E1 runs with a violated invariant, occ |
| `\EsCwMismRuns` | 0 of 20 | E1 runs with a per-document mismatch, occ |
| `\EsCwViolRunsMulti` | 15 of 15 | E1 runs with >1 client and a violated invariant, occ |
| `\EsCwMultiRuns` | 15 | E1 runs with >1 client, occ |
| `\EsRawViolRuns` | 15 of 20 | E1 runs with a violated invariant, raw |
| `\EsRawMismRuns` | 15 of 20 | E1 runs with a per-document mismatch, raw |
| `\EsRawViolRunsMulti` | 15 of 15 | E1 runs with >1 client and a violated invariant, raw |
| `\EsRawMultiRuns` | 15 | E1 runs with >1 client, raw |
| `\EsRawgcViolRuns` | 15 of 20 | E1 runs with a violated invariant, rawgc |
| `\EsRawgcMismRuns` | 15 of 20 | E1 runs with a per-document mismatch, rawgc |
| `\EsRawgcViolRunsMulti` | 15 of 15 | E1 runs with >1 client and a violated invariant, rawgc |
| `\EsRawgcMultiRuns` | 15 | E1 runs with >1 client, rawgc |
| `\EsPcdlTpsMax` | 1,009 | 2PCDL tps at 32 clients |
| `\EsNogcTpsMax` | 954 | pcdlnogc tps at 32 clients |
| `\EsPcdlOverNogc` | 1.1 | 2PCDL / pcdlnogc tps at 32 clients |
| `\EsPcdlPctNogc` | 106\% | 2PCDL tps as a percentage of pcdlnogc tps at 32 clients |
| `\EsSerialTpsMax` | 102 | serial tps at 32 clients |
| `\EsPcdlOverSerial` | 9.9 | 2PCDL / serial tps at 32 clients |
| `\EsPcdlPctSerial` | 994\% | 2PCDL tps as a percentage of serial tps at 32 clients |
| `\EsCgTpsMax` | 690 | cg tps at 32 clients |
| `\EsPcdlOverCg` | 1.5 | 2PCDL / cg tps at 32 clients |
| `\EsPcdlPctCg` | 146\% | 2PCDL tps as a percentage of cg tps at 32 clients |
| `\EsCwTpsMax` | 1,055 | occ tps at 32 clients |
| `\EsPcdlOverCw` | 1.0 | 2PCDL / occ tps at 32 clients |
| `\EsPcdlPctCw` | 96\% | 2PCDL tps as a percentage of occ tps at 32 clients |
| `\EsRawTpsMax` | 1,736 | raw tps at 32 clients |
| `\EsPcdlOverRaw` | 0.6 | 2PCDL / raw tps at 32 clients |
| `\EsPcdlPctRaw` | 58\% | 2PCDL tps as a percentage of raw tps at 32 clients |
| `\EsRawgcTpsMax` | 2,451 | rawgc tps at 32 clients |
| `\EsPcdlOverRawgc` | 0.4 | 2PCDL / rawgc tps at 32 clients |
| `\EsPcdlPctRawgc` | 41\% | 2PCDL tps as a percentage of rawgc tps at 32 clients |
| `\EsPcdlTpsOne` | 103 | 2PCDL tps at 1 client |
| `\EsPcdlScale` | 9.8 | 2PCDL tps at 32 clients / at 1 client |
| `\EsPcdlReqPerUnit` | 1.20 | HTTP requests per committed unit at 32 clients, pcdl |
| `\EsPcdlPNinetyFive` | 49~ms | p95 latency at 32 clients, pcdl |
| `\EsNogcReqPerUnit` | 4.00 | HTTP requests per committed unit at 32 clients, pcdlnogc |
| `\EsNogcPNinetyFive` | 78~ms | p95 latency at 32 clients, pcdlnogc |
| `\EsSerialReqPerUnit` | 4.02 | HTTP requests per committed unit at 32 clients, serial |
| `\EsSerialPNinetyFive` | 328~ms | p95 latency at 32 clients, serial |
| `\EsCgReqPerUnit` | 4.25 | HTTP requests per committed unit at 32 clients, cg |
| `\EsCgPNinetyFive` | 91~ms | p95 latency at 32 clients, cg |
| `\EsCwReqPerUnit` | 5.20 | HTTP requests per committed unit at 32 clients, occ |
| `\EsCwPNinetyFive` | 71~ms | p95 latency at 32 clients, occ |
| `\EsRawReqPerUnit` | 2.00 | HTTP requests per committed unit at 32 clients, raw |
| `\EsRawPNinetyFive` | 70~ms | p95 latency at 32 clients, raw |
| `\EsRawgcReqPerUnit` | 1.06 | HTTP requests per committed unit at 32 clients, rawgc |
| `\EsRawgcPNinetyFive` | 19~ms | p95 latency at 32 clients, rawgc |
| `\EsCgCrashAbandoned` | 13,782 | E1c abandoned units in total, cg |
| `\EsCgCrashTps` | 471 | E1c tps, cg |
| `\EsCgshortCrashAbandoned` | 4,146 | E1c abandoned units in total, cg500 |
| `\EsCgshortCrashTps` | 545 | E1c tps, cg500 |
| `\EsPcdlCrashTps` | 515 | E1c tps, pcdl |
| `\EsPcdlCrashViol` | 0 of 5 | E1c runs with a violated invariant, pcdl |
| `\EsPcdlCrashMism` | 0 of 5 | E1c runs with a per-document mismatch, pcdl |
| `\EsPcdlDisconnects` | 4,809 | E1c client disconnects in total, pcdl |
| `\EsCgCrashViol` | 0 of 5 | E1c runs with a violated invariant, cg |
| `\EsCgCrashMism` | 0 of 5 | E1c runs with a per-document mismatch, cg |
| `\EsCgDisconnects` | 4,471 | E1c client disconnects in total, cg |
| `\EsCgshortCrashViol` | 0 of 5 | E1c runs with a violated invariant, cg500 |
| `\EsCgshortCrashMism` | 0 of 5 | E1c runs with a per-document mismatch, cg500 |
| `\EsCgshortDisconnects` | 5,056 | E1c client disconnects in total, cg500 |
| `\EsCwCrashViol` | 5 of 5 | E1c runs with a violated invariant, occ |
| `\EsCwCrashMism` | 0 of 5 | E1c runs with a per-document mismatch, occ |
| `\EsCwDisconnects` | 6,898 | E1c client disconnects in total, occ |
| `\EsRawCrashViol` | 5 of 5 | E1c runs with a violated invariant, raw |
| `\EsRawCrashMism` | 5 of 5 | E1c runs with a per-document mismatch, raw |
| `\EsRawDisconnects` | 15,012 | E1c client disconnects in total, raw |
| `\EsPcdlKTwoUni` | 694 | 2PCDL tps, k=2, zipf=0.0 |
| `\EsPcdlKTwoZipf` | 596 | 2PCDL tps, k=2, zipf=0.99 |
| `\EsPcdlKSixteenUni` | 416 | 2PCDL tps, k=16, zipf=0.0 |
| `\EsPcdlKSixteenZipf` | 224 | 2PCDL tps, k=16, zipf=0.99 |
| `\EsPcdlSizeViol` | 0 of 24 | E2 2PCDL runs with a violated invariant |
| `\EsRawSizeViol` | 24 of 24 | E2 Unprotected runs with a violated invariant |
| `\EsCgSizeViol` | 0 of 24 | E2 client-coordinated runs with a violated invariant |
| `\EsPcdlBeatsCgCells` | 3 of 8 | E2 cells where 2PCDL's mean tps exceeds the client-coordinated protocol's |
| `\EsCgBeatsPcdlCells` | 5 of 8 | E2 cells where the client-coordinated protocol's mean tps exceeds 2PCDL's |
| `\EsSizeCostRange` | 2.0--4.6 | Unprotected / 2PCDL tps over E2 cells |
| `\EsPartsOne` | 1,001 | 2PCDL tps with 1 partitioned managers |
| `\EsPartsOneWaves` | 15.3 | waves per request with 1 managers |
| `\EsPartsTwo` | 1,001 | 2PCDL tps with 2 partitioned managers |
| `\EsPartsTwoWaves` | 7.7 | waves per request with 2 managers |
| `\EsPartsFour` | 952 | 2PCDL tps with 4 partitioned managers |
| `\EsPartsFourWaves` | 3.8 | waves per request with 4 managers |
| `\EsTpccPcdlViol` | 0 of 9 | E4 runs with a violated TPC-C condition, pcdl |
| `\EsTpccPcdlMultiRuns` | 6 | E4 runs with >1 client, pcdl |
| `\EsTpccPcdlTps` | 566 | E4 tps at 32 clients, pcdl |
| `\EsTpccSerialViol` | 0 of 9 | E4 runs with a violated TPC-C condition, serial |
| `\EsTpccSerialMultiRuns` | 6 | E4 runs with >1 client, serial |
| `\EsTpccSerialTps` | 105 | E4 tps at 32 clients, serial |
| `\EsTpccRawViol` | 6 of 9 | E4 runs with a violated TPC-C condition, raw |
| `\EsTpccRawMultiRuns` | 6 | E4 runs with >1 client, raw |
| `\EsTpccRawTps` | 1,784 | E4 tps at 32 clients, raw |
| `\EsTpccCwViol` | 6 of 9 | E4 runs with a violated TPC-C condition, occ |
| `\EsTpccCwMultiRuns` | 6 | E4 runs with >1 client, occ |
| `\EsTpccCwTps` | 628 | E4 tps at 32 clients, occ |
| `\EsTpccCgViol` | 0 of 9 | E4 runs with a violated TPC-C condition, cg |
| `\EsTpccCgMultiRuns` | 6 | E4 runs with >1 client, cg |
| `\EsTpccCgTps` | 423 | E4 tps at 32 clients, cg |
| `\EsTpccPcdlOverSerial` | 5.4 | E4 2PCDL / serial tps at 32 clients |
| `\EsPcdlAuditEffect` | -3\% | throughput change with the auditor off, pcdl, 16 clients |
| `\EsPcdlAuditLower` | 3\% | how much lower the throughput is with the auditor off, pcdl, 16 clients |
| `\EsRawAuditEffect` | -2\% | throughput change with the auditor off, raw, 16 clients |
| `\EsRawAuditLower` | 2\% | how much lower the throughput is with the auditor off, raw, 16 clients |
| `\EsHangs` | 179 | E6 hung requests |
| `\EsHangCancelled` | 2,133 | E6 watchdog cancellations |
| `\EsHangAborted` | 440 | E6 aborted transactions |
| `\EsHangFenced` | 1,829 | E6 late writes rejected or shadowed |
| `\EsHangApplied` | 228 | E6 late writes that took effect |
| `\EsHangViol` | 0 of 5 | E6 runs with a violated invariant |
| `\EsHangMism` | 0 of 5 | E6 runs with a per-document mismatch |
| `\EsCreateErrs` | 465 | E6b record-create requests failed and delayed |
| `\EsLateCreateFenced` | 1,001 | E6b late record creates rejected by a tombstone |
| `\EsLateCreateApplied` | 0 | E6b late record creates that took effect |
| `\EsLateDocFenced` | 1,052 | E6b late document writes rejected |
| `\EsCreateAborted` | 1,263 | E6b transactions that returned an error |
| `\EsCreateViol` | 0 of 5 | E6b runs with a violated invariant |
| `\EsCreateMism` | 0 of 5 | E6b runs with a per-document mismatch |
| `\EsLcRuns` | 5 | E15 runs |
| `\EsLcTxns` | 2,000 | E15 transactions over all runs |
| `\EsLcAborted` | 525 | E15 rolled-back transactions |
| `\EsLcInjected` | 252 | E15 requests with a document create failed and delayed |
| `\EsLcLateFenced` | 418 | E15 late document creates rejected |
| `\EsLcResurrected` | 0 | E15 rolled-back creates visible at the end |
| `\EsLcOk` | 5 of 5 | E15 runs that pass every check |
| `\EsLcCtlRuns` | 5 | E15 control runs |
| `\EsLcCtlResurrected` | 368 | E15 control without tombstones: rolled-back creates visible |
| `\EsLcCtlAborted` | 459 | E15 control: rolled-back transactions |
| `\EsFOne` | 1,000 | E8 tps, pcdlf1 |
| `\EsFOneReq` | 1.20 | E8 HTTP requests per unit, pcdlf1 |
| `\EsFTwo` | 1,020 | E8 tps, pcdlf2 |
| `\EsFTwoReq` | 1.31 | E8 HTTP requests per unit, pcdlf2 |
| `\EsFFour` | 942 | E8 tps, pcdlf4 |
| `\EsFFourReq` | 1.58 | E8 HTTP requests per unit, pcdlf4 |
| `\EsFEight` | 1,048 | E8 tps, pcdlf8 |
| `\EsFEightReq` | 2.05 | E8 HTTP requests per unit, pcdlf8 |
| `\EsFThirtyTwo` | 954 | E8 tps, pcdlf32 |
| `\EsFThirtyTwoReq` | 4.00 | E8 HTTP requests per unit, pcdlf32 |
| `\EsFNone` | 958 | E8 tps, pcdlnogc |
| `\EsFNoneReq` | 4.00 | E8 HTTP requests per unit, pcdlnogc |
| `\EsFBest` | 8 | E8 requests in flight with the highest tps |
| `\EsFBestTps` | 1,048 | E8 highest tps over F |
| `\EsFBestOverNone` | 1.1 | E8 best-F tps / no group commit |
| `\EsFThirtyTwoOverNone` | 1.0 | E8 F=32 tps / no group commit (same concurrency bound) |
| `\EsSustFirst` | 955 | E9 mean tps over the first 5 minutes |
| `\EsSustLast` | 839 | E9 mean tps over the last 5 minutes |
| `\EsSustLastPct` | 88\% | E9 mean tps over the last 5 minutes as a percentage of the first 5 |
| `\EsSustTxns` | 1,102,329 | E9 committed transactions in 20 minutes |
| `\EsSustEarly` | 944 | E9 mean interval tps over the first 15 minutes |
| `\EsSustMin` | 711 | E9 lowest 30-second interval tps |
| `\EsSustMetaMB` | 2,775 | E9 record index/table size at the end (MiB) |
| `\EsSustMetaMaxMB` | 3,386 | E9 largest record index/table size (MiB) |
| `\EsSustMetaMaxGB` | 3.3 | E9 largest record index/table size (GiB) |
| `\EsSustMetaRows` | 20,227 | E9 record documents/rows at the end |
| `\EsSustRecordsMax` | 32 | E9 most live records in a sample |
| `\EsSustDataFirstMB` | 236 | E9 document storage at the first sample (MiB) |
| `\EsSustDataMB` | 2,876 | E9 document storage at the end (MiB) |
| `\EsSustMetaFirstMB` | 179 | E9 record storage at the first sample (MiB) |
| `\EsSustBytesPerTxn` | 2,639 | E9 record bytes at the end per committed transaction |
| `\EsRecThirtyTwoWOne` | 227~ms | E10 recovery time, 32 records, 1 workers |
| `\EsRecThirtyTwoWSixteen` | 41~ms | E10 recovery time, 32 records, 16 workers |
| `\EsRecThirtyTwoWSixtyFour` | 30~ms | E10 recovery time, 32 records, 64 workers |
| `\EsRecBigWOne` | 7,018~ms | E10 recovery time, 1024 records, 1 workers |
| `\EsRecBigWSixteen` | 1,115~ms | E10 recovery time, 1024 records, 16 workers |
| `\EsRecBigWSixtyFour` | 585~ms | E10 recovery time, 1024 records, 64 workers |
| `\EsRecSpeedup` | 12.0 | E10 recovery speedup, 1024 records, 64 vs 1 worker |
| `\EsRecOK` | 36 of 36 | E10 repetitions with every record finished and every redo in place |
| `\EsBAllOK` | 90 of 90 | B3 repetitions with all checks passing |
| `\EsBRuns` | 90 | B3 repetitions |
| `\EsBIncomplete` | 521 | B3 unfinished transactions recovered |
| `\EsBMaxRecovery` | 37~ms | B3 longest recovery |
| `\EsBReconcile` | 90 of 90 | B3 repetitions passing the outcome reconciliation |
| `\EsBAcked` | 7,950 | B3 acknowledged commits checked |
| `\EsBUnknown` | 130 | B3 transactions with unknown outcome at the crash |
| `\EsBUnknownApplied` | 55 | B3 unknown-outcome transactions found applied entirely |
| `\EsBMarkerFail` | 0 | B3 transactions failing the effect-marker check |
| `\EsShareRecord` | 56\% | share of latency in record create+delete, 32 clients |
| `\EsShareWrite` | 35\% | share of latency in document writes, 32 clients |
| `\EsShareLock` | 4\% | share of latency in lock acquisition, 32 clients |
| `\EsShareRead` | 4\% | share of latency in the batched read, 32 clients |
| `\EsResid` | 0.07~ms | largest residual of the phase sum |
| `\EsResidCellMax` | 0.06~ms | largest residual of the phase sum among the rows of the phase table (mean over the runs of a row) |
| `\EsBatchWaves` | 15.3 | waves per group-commit request, 32 clients |
| `\ChPcdlViolRuns` | 0 of 20 | E1 runs with a violated invariant, pcdl |
| `\ChPcdlMismRuns` | 0 of 20 | E1 runs with a per-document mismatch, pcdl |
| `\ChPcdlViolRunsMulti` | 0 of 15 | E1 runs with >1 client and a violated invariant, pcdl |
| `\ChPcdlMultiRuns` | 15 | E1 runs with >1 client, pcdl |
| `\ChNogcViolRuns` | 0 of 20 | E1 runs with a violated invariant, pcdlnogc |
| `\ChNogcMismRuns` | 0 of 20 | E1 runs with a per-document mismatch, pcdlnogc |
| `\ChNogcViolRunsMulti` | 0 of 15 | E1 runs with >1 client and a violated invariant, pcdlnogc |
| `\ChNogcMultiRuns` | 15 | E1 runs with >1 client, pcdlnogc |
| `\ChSerialViolRuns` | 0 of 20 | E1 runs with a violated invariant, serial |
| `\ChSerialMismRuns` | 0 of 20 | E1 runs with a per-document mismatch, serial |
| `\ChSerialViolRunsMulti` | 0 of 15 | E1 runs with >1 client and a violated invariant, serial |
| `\ChSerialMultiRuns` | 15 | E1 runs with >1 client, serial |
| `\ChRawViolRuns` | 15 of 20 | E1 runs with a violated invariant, raw |
| `\ChRawMismRuns` | 15 of 20 | E1 runs with a per-document mismatch, raw |
| `\ChRawViolRunsMulti` | 15 of 15 | E1 runs with >1 client and a violated invariant, raw |
| `\ChRawMultiRuns` | 15 | E1 runs with >1 client, raw |
| `\ChRawgcViolRuns` | 15 of 20 | E1 runs with a violated invariant, rawgc |
| `\ChRawgcMismRuns` | 15 of 20 | E1 runs with a per-document mismatch, rawgc |
| `\ChRawgcViolRunsMulti` | 15 of 15 | E1 runs with >1 client and a violated invariant, rawgc |
| `\ChRawgcMultiRuns` | 15 | E1 runs with >1 client, rawgc |
| `\ChRawdirectViolRuns` | 15 of 20 | E1 runs with a violated invariant, rawdirect |
| `\ChRawdirectMismRuns` | 15 of 20 | E1 runs with a per-document mismatch, rawdirect |
| `\ChRawdirectViolRunsMulti` | 15 of 15 | E1 runs with >1 client and a violated invariant, rawdirect |
| `\ChRawdirectMultiRuns` | 15 | E1 runs with >1 client, rawdirect |
| `\ChRawdirectgcViolRuns` | 15 of 20 | E1 runs with a violated invariant, rawdirectgc |
| `\ChRawdirectgcMismRuns` | 15 of 20 | E1 runs with a per-document mismatch, rawdirectgc |
| `\ChRawdirectgcViolRunsMulti` | 15 of 15 | E1 runs with >1 client and a violated invariant, rawdirectgc |
| `\ChRawdirectgcMultiRuns` | 15 | E1 runs with >1 client, rawdirectgc |
| `\ChPcdlTpsMax` | 108 | 2PCDL tps at 32 clients |
| `\ChNogcTpsMax` | 30.4 | pcdlnogc tps at 32 clients |
| `\ChPcdlOverNogc` | 3.6 | 2PCDL / pcdlnogc tps at 32 clients |
| `\ChPcdlPctNogc` | 356\% | 2PCDL tps as a percentage of pcdlnogc tps at 32 clients |
| `\ChSerialTpsMax` | 9.6 | serial tps at 32 clients |
| `\ChPcdlOverSerial` | 11.3 | 2PCDL / serial tps at 32 clients |
| `\ChPcdlPctSerial` | 1130\% | 2PCDL tps as a percentage of serial tps at 32 clients |
| `\ChRawTpsMax` | 56.3 | raw tps at 32 clients |
| `\ChPcdlOverRaw` | 1.9 | 2PCDL / raw tps at 32 clients |
| `\ChPcdlPctRaw` | 192\% | 2PCDL tps as a percentage of raw tps at 32 clients |
| `\ChRawgcTpsMax` | 240 | rawgc tps at 32 clients |
| `\ChPcdlOverRawgc` | 0.5 | 2PCDL / rawgc tps at 32 clients |
| `\ChPcdlPctRawgc` | 45\% | 2PCDL tps as a percentage of rawgc tps at 32 clients |
| `\ChRawdirectTpsMax` | 119 | rawdirect tps at 32 clients |
| `\ChPcdlOverRawdirect` | 0.9 | 2PCDL / rawdirect tps at 32 clients |
| `\ChPcdlPctRawdirect` | 91\% | 2PCDL tps as a percentage of rawdirect tps at 32 clients |
| `\ChRawdirectgcTpsMax` | 244 | rawdirectgc tps at 32 clients |
| `\ChPcdlOverRawdirectgc` | 0.4 | 2PCDL / rawdirectgc tps at 32 clients |
| `\ChPcdlPctRawdirectgc` | 44\% | 2PCDL tps as a percentage of rawdirectgc tps at 32 clients |
| `\ChPcdlTpsOne` | 9.7 | 2PCDL tps at 1 client |
| `\ChPcdlScale` | 11.1 | 2PCDL tps at 32 clients / at 1 client |
| `\ChPcdlReqPerUnit` | 1.50 | HTTP requests per committed unit at 32 clients, pcdl |
| `\ChPcdlPNinetyFive` | 436~ms | p95 latency at 32 clients, pcdl |
| `\ChNogcReqPerUnit` | 7.04 | HTTP requests per committed unit at 32 clients, pcdlnogc |
| `\ChNogcPNinetyFive` | 2,631~ms | p95 latency at 32 clients, pcdlnogc |
| `\ChSerialReqPerUnit` | 7.05 | HTTP requests per committed unit at 32 clients, serial |
| `\ChSerialPNinetyFive` | 3,446~ms | p95 latency at 32 clients, serial |
| `\ChRawReqPerUnit` | 3.02 | HTTP requests per committed unit at 32 clients, raw |
| `\ChRawPNinetyFive` | 2,254~ms | p95 latency at 32 clients, raw |
| `\ChRawgcReqPerUnit` | 1.13 | HTTP requests per committed unit at 32 clients, rawgc |
| `\ChRawgcPNinetyFive` | 193~ms | p95 latency at 32 clients, rawgc |
| `\ChRawdirectReqPerUnit` | 2.01 | HTTP requests per committed unit at 32 clients, rawdirect |
| `\ChRawdirectPNinetyFive` | 392~ms | p95 latency at 32 clients, rawdirect |
| `\ChRawdirectgcReqPerUnit` | 1.07 | HTTP requests per committed unit at 32 clients, rawdirectgc |
| `\ChRawdirectgcPNinetyFive` | 193~ms | p95 latency at 32 clients, rawdirectgc |
| `\ChPcdlCrashTps` | 44.9 | E1c tps, pcdl |
| `\ChPcdlCrashViol` | 0 of 5 | E1c runs with a violated invariant, pcdl |
| `\ChPcdlCrashMism` | 0 of 5 | E1c runs with a per-document mismatch, pcdl |
| `\ChPcdlDisconnects` | 422 | E1c client disconnects in total, pcdl |
| `\ChRawCrashViol` | 5 of 5 | E1c runs with a violated invariant, raw |
| `\ChRawCrashMism` | 5 of 5 | E1c runs with a per-document mismatch, raw |
| `\ChRawDisconnects` | 526 | E1c client disconnects in total, raw |
| `\ChPcdlKTwoUni` | 72.3 | 2PCDL tps, k=2, zipf=0.0 |
| `\ChPcdlKTwoZipf` | 60.4 | 2PCDL tps, k=2, zipf=0.99 |
| `\ChPcdlKSixteenUni` | 69.8 | 2PCDL tps, k=16, zipf=0.0 |
| `\ChPcdlKSixteenZipf` | 28.3 | 2PCDL tps, k=16, zipf=0.99 |
| `\ChPcdlSizeViol` | 0 of 24 | E2 2PCDL runs with a violated invariant |
| `\ChRawSizeViol` | 24 of 24 | E2 Unprotected runs with a violated invariant |
| `\ChSizeCostRange` | 0.4--1.3 | Unprotected / 2PCDL tps over E2 cells |
| `\ChPartsOne` | 108 | 2PCDL tps with 1 partitioned managers |
| `\ChPartsOneWaves` | 15.2 | waves per request with 1 managers |
| `\ChPartsTwo` | 97.6 | 2PCDL tps with 2 partitioned managers |
| `\ChPartsTwoWaves` | 7.7 | waves per request with 2 managers |
| `\ChPartsFour` | 65.3 | 2PCDL tps with 4 partitioned managers |
| `\ChPartsFourWaves` | 3.8 | waves per request with 4 managers |
| `\ChTpccPcdlViol` | 0 of 9 | E4 runs with a violated TPC-C condition, pcdl |
| `\ChTpccPcdlMultiRuns` | 6 | E4 runs with >1 client, pcdl |
| `\ChTpccPcdlTps` | 31.4 | E4 tps at 32 clients, pcdl |
| `\ChTpccSerialViol` | 0 of 9 | E4 runs with a violated TPC-C condition, serial |
| `\ChTpccSerialMultiRuns` | 6 | E4 runs with >1 client, serial |
| `\ChTpccSerialTps` | 6.5 | E4 tps at 32 clients, serial |
| `\ChTpccRawViol` | 6 of 9 | E4 runs with a violated TPC-C condition, raw |
| `\ChTpccRawMultiRuns` | 6 | E4 runs with >1 client, raw |
| `\ChTpccRawTps` | 15.6 | E4 tps at 32 clients, raw |
| `\ChTpccPcdlOverSerial` | 4.8 | E4 2PCDL / serial tps at 32 clients |
| `\ChPcdlAuditEffect` | -4\% | throughput change with the auditor off, pcdl, 16 clients |
| `\ChPcdlAuditLower` | 4\% | how much lower the throughput is with the auditor off, pcdl, 16 clients |
| `\ChRawAuditEffect` | -1\% | throughput change with the auditor off, raw, 16 clients |
| `\ChRawAuditLower` | 1\% | how much lower the throughput is with the auditor off, raw, 16 clients |
| `\ChHangs` | 18 | E6 hung requests |
| `\ChHangCancelled` | 252 | E6 watchdog cancellations |
| `\ChHangAborted` | 41 | E6 aborted transactions |
| `\ChHangFenced` | 112 | E6 late writes rejected or shadowed |
| `\ChHangApplied` | 30 | E6 late writes that took effect |
| `\ChHangViol` | 0 of 5 | E6 runs with a violated invariant |
| `\ChHangMism` | 0 of 5 | E6 runs with a per-document mismatch |
| `\ChCreateErrs` | 24 | E6b record-create requests failed and delayed |
| `\ChLateCreateFenced` | 41 | E6b late record creates rejected by a tombstone |
| `\ChLateCreateApplied` | 0 | E6b late record creates that took effect |
| `\ChLateDocFenced` | 20 | E6b late document writes rejected |
| `\ChCreateAborted` | 46 | E6b transactions that returned an error |
| `\ChCreateViol` | 0 of 5 | E6b runs with a violated invariant |
| `\ChCreateMism` | 0 of 5 | E6b runs with a per-document mismatch |
| `\ChLcRuns` | 5 | E15 runs |
| `\ChLcTxns` | 2,000 | E15 transactions over all runs |
| `\ChLcAborted` | 452 | E15 rolled-back transactions |
| `\ChLcInjected` | 229 | E15 requests with a document create failed and delayed |
| `\ChLcLateInserts` | 295 | E15 verified INSERTs sent late |
| `\ChLcResurrected` | 0 | E15 rolled-back creates visible at the end |
| `\ChLcOk` | 5 of 5 | E15 runs that pass every check |
| `\ChFOne` | 112 | E8 tps, pcdlf1 |
| `\ChFOneReq` | 1.47 | E8 HTTP requests per unit, pcdlf1 |
| `\ChFTwo` | 73.6 | E8 tps, pcdlf2 |
| `\ChFTwoReq` | 1.89 | E8 HTTP requests per unit, pcdlf2 |
| `\ChFFour` | 46.6 | E8 tps, pcdlf4 |
| `\ChFFourReq` | 2.68 | E8 HTTP requests per unit, pcdlf4 |
| `\ChFEight` | 33.6 | E8 tps, pcdlf8 |
| `\ChFEightReq` | 4.08 | E8 HTTP requests per unit, pcdlf8 |
| `\ChFThirtyTwo` | 30.5 | E8 tps, pcdlf32 |
| `\ChFThirtyTwoReq` | 7.04 | E8 HTTP requests per unit, pcdlf32 |
| `\ChFNone` | 30.7 | E8 tps, pcdlnogc |
| `\ChFNoneReq` | 7.04 | E8 HTTP requests per unit, pcdlnogc |
| `\ChFBest` | 1 | E8 requests in flight with the highest tps |
| `\ChFBestTps` | 112 | E8 highest tps over F |
| `\ChFBestOverNone` | 3.6 | E8 best-F tps / no group commit |
| `\ChFThirtyTwoOverNone` | 1.0 | E8 F=32 tps / no group commit (same concurrency bound) |
| `\ChSustFirst` | 97.6 | E9 mean tps over the first 5 minutes |
| `\ChSustLast` | 87.7 | E9 mean tps over the last 5 minutes |
| `\ChSustLastPct` | 90\% | E9 mean tps over the last 5 minutes as a percentage of the first 5 |
| `\ChSustTxns` | 111,223 | E9 committed transactions in 20 minutes |
| `\ChSustEarly` | 94.5 | E9 mean interval tps over the first 15 minutes |
| `\ChSustMin` | 74.7 | E9 lowest 30-second interval tps |
| `\ChSustMetaMB` | 1.5 | E9 record index/table size at the end (MiB) |
| `\ChSustMetaMaxMB` | 1.5 | E9 largest record index/table size (MiB) |
| `\ChSustMetaMaxGB` | 0.0 | E9 largest record index/table size (GiB) |
| `\ChSustMetaRows` | 111,706 | E9 record documents/rows at the end |
| `\ChSustRecordsMax` | 32 | E9 most live records in a sample |
| `\ChSustDataFirstMB` | 2 | E9 document storage at the first sample (MiB) |
| `\ChSustDataMB` | 3 | E9 document storage at the end (MiB) |
| `\ChSustMetaFirstMB` | 0.1 | E9 record storage at the first sample (MiB) |
| `\ChSustBytesPerTxn` | 14 | E9 record bytes at the end per committed transaction |
| `\ChTombGiBPerBillion` | 13 | E9 record-table growth per 10^9 transactions at the measured bytes per transaction, GiB |
| `\ChRecThirtyTwoWOne` | 2,276~ms | E10 recovery time, 32 records, 1 workers |
| `\ChRecThirtyTwoWSixteen` | 255~ms | E10 recovery time, 32 records, 16 workers |
| `\ChRecThirtyTwoWSixtyFour` | 139~ms | E10 recovery time, 32 records, 64 workers |
| `\ChRecBigWOne` | 83,608~ms | E10 recovery time, 1024 records, 1 workers |
| `\ChRecBigWSixteen` | 10,320~ms | E10 recovery time, 1024 records, 16 workers |
| `\ChRecBigWSixtyFour` | 4,262~ms | E10 recovery time, 1024 records, 64 workers |
| `\ChRecSpeedup` | 19.6 | E10 recovery speedup, 1024 records, 64 vs 1 worker |
| `\ChRecOK` | 36 of 36 | E10 repetitions with every record finished and every redo in place |
| `\ChBAllOK` | 90 of 90 | B3 repetitions with all checks passing |
| `\ChBRuns` | 90 | B3 repetitions |
| `\ChBIncomplete` | 545 | B3 unfinished transactions recovered |
| `\ChBMaxRecovery` | 906~ms | B3 longest recovery |
| `\ChBReconcile` | 90 of 90 | B3 repetitions passing the outcome reconciliation |
| `\ChBAcked` | 7,940 | B3 acknowledged commits checked |
| `\ChBUnknown` | 128 | B3 transactions with unknown outcome at the crash |
| `\ChBUnknownApplied` | 53 | B3 unknown-outcome transactions found applied entirely |
| `\ChBMarkerFail` | 0 | B3 transactions failing the effect-marker check |
| `\ChShareRecord` | 57\% | share of latency in record create+delete, 32 clients |
| `\ChShareWrite` | 31\% | share of latency in document writes, 32 clients |
| `\ChShareLock` | 4\% | share of latency in lock acquisition, 32 clients |
| `\ChShareRead` | 8\% | share of latency in the batched read, 32 clients |
| `\ChResid` | 0.14~ms | largest residual of the phase sum |
| `\ChResidCellMax` | 0.12~ms | largest residual of the phase sum among the rows of the phase table (mean over the runs of a row) |
| `\ChBatchWaves` | 15.2 | waves per group-commit request, 32 clients |
| `\GPcdlSixteen` | 585 | E11 tps, pcdl, 16 clients |
| `\GPcdlSixteenReq` | 1.39 | E11 HTTP requests per unit, pcdl, 16 clients |
| `\GPcdlSixteenP` | 48~ms | E11 p95, pcdl, 16 clients |
| `\GCgSixteen` | 534 | E11 tps, cg, 16 clients |
| `\GCgSixteenReq` | 4.12 | E11 HTTP requests per unit, cg, 16 clients |
| `\GCgSixteenP` | 87~ms | E11 p95, cg, 16 clients |
| `\GCggcSixteen` | 496 | E11 tps, cggc, 16 clients |
| `\GCggcSixteenReq` | 1.47 | E11 HTTP requests per unit, cggc, 16 clients |
| `\GCggcSixteenP` | 57~ms | E11 p95, cggc, 16 clients |
| `\GPcdlThirtyTwo` | 832 | E11 tps, pcdl, 32 clients |
| `\GPcdlThirtyTwoReq` | 1.20 | E11 HTTP requests per unit, pcdl, 32 clients |
| `\GPcdlThirtyTwoP` | 80~ms | E11 p95, pcdl, 32 clients |
| `\GCgThirtyTwo` | 533 | E11 tps, cg, 32 clients |
| `\GCgThirtyTwoReq` | 4.25 | E11 HTTP requests per unit, cg, 32 clients |
| `\GCgThirtyTwoP` | 108~ms | E11 p95, cg, 32 clients |
| `\GCggcThirtyTwo` | 684 | E11 tps, cggc, 32 clients |
| `\GCggcThirtyTwoReq` | 1.39 | E11 HTTP requests per unit, cggc, 32 clients |
| `\GCggcThirtyTwoP` | 96~ms | E11 p95, cggc, 32 clients |
| `\GPcdlOverCggc` | 1.2 | E11 2PCDL / grouped client-coordinated tps, 32 clients |
| `\GPcdlOverCg` | 1.6 | E11 2PCDL / client-coordinated tps, 32 clients |
| `\EsBMerged` | 771 | E8b tps, pcdl |
| `\EsBMergedReq` | 1.20 | E8b HTTP requests per unit, pcdl |
| `\EsBUnmerged` | 111 | E8b tps, pcdlf1u |
| `\EsBUnmergedReq` | 4.01 | E8b HTTP requests per unit, pcdlf1u |
| `\EsBNoGc` | 615 | E8b tps, pcdlnogc |
| `\EsBNoGcReq` | 4.00 | E8b HTTP requests per unit, pcdlnogc |
| `\EsBMergeGain` | 7.0 | E8b merged / unmerged tps at one request in flight |
| `\EsBMergeOverConc` | 1.3 | E8b merged F=1 / no group commit tps |
| `\EsTbPcdl` | 580 | E4b tps at 32 clients, pcdl |
| `\EsTbPcdlReq` | 1.45 | E4b HTTP requests per unit, pcdl |
| `\EsTbRaw` | 1,682 | E4b tps at 32 clients, raw |
| `\EsTbRawReq` | 2.00 | E4b HTTP requests per unit, raw |
| `\EsTbRawgc` | 2,256 | E4b tps at 32 clients, rawgc |
| `\EsTbRawgcReq` | 1.06 | E4b HTTP requests per unit, rawgc |
| `\ChBMerged` | 107 | E8b tps, pcdl |
| `\ChBMergedReq` | 1.51 | E8b HTTP requests per unit, pcdl |
| `\ChBUnmerged` | 9.9 | E8b tps, pcdlf1u |
| `\ChBUnmergedReq` | 7.10 | E8b HTTP requests per unit, pcdlf1u |
| `\ChBNoGc` | 30.5 | E8b tps, pcdlnogc |
| `\ChBNoGcReq` | 7.04 | E8b HTTP requests per unit, pcdlnogc |
| `\ChBMergeGain` | 10.8 | E8b merged / unmerged tps at one request in flight |
| `\ChBMergeOverConc` | 3.5 | E8b merged F=1 / no group commit tps |
| `\ChTbPcdl` | 35.3 | E4b tps at 32 clients, pcdl |
| `\ChTbPcdlReq` | 4.27 | E4b HTTP requests per unit, pcdl |
| `\ChTbRaw` | 15.8 | E4b tps at 32 clients, raw |
| `\ChTbRawReq` | 7.68 | E4b HTTP requests per unit, raw |
| `\ChTbRawgc` | 106 | E4b tps at 32 clients, rawgc |
| `\ChTbRawgcReq` | 2.94 | E4b HTTP requests per unit, rawgc |
| `\ChTbRawdirect` | 62.6 | E4b tps at 32 clients, rawdirect |
| `\ChTbRawdirectReq` | 5.05 | E4b HTTP requests per unit, rawdirect |
| `\ChTbRawdirectgc` | 116 | E4b tps at 32 clients, rawdirectgc |
| `\ChTbRawdirectgcReq` | 2.74 | E4b HTTP requests per unit, rawdirectgc |
| `\EsCrossExpSpread` | 24\% | 2PCDL at 32 clients: (highest - lowest) / highest mean tps over the 5 experiments that run this configuration |
| `\ChCrossExpSpread` | 4\% | 2PCDL at 32 clients: (highest - lowest) / highest mean tps over the 4 experiments that run this configuration |
| `\TPcdlEightPAll` | 302~ms | E2t p95 over every measured unit, pcdl, k=8 |
| `\TPcdlEightAb` | 0\% | E2t share of measured units abandoned, pcdl, k=8 |
| `\TCgEightPAll` | 234~ms | E2t p95 over every measured unit, cg, k=8 |
| `\TCgEightAb` | 6\% | E2t share of measured units abandoned, cg, k=8 |
| `\TCggcEightPAll` | 233~ms | E2t p95 over every measured unit, cggc, k=8 |
| `\TCggcEightAb` | 8\% | E2t share of measured units abandoned, cggc, k=8 |
| `\TPcdlSixteenPAll` | 403~ms | E2t p95 over every measured unit, pcdl, k=16 |
| `\TPcdlSixteenAb` | 0\% | E2t share of measured units abandoned, pcdl, k=16 |
| `\TCgSixteenPAll` | 393~ms | E2t p95 over every measured unit, cg, k=16 |
| `\TCgSixteenAb` | 9\% | E2t share of measured units abandoned, cg, k=16 |
| `\TCggcSixteenPAll` | 317~ms | E2t p95 over every measured unit, cggc, k=16 |
| `\TCggcSixteenAb` | 8\% | E2t share of measured units abandoned, cggc, k=16 |
| `\SPcdlRuns` | 3 | E13 runs (seeds), pcdl |
| `\SPcdlFirst` | 694 | E13 mean tps, first 5 minutes, mean over seeds, pcdl |
| `\SPcdlLast` | 631 | E13 mean tps, last 5 minutes, mean over seeds, pcdl |
| `\SPcdlTxns` | 788,500 | E13 committed in 20 minutes, mean over seeds, pcdl |
| `\SPcdlMin` | 286 | E13 slowest 30 s interval tps over all seeds, pcdl |
| `\SPcdlPnf` | 100~ms | E13 p95 latency, mean over seeds, pcdl |
| `\SPcdlMetaMax` | 3,385 | E13 largest record/status index MiB, mean over seeds, pcdl |
| `\SPcdlDataMax` | 3,669 | E13 largest document storage MiB, mean over seeds, pcdl |
| `\SPcdlViol` | 0 of 3 | E13 runs whose final snapshot violates the invariant, pcdl |
| `\SCggcRuns` | 3 | E13 runs (seeds), cggc |
| `\SCggcFirst` | 570 | E13 mean tps, first 5 minutes, mean over seeds, cggc |
| `\SCggcLast` | 544 | E13 mean tps, last 5 minutes, mean over seeds, cggc |
| `\SCggcTxns` | 664,560 | E13 committed in 20 minutes, mean over seeds, cggc |
| `\SCggcMin` | 342 | E13 slowest 30 s interval tps over all seeds, cggc |
| `\SCggcPnf` | 111~ms | E13 p95 latency, mean over seeds, cggc |
| `\SCggcMetaMax` | 36 | E13 largest record/status index MiB, mean over seeds, cggc |
| `\SCggcDataMax` | 5,566 | E13 largest document storage MiB, mean over seeds, cggc |
| `\SCommitLeadMin` | 10\% | E13 smallest per-seed lead of the 20-minute commit count of pcdl over cggc, relative to cggc |
| `\SCommitLeadMax` | 32\% | E13 largest per-seed lead of the 20-minute commit count of pcdl over cggc, relative to cggc |
| `\SCggcViol` | 0 of 3 | E13 runs whose final snapshot violates the invariant, cggc |
| `\SRawgcRuns` | 3 | E13 runs (seeds), rawgc |
| `\SRawgcFirst` | 1,554 | E13 mean tps, first 5 minutes, mean over seeds, rawgc |
| `\SRawgcLast` | 1,573 | E13 mean tps, last 5 minutes, mean over seeds, rawgc |
| `\SRawgcTxns` | 1,858,060 | E13 committed in 20 minutes, mean over seeds, rawgc |
| `\SRawgcMin` | 887 | E13 slowest 30 s interval tps over all seeds, rawgc |
| `\SRawgcPnf` | 69~ms | E13 p95 latency, mean over seeds, rawgc |
| `\SRawgcDataMax` | 4,408 | E13 largest document storage MiB, mean over seeds, rawgc |
| `\SRawgcViol` | 3 of 3 | E13 runs whose final snapshot violates the invariant, rawgc |
| `\EsFailRuns` | 3 | E14 runs, es |
| `\EsFailOff` | 61 | E14 mean power-off time, s into the window, es |
| `\EsFailOn` | 181 | E14 mean power-on time, s, es |
| `\EsFailUp` | 204 | E14 mean engine restart time, s, es |
| `\EsFailBefore` | 722 | E14 mean tps before the power-off, es |
| `\EsFailStallMean` | 33 | E14 mean stall, s, es |
| `\EsFailStallMin` | 31 | E14 shortest stall (longest stretch below half the earlier tps between power-off and power-on), s, es |
| `\EsFailStallMax` | 35 | E14 longest stall, s, es |
| `\EsFailDown` | 416 | E14 mean tps while the host is off, es |
| `\EsFailAfter` | 372 | E14 mean tps from the engine restart to the end, es |
| `\EsFailErrors` | 12 | E14 transactions that returned an error, all runs, es |
| `\EsFailCommitted` | 407,531 | E14 committed transactions, all runs, es |
| `\EsFailMaxS` | 33 | E14 longest committed-transaction latency, s, es |
| `\EsFailLockMaxS` | 33 | E14 longest lock wait of a committed transaction, s, es |
| `\EsFailCancelled` | 23 | E14 executors the watchdog cancelled, all runs, es |
| `\EsFailViol` | 0 of 3 | E14 runs with a violated invariant, es |
| `\EsFailTraceSeed` | 1 | E14 seed of the traced run shown in the figure, es |
| `\EsFailUnassigned` | 16 | E14 traced run: most unassigned shard copies |
| `\EsFailYellow` | 105 | E14 traced run: first sample with unassigned shard copies, s |
| `\EsFailRebuild` | 166 | E14 traced run: first sample with a shard copy being rebuilt, s |
| `\EsFailRebuildEnd` | 298 | E14 traced run: last sample with a shard copy being rebuilt or relocated, s |
| `\ChFailRuns` | 3 | E14 runs, ch |
| `\ChFailOff` | 63 | E14 mean power-off time, s into the window, ch |
| `\ChFailOn` | 183 | E14 mean power-on time, s, ch |
| `\ChFailUp` | 207 | E14 mean engine restart time, s, ch |
| `\ChFailBefore` | 99.0 | E14 mean tps before the power-off, ch |
| `\ChFailStallMean` | 0 | E14 mean stall, s, ch |
| `\ChFailStallMin` | 0 | E14 shortest stall (longest stretch below half the earlier tps between power-off and power-on), s, ch |
| `\ChFailStallMax` | 0 | E14 longest stall, s, ch |
| `\ChFailDown` | 105 | E14 mean tps while the host is off, ch |
| `\ChFailAfter` | 91.3 | E14 mean tps from the engine restart to the end, ch |
| `\ChFailErrors` | 0 | E14 transactions that returned an error, all runs, ch |
| `\ChFailCommitted` | 88,910 | E14 committed transactions, all runs, ch |
| `\ChFailMaxS` | 2 | E14 longest committed-transaction latency, s, ch |
| `\ChFailLockMaxS` | 2 | E14 longest lock wait of a committed transaction, s, ch |
| `\ChFailCancelled` | 0 | E14 executors the watchdog cancelled, all runs, ch |
| `\ChFailViol` | 0 of 3 | E14 runs with a violated invariant, ch |
| `\ChFailTraceSeed` | 1 | E14 seed of the traced run shown in the figure, ch |
| `\ChFailRejoin` | 22 | E14 traced run: s from the power-on until all three replicas answer, none read-only |
| `\ChFailBroken` | 643 | E14 mean data parts the restarted replica found broken and fetched again |
| `\ChNativeTxnErrors` | 0 | E7 native-transaction units that failed |
| `\Takeovers` | 1 | watchdog takeovers in the reported runs |
| `\ChNativeTxnViol` | 10 of 15 | E7 runs with a violated invariant, chtxn |
| `\ChNativeTxnMism` | 10 of 15 | E7 runs with a per-document mismatch, chtxn |
| `\ChNativeTxnTps` | 142 | E7 tps at 16 clients, chtxn |
| `\ChNativeTxnViolMulti` | 10 of 10 | E7 runs with >1 client and a violated invariant, chtxn |
| `\ChNativeTxnMultiRuns` | 10 | E7 runs with >1 client, chtxn |
| `\ChNativePcdlViol` | 0 of 15 | E7 runs with a violated invariant, pcdl |
| `\ChNativePcdlMism` | 0 of 15 | E7 runs with a per-document mismatch, pcdl |
| `\ChNativePcdlTps` | 178 | E7 tps at 16 clients, pcdl |
| `\ChNativePcdlViolMulti` | 0 of 10 | E7 runs with >1 client and a violated invariant, pcdl |
| `\ChNativePcdlMultiRuns` | 10 | E7 runs with >1 client, pcdl |
| `\ChNativeRawViol` | 10 of 15 | E7 runs with a violated invariant, raw |
| `\ChNativeRawMism` | 10 of 15 | E7 runs with a per-document mismatch, raw |
| `\ChNativeRawTps` | 134 | E7 tps at 16 clients, raw |
| `\ChNativeRawViolMulti` | 10 of 10 | E7 runs with >1 client and a violated invariant, raw |
| `\ChNativeRawMultiRuns` | 10 | E7 runs with >1 client, raw |
| `\AgSeeds` | 5 | agent framework seeds per configuration |
| `\AgWorkers` | 6 | concurrent agent workers per run |
| `\AgTurnsPerWorker` | 4 | turns per worker per run |
| `\AgTurnsPerRun` | 24 | submitted agent turns per run |
| `\AgWorkspaces` | 4 | shared workspaces (Mem0) or stateful agents (Letta) per run |
| `\AgFailPct` | 15\% | mid-turn engine-write fault probability |
| `\AgRetryCap` | 8 | maximum reconnaissance or conditional-write attempts per turn |
| `\AgCellTurns` | 120 | total agent turns per 5-run configuration cell |
| `\AgVecDims` | 1{,}536 | embedding dimensions (text-embedding-3-small) |
| `\AgCoreCap` | 4 | Letta core memory block capacity in lines |
| `\AgPollMs` | 50~ms | background reader poll interval |
| `\AgPcdlTotalRuns` | 20 | total 2PCDL runs across Mem0 and Letta on both engines |
| `\AgPcdlViolTotal` | 0 of 20 | 2PCDL agent runs with any anomaly or fractured read |
| `\AgPcdlqTotalRuns` | 20 | total 2PCDL + turn queue runs across Mem0 and Letta on both engines |
| `\AgPcdlqViolTotal` | 0 of 20 | 2PCDL + turn queue agent runs with any anomaly or fractured read |
| `\AgPcdlqRetriesMax` | 0.0 | max reconnaissance retries in any 2PCDL + turn queue run |
| `\EsAgCgTotalRuns` | 10 | total Client-coordinated agent runs on Elasticsearch |
| `\EsAgCgViolTotal` | 0 of 10 | Client-coordinated agent runs with any anomaly or fractured read |
| `\EsAgMemzPcdlTurnS` | 5.93~s | es mem0 pcdl mean turn latency (s) |
| `\EsAgMemzPcdlWriteMs` | 85~ms | es mem0 pcdl mean engine write/commit time (ms) |
| `\EsAgMemzPcdlShare` | 1.5\% | es mem0 pcdl engine write share of turn time |
| `\EsAgMemzPcdlRetries` | 16.4 | es mem0 pcdl mean retries per run |
| `\EsAgMemzPcdlCorruptRuns` | 0 of 5 | es mem0 pcdl runs with post-run state corruption |
| `\EsAgMemzPcdlFracRuns` | 0 of 5 | es mem0 pcdl runs with fractured reads |
| `\EsAgMemzPcdlViolRuns` | 0 of 5 | es mem0 pcdl runs with any violation |
| `\EsAgMemzPcdlAbandoned` | 0 | es mem0 pcdl turns abandoned at retry cap across 5 runs |
| `\EsAgMemzPcdlLost` | 0 | es mem0 pcdl total lost updates over 5 runs |
| `\EsAgMemzPcdlPartial` | 0 | es mem0 pcdl total partial/dangling writes over 5 runs |
| `\EsAgMemzPcdlqTurnS` | 7.16~s | es mem0 pcdl_queue mean turn latency (s) |
| `\EsAgMemzPcdlqWriteMs` | 90~ms | es mem0 pcdl_queue mean engine write/commit time (ms) |
| `\EsAgMemzPcdlqShare` | 1.3\% | es mem0 pcdl_queue engine write share of turn time |
| `\EsAgMemzPcdlqRetries` | 0.0 | es mem0 pcdl_queue mean retries per run |
| `\EsAgMemzPcdlqCorruptRuns` | 0 of 5 | es mem0 pcdl_queue runs with post-run state corruption |
| `\EsAgMemzPcdlqFracRuns` | 0 of 5 | es mem0 pcdl_queue runs with fractured reads |
| `\EsAgMemzPcdlqViolRuns` | 0 of 5 | es mem0 pcdl_queue runs with any violation |
| `\EsAgMemzPcdlqAbandoned` | 0 | es mem0 pcdl_queue turns abandoned at retry cap across 5 runs |
| `\EsAgMemzPcdlqQueueS` | 3.31~s | es mem0 pcdl_queue mean queue wait (s) |
| `\EsAgMemzPcdlqLost` | 0 | es mem0 pcdl_queue total lost updates over 5 runs |
| `\EsAgMemzPcdlqPartial` | 0 | es mem0 pcdl_queue total partial/dangling writes over 5 runs |
| `\EsAgMemzCgTurnS` | 5.80~s | es mem0 cg mean turn latency (s) |
| `\EsAgMemzCgWriteMs` | 91~ms | es mem0 cg mean engine write/commit time (ms) |
| `\EsAgMemzCgShare` | 1.6\% | es mem0 cg engine write share of turn time |
| `\EsAgMemzCgRetries` | 16.0 | es mem0 cg mean retries per run |
| `\EsAgMemzCgCorruptRuns` | 0 of 5 | es mem0 cg runs with post-run state corruption |
| `\EsAgMemzCgFracRuns` | 0 of 5 | es mem0 cg runs with fractured reads |
| `\EsAgMemzCgViolRuns` | 0 of 5 | es mem0 cg runs with any violation |
| `\EsAgMemzCgAbandoned` | 0 | es mem0 cg turns abandoned at retry cap across 5 runs |
| `\EsAgMemzCgLost` | 0 | es mem0 cg total lost updates over 5 runs |
| `\EsAgMemzCgPartial` | 0 | es mem0 cg total partial/dangling writes over 5 runs |
| `\EsAgMemzCwTurnS` | 3.94~s | es mem0 cw_retry mean turn latency (s) |
| `\EsAgMemzCwWriteMs` | 58~ms | es mem0 cw_retry mean engine write/commit time (ms) |
| `\EsAgMemzCwShare` | 1.5\% | es mem0 cw_retry engine write share of turn time |
| `\EsAgMemzCwRetries` | 9.8 | es mem0 cw_retry mean retries per run |
| `\EsAgMemzCwCorruptRuns` | 5 of 5 | es mem0 cw_retry runs with post-run state corruption |
| `\EsAgMemzCwFracRuns` | 5 of 5 | es mem0 cw_retry runs with fractured reads |
| `\EsAgMemzCwViolRuns` | 5 of 5 | es mem0 cw_retry runs with any violation |
| `\EsAgMemzCwAbandoned` | 0 | es mem0 cw_retry turns abandoned at retry cap across 5 runs |
| `\EsAgMemzCwLost` | 0 | es mem0 cw_retry total lost updates over 5 runs |
| `\EsAgMemzCwPartial` | 303 | es mem0 cw_retry total partial/dangling writes over 5 runs |
| `\EsAgMemzRawTurnS` | 3.26~s | es mem0 unprotected mean turn latency (s) |
| `\EsAgMemzRawWriteMs` | 61~ms | es mem0 unprotected mean engine write/commit time (ms) |
| `\EsAgMemzRawShare` | 1.9\% | es mem0 unprotected engine write share of turn time |
| `\EsAgMemzRawRetries` | 0.0 | es mem0 unprotected mean retries per run |
| `\EsAgMemzRawCorruptRuns` | 5 of 5 | es mem0 unprotected runs with post-run state corruption |
| `\EsAgMemzRawFracRuns` | 5 of 5 | es mem0 unprotected runs with fractured reads |
| `\EsAgMemzRawViolRuns` | 5 of 5 | es mem0 unprotected runs with any violation |
| `\EsAgMemzRawAbandoned` | 0 | es mem0 unprotected turns abandoned at retry cap across 5 runs |
| `\EsAgMemzRawLost` | 7 | es mem0 unprotected total lost updates over 5 runs |
| `\EsAgMemzRawPartial` | 9 | es mem0 unprotected total partial/dangling writes over 5 runs |
| `\EsAgMemzTurnRatio` | 1.8 | es mem0 2PCDL / Unprotected mean turn latency ratio |
| `\EsAgMemzPcdlqTurnRatio` | 2.2 | es mem0 2PCDL+queue / Unprotected mean turn latency ratio |
| `\EsAgLettaPcdlTurnS` | 4.34~s | es letta pcdl mean turn latency (s) |
| `\EsAgLettaPcdlWriteMs` | 19~ms | es letta pcdl mean engine write/commit time (ms) |
| `\EsAgLettaPcdlShare` | 0.4\% | es letta pcdl engine write share of turn time |
| `\EsAgLettaPcdlRetries` | 21.0 | es letta pcdl mean retries per run |
| `\EsAgLettaPcdlCorruptRuns` | 0 of 5 | es letta pcdl runs with post-run state corruption |
| `\EsAgLettaPcdlFracRuns` | 0 of 5 | es letta pcdl runs with fractured reads |
| `\EsAgLettaPcdlViolRuns` | 0 of 5 | es letta pcdl runs with any violation |
| `\EsAgLettaPcdlAbandoned` | 2 | es letta pcdl turns abandoned at retry cap across 5 runs |
| `\EsAgLettaPcdlMissing` | 0 | es letta pcdl total missing facts over 5 runs |
| `\EsAgLettaPcdlDup` | 0 | es letta pcdl total duplicate-tier facts over 5 runs |
| `\EsAgLettaPcdlqTurnS` | 4.61~s | es letta pcdl_queue mean turn latency (s) |
| `\EsAgLettaPcdlqWriteMs` | 16~ms | es letta pcdl_queue mean engine write/commit time (ms) |
| `\EsAgLettaPcdlqShare` | 0.4\% | es letta pcdl_queue engine write share of turn time |
| `\EsAgLettaPcdlqRetries` | 0.0 | es letta pcdl_queue mean retries per run |
| `\EsAgLettaPcdlqCorruptRuns` | 0 of 5 | es letta pcdl_queue runs with post-run state corruption |
| `\EsAgLettaPcdlqFracRuns` | 0 of 5 | es letta pcdl_queue runs with fractured reads |
| `\EsAgLettaPcdlqViolRuns` | 0 of 5 | es letta pcdl_queue runs with any violation |
| `\EsAgLettaPcdlqAbandoned` | 0 | es letta pcdl_queue turns abandoned at retry cap across 5 runs |
| `\EsAgLettaPcdlqQueueS` | 2.18~s | es letta pcdl_queue mean queue wait (s) |
| `\EsAgLettaPcdlqMissing` | 0 | es letta pcdl_queue total missing facts over 5 runs |
| `\EsAgLettaPcdlqDup` | 0 | es letta pcdl_queue total duplicate-tier facts over 5 runs |
| `\EsAgLettaCgTurnS` | 4.55~s | es letta cg mean turn latency (s) |
| `\EsAgLettaCgWriteMs` | 147~ms | es letta cg mean engine write/commit time (ms) |
| `\EsAgLettaCgShare` | 3.3\% | es letta cg engine write share of turn time |
| `\EsAgLettaCgRetries` | 19.6 | es letta cg mean retries per run |
| `\EsAgLettaCgCorruptRuns` | 0 of 5 | es letta cg runs with post-run state corruption |
| `\EsAgLettaCgFracRuns` | 0 of 5 | es letta cg runs with fractured reads |
| `\EsAgLettaCgViolRuns` | 0 of 5 | es letta cg runs with any violation |
| `\EsAgLettaCgAbandoned` | 1 | es letta cg turns abandoned at retry cap across 5 runs |
| `\EsAgLettaCgMissing` | 0 | es letta cg total missing facts over 5 runs |
| `\EsAgLettaCgDup` | 0 | es letta cg total duplicate-tier facts over 5 runs |
| `\EsAgLettaCwTurnS` | 4.51~s | es letta cw_retry mean turn latency (s) |
| `\EsAgLettaCwWriteMs` | 22~ms | es letta cw_retry mean engine write/commit time (ms) |
| `\EsAgLettaCwShare` | 0.5\% | es letta cw_retry engine write share of turn time |
| `\EsAgLettaCwRetries` | 18.2 | es letta cw_retry mean retries per run |
| `\EsAgLettaCwCorruptRuns` | 3 of 5 | es letta cw_retry runs with post-run state corruption |
| `\EsAgLettaCwFracRuns` | 0 of 5 | es letta cw_retry runs with fractured reads |
| `\EsAgLettaCwViolRuns` | 3 of 5 | es letta cw_retry runs with any violation |
| `\EsAgLettaCwAbandoned` | 0 | es letta cw_retry turns abandoned at retry cap across 5 runs |
| `\EsAgLettaCwMissing` | 0 | es letta cw_retry total missing facts over 5 runs |
| `\EsAgLettaCwDup` | 3 | es letta cw_retry total duplicate-tier facts over 5 runs |
| `\EsAgLettaRawTurnS` | 2.35~s | es letta unprotected mean turn latency (s) |
| `\EsAgLettaRawWriteMs` | 16~ms | es letta unprotected mean engine write/commit time (ms) |
| `\EsAgLettaRawShare` | 0.7\% | es letta unprotected engine write share of turn time |
| `\EsAgLettaRawRetries` | 0.0 | es letta unprotected mean retries per run |
| `\EsAgLettaRawCorruptRuns` | 5 of 5 | es letta unprotected runs with post-run state corruption |
| `\EsAgLettaRawFracRuns` | 5 of 5 | es letta unprotected runs with fractured reads |
| `\EsAgLettaRawViolRuns` | 5 of 5 | es letta unprotected runs with any violation |
| `\EsAgLettaRawAbandoned` | 0 | es letta unprotected turns abandoned at retry cap across 5 runs |
| `\EsAgLettaRawMissing` | 47 | es letta unprotected total missing facts over 5 runs |
| `\EsAgLettaRawDup` | 0 | es letta unprotected total duplicate-tier facts over 5 runs |
| `\EsAgLettaTurnRatio` | 1.9 | es letta 2PCDL / Unprotected mean turn latency ratio |
| `\EsAgLettaPcdlqTurnRatio` | 2.0 | es letta 2PCDL+queue / Unprotected mean turn latency ratio |
| `\EsAgPcdlMaxShare` | 1.5\% | max mean 2PCDL commit share on es across Mem0 and Letta |
| `\ChAgMemzPcdlTurnS` | 5.73~s | ch mem0 pcdl mean turn latency (s) |
| `\ChAgMemzPcdlWriteMs` | 253~ms | ch mem0 pcdl mean engine write/commit time (ms) |
| `\ChAgMemzPcdlShare` | 4.4\% | ch mem0 pcdl engine write share of turn time |
| `\ChAgMemzPcdlRetries` | 17.6 | ch mem0 pcdl mean retries per run |
| `\ChAgMemzPcdlCorruptRuns` | 0 of 5 | ch mem0 pcdl runs with post-run state corruption |
| `\ChAgMemzPcdlFracRuns` | 0 of 5 | ch mem0 pcdl runs with fractured reads |
| `\ChAgMemzPcdlViolRuns` | 0 of 5 | ch mem0 pcdl runs with any violation |
| `\ChAgMemzPcdlAbandoned` | 0 | ch mem0 pcdl turns abandoned at retry cap across 5 runs |
| `\ChAgMemzPcdlLost` | 0 | ch mem0 pcdl total lost updates over 5 runs |
| `\ChAgMemzPcdlPartial` | 0 | ch mem0 pcdl total partial/dangling writes over 5 runs |
| `\ChAgMemzPcdlqTurnS` | 6.65~s | ch mem0 pcdl_queue mean turn latency (s) |
| `\ChAgMemzPcdlqWriteMs` | 261~ms | ch mem0 pcdl_queue mean engine write/commit time (ms) |
| `\ChAgMemzPcdlqShare` | 4.0\% | ch mem0 pcdl_queue engine write share of turn time |
| `\ChAgMemzPcdlqRetries` | 0.0 | ch mem0 pcdl_queue mean retries per run |
| `\ChAgMemzPcdlqCorruptRuns` | 0 of 5 | ch mem0 pcdl_queue runs with post-run state corruption |
| `\ChAgMemzPcdlqFracRuns` | 0 of 5 | ch mem0 pcdl_queue runs with fractured reads |
| `\ChAgMemzPcdlqViolRuns` | 0 of 5 | ch mem0 pcdl_queue runs with any violation |
| `\ChAgMemzPcdlqAbandoned` | 0 | ch mem0 pcdl_queue turns abandoned at retry cap across 5 runs |
| `\ChAgMemzPcdlqQueueS` | 3.15~s | ch mem0 pcdl_queue mean queue wait (s) |
| `\ChAgMemzPcdlqLost` | 0 | ch mem0 pcdl_queue total lost updates over 5 runs |
| `\ChAgMemzPcdlqPartial` | 0 | ch mem0 pcdl_queue total partial/dangling writes over 5 runs |
| `\ChAgMemzRawTurnS` | 3.62~s | ch mem0 unprotected mean turn latency (s) |
| `\ChAgMemzRawWriteMs` | 418~ms | ch mem0 unprotected mean engine write/commit time (ms) |
| `\ChAgMemzRawShare` | 11.5\% | ch mem0 unprotected engine write share of turn time |
| `\ChAgMemzRawRetries` | 0.0 | ch mem0 unprotected mean retries per run |
| `\ChAgMemzRawCorruptRuns` | 5 of 5 | ch mem0 unprotected runs with post-run state corruption |
| `\ChAgMemzRawFracRuns` | 5 of 5 | ch mem0 unprotected runs with fractured reads |
| `\ChAgMemzRawViolRuns` | 5 of 5 | ch mem0 unprotected runs with any violation |
| `\ChAgMemzRawAbandoned` | 0 | ch mem0 unprotected turns abandoned at retry cap across 5 runs |
| `\ChAgMemzRawLost` | 13 | ch mem0 unprotected total lost updates over 5 runs |
| `\ChAgMemzRawPartial` | 9 | ch mem0 unprotected total partial/dangling writes over 5 runs |
| `\ChAgMemzTurnRatio` | 1.6 | ch mem0 2PCDL / Unprotected mean turn latency ratio |
| `\ChAgMemzPcdlqTurnRatio` | 1.8 | ch mem0 2PCDL+queue / Unprotected mean turn latency ratio |
| `\ChAgLettaPcdlTurnS` | 5.16~s | ch letta pcdl mean turn latency (s) |
| `\ChAgLettaPcdlWriteMs` | 291~ms | ch letta pcdl mean engine write/commit time (ms) |
| `\ChAgLettaPcdlShare` | 5.7\% | ch letta pcdl engine write share of turn time |
| `\ChAgLettaPcdlRetries` | 23.2 | ch letta pcdl mean retries per run |
| `\ChAgLettaPcdlCorruptRuns` | 0 of 5 | ch letta pcdl runs with post-run state corruption |
| `\ChAgLettaPcdlFracRuns` | 0 of 5 | ch letta pcdl runs with fractured reads |
| `\ChAgLettaPcdlViolRuns` | 0 of 5 | ch letta pcdl runs with any violation |
| `\ChAgLettaPcdlAbandoned` | 0 | ch letta pcdl turns abandoned at retry cap across 5 runs |
| `\ChAgLettaPcdlMissing` | 0 | ch letta pcdl total missing facts over 5 runs |
| `\ChAgLettaPcdlDup` | 0 | ch letta pcdl total duplicate-tier facts over 5 runs |
| `\ChAgLettaPcdlqTurnS` | 5.11~s | ch letta pcdl_queue mean turn latency (s) |
| `\ChAgLettaPcdlqWriteMs` | 224~ms | ch letta pcdl_queue mean engine write/commit time (ms) |
| `\ChAgLettaPcdlqShare` | 4.5\% | ch letta pcdl_queue engine write share of turn time |
| `\ChAgLettaPcdlqRetries` | 0.0 | ch letta pcdl_queue mean retries per run |
| `\ChAgLettaPcdlqCorruptRuns` | 0 of 5 | ch letta pcdl_queue runs with post-run state corruption |
| `\ChAgLettaPcdlqFracRuns` | 0 of 5 | ch letta pcdl_queue runs with fractured reads |
| `\ChAgLettaPcdlqViolRuns` | 0 of 5 | ch letta pcdl_queue runs with any violation |
| `\ChAgLettaPcdlqAbandoned` | 0 | ch letta pcdl_queue turns abandoned at retry cap across 5 runs |
| `\ChAgLettaPcdlqQueueS` | 2.43~s | ch letta pcdl_queue mean queue wait (s) |
| `\ChAgLettaPcdlqMissing` | 0 | ch letta pcdl_queue total missing facts over 5 runs |
| `\ChAgLettaPcdlqDup` | 0 | ch letta pcdl_queue total duplicate-tier facts over 5 runs |
| `\ChAgLettaRawTurnS` | 2.39~s | ch letta unprotected mean turn latency (s) |
| `\ChAgLettaRawWriteMs` | 138~ms | ch letta unprotected mean engine write/commit time (ms) |
| `\ChAgLettaRawShare` | 5.7\% | ch letta unprotected engine write share of turn time |
| `\ChAgLettaRawRetries` | 0.0 | ch letta unprotected mean retries per run |
| `\ChAgLettaRawCorruptRuns` | 5 of 5 | ch letta unprotected runs with post-run state corruption |
| `\ChAgLettaRawFracRuns` | 5 of 5 | ch letta unprotected runs with fractured reads |
| `\ChAgLettaRawViolRuns` | 5 of 5 | ch letta unprotected runs with any violation |
| `\ChAgLettaRawAbandoned` | 0 | ch letta unprotected turns abandoned at retry cap across 5 runs |
| `\ChAgLettaRawMissing` | 52 | ch letta unprotected total missing facts over 5 runs |
| `\ChAgLettaRawDup` | 0 | ch letta unprotected total duplicate-tier facts over 5 runs |
| `\ChAgLettaTurnRatio` | 2.2 | ch letta 2PCDL / Unprotected mean turn latency ratio |
| `\ChAgLettaPcdlqTurnRatio` | 2.1 | ch letta 2PCDL+queue / Unprotected mean turn latency ratio |
| `\ChAgPcdlMaxShare` | 5.7\% | max mean 2PCDL commit share on ch across Mem0 and Letta |
| `\AgCommitMsMin` | 19~ms | min mean 2PCDL commit time across the four agent cells |
| `\AgCommitMsMax` | 291~ms | max mean 2PCDL commit time across the four agent cells |
| `\AgRetryMin` | 16.4 | min mean 2PCDL reconnaissance retries per run across the four agent cells |
| `\AgRetryMax` | 23.2 | max mean 2PCDL reconnaissance retries per run across the four agent cells |
| `\AgTurnRatioMin` | 1.6 | min ratio of 2PCDL to Unprotected mean turn latency across the four agent cells |
| `\AgTurnRatioMax` | 2.2 | max ratio of 2PCDL to Unprotected mean turn latency across the four agent cells |
| `\AgPcdlqCommitMsMin` | 16~ms | min mean 2PCDL+queue commit time across the four agent cells |
| `\AgPcdlqCommitMsMax` | 261~ms | max mean 2PCDL+queue commit time across the four agent cells |
| `\AgPcdlqTurnRatioMin` | 1.8 | min ratio of 2PCDL+queue to Unprotected mean turn latency across the four agent cells |
| `\AgPcdlqTurnRatioMax` | 2.2 | max ratio of 2PCDL+queue to Unprotected mean turn latency across the four agent cells |
| `\AgQueueMinS` | 2.18~s | min mean queue wait of 2PCDL+queue across the four agent cells |
| `\AgQueueMaxS` | 3.31~s | max mean queue wait of 2PCDL+queue across the four agent cells |
| `\AgPcdlCallsMin` | 40.4 | min mean turn executions (including retries) per run for optimistic 2PCDL |
| `\AgPcdlCallsMax` | 47.2 | max mean turn executions (including retries) per run for optimistic 2PCDL |
| `\ExtpgSeeds` | 5 | E17 seeds per configuration |
| `\EsExtPcdlOneTps` | 103 | E17 es pcdl 1 clients mean tps |
| `\EsExtPcdlOnePnf` | 11~ms | E17 es pcdl 1 clients mean p95 |
| `\EsExtPcdlOneRecMs` | 5.6~ms | E17 es pcdl 1 clients mean record create+delete ms |
| `\EsExtPcdlOneEngReq` | 4.02 | E17 es pcdl 1 clients engine HTTP requests per consolidation |
| `\EsExtPcdlOneViol` | 0 of 5 | E17 es pcdl 1 clients runs failing any check |
| `\EsExtPgOneTps` | 160 | E17 es extpg 1 clients mean tps |
| `\EsExtPgOnePnf` | 7~ms | E17 es extpg 1 clients mean p95 |
| `\EsExtPgOneRecMs` | 2.1~ms | E17 es extpg 1 clients mean record create+delete ms |
| `\EsExtPgOneEngReq` | 2.01 | E17 es extpg 1 clients engine HTTP requests per consolidation |
| `\EsExtPgOnePgReq` | 2.00 | E17 es extpg 1 clients PostgreSQL SQL statements per consolidation |
| `\EsExtPgOneViol` | 0 of 5 | E17 es extpg 1 clients runs failing any check |
| `\EsExtPcdlSixteenTps` | 643 | E17 es pcdl 16 clients mean tps |
| `\EsExtPcdlSixteenPnf` | 32~ms | E17 es pcdl 16 clients mean p95 |
| `\EsExtPcdlSixteenRecMs` | 14.4~ms | E17 es pcdl 16 clients mean record create+delete ms |
| `\EsExtPcdlSixteenEngReq` | 1.39 | E17 es pcdl 16 clients engine HTTP requests per consolidation |
| `\EsExtPcdlSixteenViol` | 0 of 5 | E17 es pcdl 16 clients runs failing any check |
| `\EsExtPgSixteenTps` | 879 | E17 es extpg 16 clients mean tps |
| `\EsExtPgSixteenPnf` | 26~ms | E17 es extpg 16 clients mean p95 |
| `\EsExtPgSixteenRecMs` | 8.9~ms | E17 es extpg 16 clients mean record create+delete ms |
| `\EsExtPgSixteenEngReq` | 1.19 | E17 es extpg 16 clients engine HTTP requests per consolidation |
| `\EsExtPgSixteenPgReq` | 0.31 | E17 es extpg 16 clients PostgreSQL SQL statements per consolidation |
| `\EsExtPgSixteenViol` | 0 of 5 | E17 es extpg 16 clients runs failing any check |
| `\EsExtPcdlThirtyTwoTps` | 1,020 | E17 es pcdl 32 clients mean tps |
| `\EsExtPcdlThirtyTwoPnf` | 50~ms | E17 es pcdl 32 clients mean p95 |
| `\EsExtPcdlThirtyTwoRecMs` | 17.3~ms | E17 es pcdl 32 clients mean record create+delete ms |
| `\EsExtPcdlThirtyTwoEngReq` | 1.20 | E17 es pcdl 32 clients engine HTTP requests per consolidation |
| `\EsExtPcdlThirtyTwoViol` | 0 of 5 | E17 es pcdl 32 clients runs failing any check |
| `\EsExtPgThirtyTwoTps` | 1,351 | E17 es extpg 32 clients mean tps |
| `\EsExtPgThirtyTwoPnf` | 38~ms | E17 es extpg 32 clients mean p95 |
| `\EsExtPgThirtyTwoRecMs` | 12.3~ms | E17 es extpg 32 clients mean record create+delete ms |
| `\EsExtPgThirtyTwoEngReq` | 1.10 | E17 es extpg 32 clients engine HTTP requests per consolidation |
| `\EsExtPgThirtyTwoPgReq` | 0.16 | E17 es extpg 32 clients PostgreSQL SQL statements per consolidation |
| `\EsExtPgThirtyTwoViol` | 0 of 5 | E17 es extpg 32 clients runs failing any check |
| `\EsExtPcdlnogcThirtyTwoTps` | 937 | E17 es pcdlnogc 32 clients mean tps |
| `\EsExtPcdlnogcThirtyTwoPnf` | 78~ms | E17 es pcdlnogc 32 clients mean p95 |
| `\EsExtPcdlnogcThirtyTwoRecMs` | 18.2~ms | E17 es pcdlnogc 32 clients mean record create+delete ms |
| `\EsExtPcdlnogcThirtyTwoEngReq` | 4.00 | E17 es pcdlnogc 32 clients engine HTTP requests per consolidation |
| `\EsExtPcdlnogcThirtyTwoViol` | 0 of 5 | E17 es pcdlnogc 32 clients runs failing any check |
| `\EsExtPgnogcThirtyTwoTps` | 1,664 | E17 es extpgnogc 32 clients mean tps |
| `\EsExtPgnogcThirtyTwoPnf` | 64~ms | E17 es extpgnogc 32 clients mean p95 |
| `\EsExtPgnogcThirtyTwoRecMs` | 3.6~ms | E17 es extpgnogc 32 clients mean record create+delete ms |
| `\EsExtPgnogcThirtyTwoEngReq` | 2.00 | E17 es extpgnogc 32 clients engine HTTP requests per consolidation |
| `\EsExtPgnogcThirtyTwoPgReq` | 2.00 | E17 es extpgnogc 32 clients PostgreSQL SQL statements per consolidation |
| `\EsExtPgnogcThirtyTwoViol` | 0 of 5 | E17 es extpgnogc 32 clients runs failing any check |
| `\EsExtPcdlOverPg` | 0.8 | E17 es 32 clients 2PCDL / External-PG tps |
| `\EsExtPgOverPcdl` | 1.3 | E17 es 32 clients External-PG / 2PCDL tps |
| `\EsExtPcdlPctPg` | 76\% | E17 es 32 clients 2PCDL as percentage of External-PG tps |
| `\EsExtPcdlnogcPctPgnogc` | 56\% | E17 es 32 clients ungrouped 2PCDL as percentage of ungrouped External-PG tps |
| `\EsExtPgnogcOverPcdlnogc` | 1.8 | E17 es 32 clients ungrouped External-PG / ungrouped 2PCDL tps |
| `\EsExtPgnogcOverPcdl` | 1.6 | E17 es 32 clients ungrouped External-PG / grouped 2PCDL tps |
| `\ChExtPcdlOneTps` | 9.2 | E17 ch pcdl 1 clients mean tps |
| `\ChExtPcdlOnePnf` | 124~ms | E17 ch pcdl 1 clients mean p95 |
| `\ChExtPcdlOneRecMs` | 71.8~ms | E17 ch pcdl 1 clients mean record create+delete ms |
| `\ChExtPcdlOneEngReq` | 7.13 | E17 ch pcdl 1 clients engine HTTP requests per consolidation |
| `\ChExtPcdlOneViol` | 0 of 5 | E17 ch pcdl 1 clients runs failing any check |
| `\ChExtPgOneTps` | 20.7 | E17 ch extpg 1 clients mean tps |
| `\ChExtPgOnePnf` | 53~ms | E17 ch extpg 1 clients mean p95 |
| `\ChExtPgOneRecMs` | 3.0~ms | E17 ch extpg 1 clients mean record create+delete ms |
| `\ChExtPgOneEngReq` | 3.05 | E17 ch extpg 1 clients engine HTTP requests per consolidation |
| `\ChExtPgOnePgReq` | 2.01 | E17 ch extpg 1 clients PostgreSQL SQL statements per consolidation |
| `\ChExtPgOneViol` | 0 of 5 | E17 ch extpg 1 clients runs failing any check |
| `\ChExtPcdlSixteenTps` | 65.7 | E17 ch pcdl 16 clients mean tps |
| `\ChExtPcdlSixteenPnf` | 284~ms | E17 ch pcdl 16 clients mean p95 |
| `\ChExtPcdlSixteenRecMs` | 146.1~ms | E17 ch pcdl 16 clients mean record create+delete ms |
| `\ChExtPcdlSixteenEngReq` | 1.89 | E17 ch pcdl 16 clients engine HTTP requests per consolidation |
| `\ChExtPcdlSixteenViol` | 0 of 5 | E17 ch pcdl 16 clients runs failing any check |
| `\ChExtPgSixteenTps` | 173 | E17 ch extpg 16 clients mean tps |
| `\ChExtPgSixteenPnf` | 127~ms | E17 ch extpg 16 clients mean p95 |
| `\ChExtPgSixteenRecMs` | 38.2~ms | E17 ch extpg 16 clients mean record create+delete ms |
| `\ChExtPgSixteenEngReq` | 1.26 | E17 ch extpg 16 clients engine HTTP requests per consolidation |
| `\ChExtPgSixteenPgReq` | 0.26 | E17 ch extpg 16 clients PostgreSQL SQL statements per consolidation |
| `\ChExtPgSixteenViol` | 0 of 5 | E17 ch extpg 16 clients runs failing any check |
| `\ChExtPcdlThirtyTwoTps` | 107 | E17 ch pcdl 32 clients mean tps |
| `\ChExtPcdlThirtyTwoPnf` | 405~ms | E17 ch pcdl 32 clients mean p95 |
| `\ChExtPcdlThirtyTwoRecMs` | 168.5~ms | E17 ch pcdl 32 clients mean record create+delete ms |
| `\ChExtPcdlThirtyTwoEngReq` | 1.51 | E17 ch pcdl 32 clients engine HTTP requests per consolidation |
| `\ChExtPcdlThirtyTwoViol` | 0 of 5 | E17 ch pcdl 32 clients runs failing any check |
| `\ChExtPgThirtyTwoTps` | 250 | E17 ch extpg 32 clients mean tps |
| `\ChExtPgThirtyTwoPnf` | 200~ms | E17 ch extpg 32 clients mean p95 |
| `\ChExtPgThirtyTwoRecMs` | 43.6~ms | E17 ch extpg 32 clients mean record create+delete ms |
| `\ChExtPgThirtyTwoEngReq` | 1.14 | E17 ch extpg 32 clients engine HTTP requests per consolidation |
| `\ChExtPgThirtyTwoPgReq` | 0.13 | E17 ch extpg 32 clients PostgreSQL SQL statements per consolidation |
| `\ChExtPgThirtyTwoViol` | 0 of 5 | E17 ch extpg 32 clients runs failing any check |
| `\ChExtPcdlnogcThirtyTwoTps` | 33.7 | E17 ch pcdlnogc 32 clients mean tps |
| `\ChExtPcdlnogcThirtyTwoPnf` | 2,331~ms | E17 ch pcdlnogc 32 clients mean p95 |
| `\ChExtPcdlnogcThirtyTwoRecMs` | 395.9~ms | E17 ch pcdlnogc 32 clients mean record create+delete ms |
| `\ChExtPcdlnogcThirtyTwoEngReq` | 7.03 | E17 ch pcdlnogc 32 clients engine HTTP requests per consolidation |
| `\ChExtPcdlnogcThirtyTwoViol` | 0 of 5 | E17 ch pcdlnogc 32 clients runs failing any check |
| `\ChExtPgnogcThirtyTwoTps` | 57.8 | E17 ch extpgnogc 32 clients mean tps |
| `\ChExtPgnogcThirtyTwoPnf` | 1,873~ms | E17 ch extpgnogc 32 clients mean p95 |
| `\ChExtPgnogcThirtyTwoRecMs` | 2.9~ms | E17 ch extpgnogc 32 clients mean record create+delete ms |
| `\ChExtPgnogcThirtyTwoEngReq` | 3.02 | E17 ch extpgnogc 32 clients engine HTTP requests per consolidation |
| `\ChExtPgnogcThirtyTwoPgReq` | 2.00 | E17 ch extpgnogc 32 clients PostgreSQL SQL statements per consolidation |
| `\ChExtPgnogcThirtyTwoViol` | 0 of 5 | E17 ch extpgnogc 32 clients runs failing any check |
| `\ChExtPcdlOverPg` | 0.4 | E17 ch 32 clients 2PCDL / External-PG tps |
| `\ChExtPgOverPcdl` | 2.3 | E17 ch 32 clients External-PG / 2PCDL tps |
| `\ChExtPcdlPctPg` | 43\% | E17 ch 32 clients 2PCDL as percentage of External-PG tps |
| `\ChExtPcdlnogcPctPgnogc` | 58\% | E17 ch 32 clients ungrouped 2PCDL as percentage of ungrouped External-PG tps |
| `\ChExtPgnogcOverPcdlnogc` | 1.7 | E17 ch 32 clients ungrouped External-PG / ungrouped 2PCDL tps |
| `\ChExtPgnogcOverPcdl` | 0.5 | E17 ch 32 clients ungrouped External-PG / grouped 2PCDL tps |
| `\ChGcReps` | 3 | E16b ClickHouse deletion-row GC repetitions |
| `\ChGcTtlS` | 200~s | E16b T_ttl retention window |
| `\ChGcExpiredLoaded` | 9,800,000 | E16b expired deletion rows loaded per run |
| `\ChGcSupersededLoaded` | 10,000 | E16b unmerged superseded deleted=0 rows loaded per run |
| `\ChGcWindowRows` | 200,000 | E16b within-TTL deletion rows kept in steady state |
| `\ChGcLiveMarkers` | 4 | E16b live ABORTED markers preserved in steady state |
| `\ChGcBeforeRows` | 10,010,004 | E16b before_gc physical rows on replica |
| `\ChGcBeforeMiB` | 77.5 | E16b before_gc record-table disk MiB |
| `\ChGcBeforeScanMs` | 248.9~ms | E16b before_gc median ListMeta scan latency |
| `\ChGcBeforeReadMiB` | 372.4 | E16b before_gc MiB read by ListMeta scan |
| `\ChGcSteadyRows` | 200,004 | E16b after_gc_steady physical rows on replica |
| `\ChGcSteadyMiB` | 1.5 | E16b after_gc_steady record-table disk MiB |
| `\ChGcSteadyScanMs` | 8.0~ms | E16b after_gc_steady median ListMeta scan latency |
| `\ChGcSteadyReadMiB` | 7.1 | E16b after_gc_steady MiB read by ListMeta scan |
| `\ChGcSteadyCompactS` | 0.85~s | E16b after_gc_steady synchronous CompactMeta duration |
| `\ChGcIdleRows` | 0 | E16b after_gc_idle physical rows on replica |
| `\ChGcIdleMiB` | 0.0 | E16b after_gc_idle record-table disk MiB |
| `\ChGcIdleScanMs` | 1.3~ms | E16b after_gc_idle median ListMeta scan latency |
| `\ChGcIdleReadMiB` | 0.0 | E16b after_gc_idle MiB read by ListMeta scan |
| `\ChGcIdleCompactS` | 0.21~s | E16b after_gc_idle synchronous CompactMeta duration |
| `\ChGcSteadyScanSpeedup` | 31 | E16b scan speedup from 10M rows to steady-state within-TTL window |
| `\ChGcResurrected` | 0 | E16b superseded rows resurrected after idle GC |
| `\EsFoRuns` | 3 | E14b endpoint-failover runs, es |
| `\EsFoCommitted` | 399,292 | E14b committed transactions across runs, es |
| `\EsFoBefore` | 983 | E14b mean tps before Node-1 power-off, es |
| `\EsFoMaxS` | 138.1~s | E14b longest committed transaction latency (s), es |
| `\EsFoMinMaxS` | 137.7~s | E14b shortest per-run max committed transaction latency (s), es |
| `\EsFoErrors` | 39 | E14b transactions returning an error (all rolled back), es |
| `\EsFoFailovers` | 3 | E14b endpoint switches triggered, es |
| `\EsFoViol` | 0 of 3 | E14b runs failing any check, es |
| `\ChFoRuns` | 3 | E14b endpoint-failover runs, ch |
| `\ChFoCommitted` | 43,416 | E14b committed transactions across runs, ch |
| `\ChFoBefore` | 111 | E14b mean tps before Node-1 power-off, ch |
| `\ChFoMaxS` | 217.3~s | E14b longest committed transaction latency (s), ch |
| `\ChFoMinMaxS` | 138.3~s | E14b shortest per-run max committed transaction latency (s), ch |
| `\ChFoErrors` | 13 | E14b transactions returning an error (all rolled back), ch |
| `\ChFoFailovers` | 3 | E14b endpoint switches triggered, ch |
| `\ChFoViol` | 0 of 3 | E14b runs failing any check, ch |
| `\ChFoBroken` | 321 | E14b mean broken parts refetched by restarted ch1 |
| `\ScaleSeeds` | 5 | E18 scale-out seeds per configuration |
| `\ScaleClientsPerPart` | 32 | E18 closed-loop clients per partition |
| `\ScaleAgentsPerPart` | 100 | E18 agents per partition |
| `\EsScaleOneTps` | 798 | E18 es P=1 mean throughput |
| `\EsScaleOneTpsPm` | 798 $\pm$ 29 | E18 es P=1 throughput mean +/- 95% CI |
| `\EsScaleOneSpeedup` | 1.0 | E18 es P=1 speedup over P=1 |
| `\EsScaleOnePnf` | 64~ms | E18 es P=1 mean p95 latency |
| `\EsScaleOneWaves` | 15.3 | E18 es P=1 merged rounds per write request |
| `\EsScaleOneViol` | 0 of 5 | E18 es P=1 runs failing any check |
| `\EsScaleTwoTps` | 1,503 | E18 es P=2 mean throughput |
| `\EsScaleTwoTpsPm` | 1,503 $\pm$ 212 | E18 es P=2 throughput mean +/- 95% CI |
| `\EsScaleTwoSpeedup` | 1.9 | E18 es P=2 speedup over P=1 |
| `\EsScaleTwoPnf` | 68~ms | E18 es P=2 mean p95 latency |
| `\EsScaleTwoWaves` | 15.3 | E18 es P=2 merged rounds per write request |
| `\EsScaleTwoViol` | 0 of 5 | E18 es P=2 runs failing any check |
| `\EsScaleFourTps` | 3,051 | E18 es P=4 mean throughput |
| `\EsScaleFourTpsPm` | 3,051 $\pm$ 285 | E18 es P=4 throughput mean +/- 95% CI |
| `\EsScaleFourSpeedup` | 3.8 | E18 es P=4 speedup over P=1 |
| `\EsScaleFourPnf` | 68~ms | E18 es P=4 mean p95 latency |
| `\EsScaleFourWaves` | 15.3 | E18 es P=4 merged rounds per write request |
| `\EsScaleFourViol` | 0 of 5 | E18 es P=4 runs failing any check |
| `\EsScaleEightTps` | 5,772 | E18 es P=8 mean throughput |
| `\EsScaleEightTpsPm` | 5,772 $\pm$ 478 | E18 es P=8 throughput mean +/- 95% CI |
| `\EsScaleEightSpeedup` | 7.2 | E18 es P=8 speedup over P=1 |
| `\EsScaleEightPnf` | 71~ms | E18 es P=8 mean p95 latency |
| `\EsScaleEightWaves` | 15.3 | E18 es P=8 merged rounds per write request |
| `\EsScaleEightViol` | 0 of 5 | E18 es P=8 runs failing any check |
| `\EsScaleViolTotal` | 0 of 20 | E18 es total runs failing any check across P=1..8 |
| `\ChScaleOneTps` | 85.1 | E18 ch P=1 mean throughput |
| `\ChScaleOneTpsPm` | 85.1 $\pm$ 4.1 | E18 ch P=1 throughput mean +/- 95% CI |
| `\ChScaleOneSpeedup` | 1.0 | E18 ch P=1 speedup over P=1 |
| `\ChScaleOnePnf` | 504~ms | E18 ch P=1 mean p95 latency |
| `\ChScaleOneWaves` | 15.2 | E18 ch P=1 merged rounds per write request |
| `\ChScaleOneViol` | 0 of 5 | E18 ch P=1 runs failing any check |
| `\ChScaleTwoTps` | 181 | E18 ch P=2 mean throughput |
| `\ChScaleTwoTpsPm` | 181 $\pm$ 11 | E18 ch P=2 throughput mean +/- 95% CI |
| `\ChScaleTwoSpeedup` | 2.1 | E18 ch P=2 speedup over P=1 |
| `\ChScaleTwoPnf` | 468~ms | E18 ch P=2 mean p95 latency |
| `\ChScaleTwoWaves` | 15.2 | E18 ch P=2 merged rounds per write request |
| `\ChScaleTwoViol` | 0 of 5 | E18 ch P=2 runs failing any check |
| `\ChScaleFourTps` | 378 | E18 ch P=4 mean throughput |
| `\ChScaleFourTpsPm` | 378 $\pm$ 16 | E18 ch P=4 throughput mean +/- 95% CI |
| `\ChScaleFourSpeedup` | 4.4 | E18 ch P=4 speedup over P=1 |
| `\ChScaleFourPnf` | 450~ms | E18 ch P=4 mean p95 latency |
| `\ChScaleFourWaves` | 15.2 | E18 ch P=4 merged rounds per write request |
| `\ChScaleFourViol` | 0 of 5 | E18 ch P=4 runs failing any check |
| `\ChScaleEightTps` | 749 | E18 ch P=8 mean throughput |
| `\ChScaleEightTpsPm` | 749 $\pm$ 14 | E18 ch P=8 throughput mean +/- 95% CI |
| `\ChScaleEightSpeedup` | 8.8 | E18 ch P=8 speedup over P=1 |
| `\ChScaleEightPnf` | 455~ms | E18 ch P=8 mean p95 latency |
| `\ChScaleEightWaves` | 15.2 | E18 ch P=8 merged rounds per write request |
| `\ChScaleEightViol` | 0 of 5 | E18 ch P=8 runs failing any check |
| `\ChScaleViolTotal` | 0 of 20 | E18 ch total runs failing any check across P=1..8 |
| `\StrongSeeds` | 5 | E19 strong-scaling seeds per cell |
| `\StrongClientsPerPart` | 32 | E19 closed-loop clients per manager partition |
| `\StrongAgents` | 800 | E19 fixed total agents across the shared engine cluster |
| `\StrongDocs` | 40{,}000 | E19 fixed total documents across the shared engine cluster |
| `\EsStrongThreeOneTps` | 1,030 | E19 es 3-node shared P=1 mean throughput |
| `\EsStrongThreeOneTpsPm` | 1,030 $\pm$ 11 | E19 es 3-node shared P=1 throughput mean +/- 95% CI |
| `\EsStrongThreeOneSpeedup` | 1.00 | E19 es 3-node shared P=1 speedup over P=1 |
| `\EsStrongThreeOneEff` | 1.00 | E19 es 3-node shared P=1 scaling efficiency (speedup / P) |
| `\EsStrongThreeOnePnf` | 37~ms | E19 es 3-node shared P=1 mean p95 latency |
| `\EsStrongThreeOneWaves` | 15.9 | E19 es 3-node shared P=1 merged rounds per request |
| `\EsStrongThreeOneRpu` | 1.19 | E19 es 3-node shared P=1 engine HTTP requests per consolidation |
| `\EsStrongThreeOneEngCpu` | 37\% | E19 es 3-node shared P=1 mean engine container CPU % of 2-thread limit |
| `\EsStrongThreeOneEngMaxCpu` | 42\% | E19 es 3-node shared P=1 hottest-node engine container CPU % of 2-thread limit |
| `\EsStrongThreeOneMgrCpu` | 7.7\% | E19 es 3-node shared P=1 mean manager host CPU % |
| `\EsStrongThreeOneMgrCoreCpu` | 61\% | E19 es 3-node shared P=1 mean manager single-thread CPU % |
| `\EsStrongThreeOneFsyncMs` | 1.52~ms | E19 es 3-node shared P=1 mid-run under-load O_DSYNC median latency |
| `\EsStrongThreeOneViol` | 0 of 5 | E19 es 3-node shared P=1 runs failing any check |
| `\EsStrongThreeTwoTps` | 1,526 | E19 es 3-node shared P=2 mean throughput |
| `\EsStrongThreeTwoTpsPm` | 1,526 $\pm$ 48 | E19 es 3-node shared P=2 throughput mean +/- 95% CI |
| `\EsStrongThreeTwoSpeedup` | 1.48 | E19 es 3-node shared P=2 speedup over P=1 |
| `\EsStrongThreeTwoEff` | 0.74 | E19 es 3-node shared P=2 scaling efficiency (speedup / P) |
| `\EsStrongThreeTwoPnf` | 77~ms | E19 es 3-node shared P=2 mean p95 latency |
| `\EsStrongThreeTwoWaves` | 15.8 | E19 es 3-node shared P=2 merged rounds per request |
| `\EsStrongThreeTwoRpu` | 1.19 | E19 es 3-node shared P=2 engine HTTP requests per consolidation |
| `\EsStrongThreeTwoEngCpu` | 63\% | E19 es 3-node shared P=2 mean engine container CPU % of 2-thread limit |
| `\EsStrongThreeTwoEngMaxCpu` | 76\% | E19 es 3-node shared P=2 hottest-node engine container CPU % of 2-thread limit |
| `\EsStrongThreeTwoMgrCpu` | 6.3\% | E19 es 3-node shared P=2 mean manager host CPU % |
| `\EsStrongThreeTwoMgrCoreCpu` | 51\% | E19 es 3-node shared P=2 mean manager single-thread CPU % |
| `\EsStrongThreeTwoFsyncMs` | 1.63~ms | E19 es 3-node shared P=2 mid-run under-load O_DSYNC median latency |
| `\EsStrongThreeTwoViol` | 0 of 5 | E19 es 3-node shared P=2 runs failing any check |
| `\EsStrongThreeFourTps` | 1,785 | E19 es 3-node shared P=4 mean throughput |
| `\EsStrongThreeFourTpsPm` | 1,785 $\pm$ 118 | E19 es 3-node shared P=4 throughput mean +/- 95% CI |
| `\EsStrongThreeFourSpeedup` | 1.73 | E19 es 3-node shared P=4 speedup over P=1 |
| `\EsStrongThreeFourEff` | 0.43 | E19 es 3-node shared P=4 scaling efficiency (speedup / P) |
| `\EsStrongThreeFourPnf` | 149~ms | E19 es 3-node shared P=4 mean p95 latency |
| `\EsStrongThreeFourWaves` | 15.6 | E19 es 3-node shared P=4 merged rounds per request |
| `\EsStrongThreeFourRpu` | 1.20 | E19 es 3-node shared P=4 engine HTTP requests per consolidation |
| `\EsStrongThreeFourEngCpu` | 83\% | E19 es 3-node shared P=4 mean engine container CPU % of 2-thread limit |
| `\EsStrongThreeFourEngMaxCpu` | 89\% | E19 es 3-node shared P=4 hottest-node engine container CPU % of 2-thread limit |
| `\EsStrongThreeFourMgrCpu` | 4.2\% | E19 es 3-node shared P=4 mean manager host CPU % |
| `\EsStrongThreeFourMgrCoreCpu` | 34\% | E19 es 3-node shared P=4 mean manager single-thread CPU % |
| `\EsStrongThreeFourFsyncMs` | 1.87~ms | E19 es 3-node shared P=4 mid-run under-load O_DSYNC median latency |
| `\EsStrongThreeFourViol` | 0 of 5 | E19 es 3-node shared P=4 runs failing any check |
| `\EsStrongThreeEightTps` | 1,797 | E19 es 3-node shared P=8 mean throughput |
| `\EsStrongThreeEightTpsPm` | 1,797 $\pm$ 98 | E19 es 3-node shared P=8 throughput mean +/- 95% CI |
| `\EsStrongThreeEightSpeedup` | 1.74 | E19 es 3-node shared P=8 speedup over P=1 |
| `\EsStrongThreeEightEff` | 0.22 | E19 es 3-node shared P=8 scaling efficiency (speedup / P) |
| `\EsStrongThreeEightPnf` | 291~ms | E19 es 3-node shared P=8 mean p95 latency |
| `\EsStrongThreeEightWaves` | 15.2 | E19 es 3-node shared P=8 merged rounds per request |
| `\EsStrongThreeEightRpu` | 1.20 | E19 es 3-node shared P=8 engine HTTP requests per consolidation |
| `\EsStrongThreeEightEngCpu` | 89\% | E19 es 3-node shared P=8 mean engine container CPU % of 2-thread limit |
| `\EsStrongThreeEightEngMaxCpu` | 91\% | E19 es 3-node shared P=8 hottest-node engine container CPU % of 2-thread limit |
| `\EsStrongThreeEightMgrCpu` | 2.4\% | E19 es 3-node shared P=8 mean manager host CPU % |
| `\EsStrongThreeEightMgrCoreCpu` | 19\% | E19 es 3-node shared P=8 mean manager single-thread CPU % |
| `\EsStrongThreeEightFsyncMs` | 1.53~ms | E19 es 3-node shared P=8 mid-run under-load O_DSYNC median latency |
| `\EsStrongThreeEightViol` | 0 of 5 | E19 es 3-node shared P=8 runs failing any check |
| `\EsStrongThreeViolTotal` | 0 of 20 | E19 es 3-node shared total runs failing any check |
| `\EsStrongThreePeakTps` | 1,797 | E19 es 3-node shared peak mean throughput across P=1..8 |
| `\EsStrongSixOneTps` | 1,074 | E19 es 6-node shared P=1 mean throughput |
| `\EsStrongSixOneTpsPm` | 1,074 $\pm$ 21 | E19 es 6-node shared P=1 throughput mean +/- 95% CI |
| `\EsStrongSixOneSpeedup` | 1.00 | E19 es 6-node shared P=1 speedup over P=1 |
| `\EsStrongSixOneEff` | 1.00 | E19 es 6-node shared P=1 scaling efficiency (speedup / P) |
| `\EsStrongSixOnePnf` | 34~ms | E19 es 6-node shared P=1 mean p95 latency |
| `\EsStrongSixOneWaves` | 15.9 | E19 es 6-node shared P=1 merged rounds per request |
| `\EsStrongSixOneRpu` | 1.19 | E19 es 6-node shared P=1 engine HTTP requests per consolidation |
| `\EsStrongSixOneEngCpu` | 23\% | E19 es 6-node shared P=1 mean engine container CPU % of 2-thread limit |
| `\EsStrongSixOneEngMaxCpu` | 34\% | E19 es 6-node shared P=1 hottest-node engine container CPU % of 2-thread limit |
| `\EsStrongSixOneMgrCpu` | 7.9\% | E19 es 6-node shared P=1 mean manager host CPU % |
| `\EsStrongSixOneMgrCoreCpu` | 63\% | E19 es 6-node shared P=1 mean manager single-thread CPU % |
| `\EsStrongSixOneFsyncMs` | 1.44~ms | E19 es 6-node shared P=1 mid-run under-load O_DSYNC median latency |
| `\EsStrongSixOneViol` | 0 of 5 | E19 es 6-node shared P=1 runs failing any check |
| `\EsStrongSixTwoTps` | 1,696 | E19 es 6-node shared P=2 mean throughput |
| `\EsStrongSixTwoTpsPm` | 1,696 $\pm$ 68 | E19 es 6-node shared P=2 throughput mean +/- 95% CI |
| `\EsStrongSixTwoSpeedup` | 1.58 | E19 es 6-node shared P=2 speedup over P=1 |
| `\EsStrongSixTwoEff` | 0.79 | E19 es 6-node shared P=2 scaling efficiency (speedup / P) |
| `\EsStrongSixTwoPnf` | 64~ms | E19 es 6-node shared P=2 mean p95 latency |
| `\EsStrongSixTwoWaves` | 15.8 | E19 es 6-node shared P=2 merged rounds per request |
| `\EsStrongSixTwoRpu` | 1.19 | E19 es 6-node shared P=2 engine HTTP requests per consolidation |
| `\EsStrongSixTwoEngCpu` | 42\% | E19 es 6-node shared P=2 mean engine container CPU % of 2-thread limit |
| `\EsStrongSixTwoEngMaxCpu` | 49\% | E19 es 6-node shared P=2 hottest-node engine container CPU % of 2-thread limit |
| `\EsStrongSixTwoMgrCpu` | 7.2\% | E19 es 6-node shared P=2 mean manager host CPU % |
| `\EsStrongSixTwoMgrCoreCpu` | 57\% | E19 es 6-node shared P=2 mean manager single-thread CPU % |
| `\EsStrongSixTwoFsyncMs` | 1.56~ms | E19 es 6-node shared P=2 mid-run under-load O_DSYNC median latency |
| `\EsStrongSixTwoViol` | 0 of 5 | E19 es 6-node shared P=2 runs failing any check |
| `\EsStrongSixFourTps` | 2,472 | E19 es 6-node shared P=4 mean throughput |
| `\EsStrongSixFourTpsPm` | 2,472 $\pm$ 140 | E19 es 6-node shared P=4 throughput mean +/- 95% CI |
| `\EsStrongSixFourSpeedup` | 2.30 | E19 es 6-node shared P=4 speedup over P=1 |
| `\EsStrongSixFourEff` | 0.58 | E19 es 6-node shared P=4 scaling efficiency (speedup / P) |
| `\EsStrongSixFourPnf` | 95~ms | E19 es 6-node shared P=4 mean p95 latency |
| `\EsStrongSixFourWaves` | 15.6 | E19 es 6-node shared P=4 merged rounds per request |
| `\EsStrongSixFourRpu` | 1.19 | E19 es 6-node shared P=4 engine HTTP requests per consolidation |
| `\EsStrongSixFourEngCpu` | 60\% | E19 es 6-node shared P=4 mean engine container CPU % of 2-thread limit |
| `\EsStrongSixFourEngMaxCpu` | 73\% | E19 es 6-node shared P=4 hottest-node engine container CPU % of 2-thread limit |
| `\EsStrongSixFourMgrCpu` | 5.6\% | E19 es 6-node shared P=4 mean manager host CPU % |
| `\EsStrongSixFourMgrCoreCpu` | 45\% | E19 es 6-node shared P=4 mean manager single-thread CPU % |
| `\EsStrongSixFourFsyncMs` | 1.62~ms | E19 es 6-node shared P=4 mid-run under-load O_DSYNC median latency |
| `\EsStrongSixFourViol` | 0 of 5 | E19 es 6-node shared P=4 runs failing any check |
| `\EsStrongSixEightTps` | 2,861 | E19 es 6-node shared P=8 mean throughput |
| `\EsStrongSixEightTpsPm` | 2,861 $\pm$ 49 | E19 es 6-node shared P=8 throughput mean +/- 95% CI |
| `\EsStrongSixEightSpeedup` | 2.66 | E19 es 6-node shared P=8 speedup over P=1 |
| `\EsStrongSixEightEff` | 0.33 | E19 es 6-node shared P=8 scaling efficiency (speedup / P) |
| `\EsStrongSixEightPnf` | 196~ms | E19 es 6-node shared P=8 mean p95 latency |
| `\EsStrongSixEightWaves` | 15.3 | E19 es 6-node shared P=8 merged rounds per request |
| `\EsStrongSixEightRpu` | 1.20 | E19 es 6-node shared P=8 engine HTTP requests per consolidation |
| `\EsStrongSixEightEngCpu` | 74\% | E19 es 6-node shared P=8 mean engine container CPU % of 2-thread limit |
| `\EsStrongSixEightEngMaxCpu` | 85\% | E19 es 6-node shared P=8 hottest-node engine container CPU % of 2-thread limit |
| `\EsStrongSixEightMgrCpu` | 3.8\% | E19 es 6-node shared P=8 mean manager host CPU % |
| `\EsStrongSixEightMgrCoreCpu` | 30\% | E19 es 6-node shared P=8 mean manager single-thread CPU % |
| `\EsStrongSixEightFsyncMs` | 1.65~ms | E19 es 6-node shared P=8 mid-run under-load O_DSYNC median latency |
| `\EsStrongSixEightViol` | 0 of 5 | E19 es 6-node shared P=8 runs failing any check |
| `\EsStrongSixViolTotal` | 0 of 20 | E19 es 6-node shared total runs failing any check |
| `\EsStrongSixPeakTps` | 2,861 | E19 es 6-node shared peak mean throughput across P=1..8 |
| `\EsStrongSixOverThreePeak` | 1.59 | E19 es ratio of 6-node to 3-node shared-cluster peak throughput |
| `\EsStrongViolAll` | 0 of 40 | E19 es total runs failing any check across 3-node and 6-node shared clusters |
| `\ChStrongThreeOneTps` | 98.8 | E19 ch 3-node shared P=1 mean throughput |
| `\ChStrongThreeOneTpsPm` | 98.8 $\pm$ 13.7 | E19 ch 3-node shared P=1 throughput mean +/- 95% CI |
| `\ChStrongThreeOneSpeedup` | 1.00 | E19 ch 3-node shared P=1 speedup over P=1 |
| `\ChStrongThreeOneEff` | 1.00 | E19 ch 3-node shared P=1 scaling efficiency (speedup / P) |
| `\ChStrongThreeOnePnf` | 406~ms | E19 ch 3-node shared P=1 mean p95 latency |
| `\ChStrongThreeOneWaves` | 15.9 | E19 ch 3-node shared P=1 merged rounds per request |
| `\ChStrongThreeOneRpu` | 1.50 | E19 ch 3-node shared P=1 engine HTTP requests per consolidation |
| `\ChStrongThreeOneEngCpu` | 39\% | E19 ch 3-node shared P=1 mean engine container CPU % of 2-thread limit |
| `\ChStrongThreeOneEngMaxCpu` | 74\% | E19 ch 3-node shared P=1 hottest-node engine container CPU % of 2-thread limit |
| `\ChStrongThreeOneMgrCpu` | 2.9\% | E19 ch 3-node shared P=1 mean manager host CPU % |
| `\ChStrongThreeOneMgrCoreCpu` | 23\% | E19 ch 3-node shared P=1 mean manager single-thread CPU % |
| `\ChStrongThreeOneFsyncMs` | 1.54~ms | E19 ch 3-node shared P=1 mid-run under-load O_DSYNC median latency |
| `\ChStrongThreeOneViol` | 0 of 5 | E19 ch 3-node shared P=1 runs failing any check |
| `\ChStrongThreeTwoTps` | 153 | E19 ch 3-node shared P=2 mean throughput |
| `\ChStrongThreeTwoTpsPm` | 153 $\pm$ 5 | E19 ch 3-node shared P=2 throughput mean +/- 95% CI |
| `\ChStrongThreeTwoSpeedup` | 1.54 | E19 ch 3-node shared P=2 speedup over P=1 |
| `\ChStrongThreeTwoEff` | 0.77 | E19 ch 3-node shared P=2 scaling efficiency (speedup / P) |
| `\ChStrongThreeTwoPnf` | 572~ms | E19 ch 3-node shared P=2 mean p95 latency |
| `\ChStrongThreeTwoWaves` | 15.8 | E19 ch 3-node shared P=2 merged rounds per request |
| `\ChStrongThreeTwoRpu` | 1.43 | E19 ch 3-node shared P=2 engine HTTP requests per consolidation |
| `\ChStrongThreeTwoEngCpu` | 52\% | E19 ch 3-node shared P=2 mean engine container CPU % of 2-thread limit |
| `\ChStrongThreeTwoEngMaxCpu` | 75\% | E19 ch 3-node shared P=2 hottest-node engine container CPU % of 2-thread limit |
| `\ChStrongThreeTwoMgrCpu` | 2.3\% | E19 ch 3-node shared P=2 mean manager host CPU % |
| `\ChStrongThreeTwoMgrCoreCpu` | 18\% | E19 ch 3-node shared P=2 mean manager single-thread CPU % |
| `\ChStrongThreeTwoFsyncMs` | 1.53~ms | E19 ch 3-node shared P=2 mid-run under-load O_DSYNC median latency |
| `\ChStrongThreeTwoViol` | 0 of 5 | E19 ch 3-node shared P=2 runs failing any check |
| `\ChStrongThreeFourTps` | 193 | E19 ch 3-node shared P=4 mean throughput |
| `\ChStrongThreeFourTpsPm` | 193 $\pm$ 9 | E19 ch 3-node shared P=4 throughput mean +/- 95% CI |
| `\ChStrongThreeFourSpeedup` | 1.95 | E19 ch 3-node shared P=4 speedup over P=1 |
| `\ChStrongThreeFourEff` | 0.49 | E19 ch 3-node shared P=4 scaling efficiency (speedup / P) |
| `\ChStrongThreeFourPnf` | 964~ms | E19 ch 3-node shared P=4 mean p95 latency |
| `\ChStrongThreeFourWaves` | 15.5 | E19 ch 3-node shared P=4 merged rounds per request |
| `\ChStrongThreeFourRpu` | 1.42 | E19 ch 3-node shared P=4 engine HTTP requests per consolidation |
| `\ChStrongThreeFourEngCpu` | 63\% | E19 ch 3-node shared P=4 mean engine container CPU % of 2-thread limit |
| `\ChStrongThreeFourEngMaxCpu` | 72\% | E19 ch 3-node shared P=4 hottest-node engine container CPU % of 2-thread limit |
| `\ChStrongThreeFourMgrCpu` | 1.5\% | E19 ch 3-node shared P=4 mean manager host CPU % |
| `\ChStrongThreeFourMgrCoreCpu` | 12\% | E19 ch 3-node shared P=4 mean manager single-thread CPU % |
| `\ChStrongThreeFourFsyncMs` | 1.63~ms | E19 ch 3-node shared P=4 mid-run under-load O_DSYNC median latency |
| `\ChStrongThreeFourViol` | 0 of 5 | E19 ch 3-node shared P=4 runs failing any check |
| `\ChStrongThreeEightTps` | 209 | E19 ch 3-node shared P=8 mean throughput |
| `\ChStrongThreeEightTpsPm` | 209 $\pm$ 7 | E19 ch 3-node shared P=8 throughput mean +/- 95% CI |
| `\ChStrongThreeEightSpeedup` | 2.12 | E19 ch 3-node shared P=8 speedup over P=1 |
| `\ChStrongThreeEightEff` | 0.26 | E19 ch 3-node shared P=8 scaling efficiency (speedup / P) |
| `\ChStrongThreeEightPnf` | 1,756~ms | E19 ch 3-node shared P=8 mean p95 latency |
| `\ChStrongThreeEightWaves` | 15.0 | E19 ch 3-node shared P=8 merged rounds per request |
| `\ChStrongThreeEightRpu` | 1.46 | E19 ch 3-node shared P=8 engine HTTP requests per consolidation |
| `\ChStrongThreeEightEngCpu` | 67\% | E19 ch 3-node shared P=8 mean engine container CPU % of 2-thread limit |
| `\ChStrongThreeEightEngMaxCpu` | 83\% | E19 ch 3-node shared P=8 hottest-node engine container CPU % of 2-thread limit |
| `\ChStrongThreeEightMgrCpu` | 0.9\% | E19 ch 3-node shared P=8 mean manager host CPU % |
| `\ChStrongThreeEightMgrCoreCpu` | 8\% | E19 ch 3-node shared P=8 mean manager single-thread CPU % |
| `\ChStrongThreeEightFsyncMs` | 1.58~ms | E19 ch 3-node shared P=8 mid-run under-load O_DSYNC median latency |
| `\ChStrongThreeEightViol` | 0 of 5 | E19 ch 3-node shared P=8 runs failing any check |
| `\ChStrongThreeViolTotal` | 0 of 20 | E19 ch 3-node shared total runs failing any check |
| `\ChStrongThreePeakTps` | 209 | E19 ch 3-node shared peak mean throughput across P=1..8 |
| `\ChStrongSixOneTps` | 114 | E19 ch 6-node shared P=1 mean throughput |
| `\ChStrongSixOneTpsPm` | 114 $\pm$ 13 | E19 ch 6-node shared P=1 throughput mean +/- 95% CI |
| `\ChStrongSixOneSpeedup` | 1.00 | E19 ch 6-node shared P=1 speedup over P=1 |
| `\ChStrongSixOneEff` | 1.00 | E19 ch 6-node shared P=1 scaling efficiency (speedup / P) |
| `\ChStrongSixOnePnf` | 362~ms | E19 ch 6-node shared P=1 mean p95 latency |
| `\ChStrongSixOneWaves` | 15.8 | E19 ch 6-node shared P=1 merged rounds per request |
| `\ChStrongSixOneRpu` | 1.81 | E19 ch 6-node shared P=1 engine HTTP requests per consolidation |
| `\ChStrongSixOneEngCpu` | 29\% | E19 ch 6-node shared P=1 mean engine container CPU % of 2-thread limit |
| `\ChStrongSixOneEngMaxCpu` | 50\% | E19 ch 6-node shared P=1 hottest-node engine container CPU % of 2-thread limit |
| `\ChStrongSixOneMgrCpu` | 3.7\% | E19 ch 6-node shared P=1 mean manager host CPU % |
| `\ChStrongSixOneMgrCoreCpu` | 30\% | E19 ch 6-node shared P=1 mean manager single-thread CPU % |
| `\ChStrongSixOneFsyncMs` | 1.49~ms | E19 ch 6-node shared P=1 mid-run under-load O_DSYNC median latency |
| `\ChStrongSixOneViol` | 0 of 5 | E19 ch 6-node shared P=1 runs failing any check |
| `\ChStrongSixTwoTps` | 155 | E19 ch 6-node shared P=2 mean throughput |
| `\ChStrongSixTwoTpsPm` | 155 $\pm$ 10 | E19 ch 6-node shared P=2 throughput mean +/- 95% CI |
| `\ChStrongSixTwoSpeedup` | 1.36 | E19 ch 6-node shared P=2 speedup over P=1 |
| `\ChStrongSixTwoEff` | 0.68 | E19 ch 6-node shared P=2 scaling efficiency (speedup / P) |
| `\ChStrongSixTwoPnf` | 548~ms | E19 ch 6-node shared P=2 mean p95 latency |
| `\ChStrongSixTwoWaves` | 15.8 | E19 ch 6-node shared P=2 merged rounds per request |
| `\ChStrongSixTwoRpu` | 1.78 | E19 ch 6-node shared P=2 engine HTTP requests per consolidation |
| `\ChStrongSixTwoEngCpu` | 37\% | E19 ch 6-node shared P=2 mean engine container CPU % of 2-thread limit |
| `\ChStrongSixTwoEngMaxCpu` | 48\% | E19 ch 6-node shared P=2 hottest-node engine container CPU % of 2-thread limit |
| `\ChStrongSixTwoMgrCpu` | 2.6\% | E19 ch 6-node shared P=2 mean manager host CPU % |
| `\ChStrongSixTwoMgrCoreCpu` | 21\% | E19 ch 6-node shared P=2 mean manager single-thread CPU % |
| `\ChStrongSixTwoFsyncMs` | 1.58~ms | E19 ch 6-node shared P=2 mid-run under-load O_DSYNC median latency |
| `\ChStrongSixTwoViol` | 0 of 5 | E19 ch 6-node shared P=2 runs failing any check |
| `\ChStrongSixFourTps` | 213 | E19 ch 6-node shared P=4 mean throughput |
| `\ChStrongSixFourTpsPm` | 213 $\pm$ 15 | E19 ch 6-node shared P=4 throughput mean +/- 95% CI |
| `\ChStrongSixFourSpeedup` | 1.87 | E19 ch 6-node shared P=4 speedup over P=1 |
| `\ChStrongSixFourEff` | 0.47 | E19 ch 6-node shared P=4 scaling efficiency (speedup / P) |
| `\ChStrongSixFourPnf` | 880~ms | E19 ch 6-node shared P=4 mean p95 latency |
| `\ChStrongSixFourWaves` | 15.5 | E19 ch 6-node shared P=4 merged rounds per request |
| `\ChStrongSixFourRpu` | 1.79 | E19 ch 6-node shared P=4 engine HTTP requests per consolidation |
| `\ChStrongSixFourEngCpu` | 47\% | E19 ch 6-node shared P=4 mean engine container CPU % of 2-thread limit |
| `\ChStrongSixFourEngMaxCpu` | 57\% | E19 ch 6-node shared P=4 hottest-node engine container CPU % of 2-thread limit |
| `\ChStrongSixFourMgrCpu` | 1.9\% | E19 ch 6-node shared P=4 mean manager host CPU % |
| `\ChStrongSixFourMgrCoreCpu` | 16\% | E19 ch 6-node shared P=4 mean manager single-thread CPU % |
| `\ChStrongSixFourFsyncMs` | 1.62~ms | E19 ch 6-node shared P=4 mid-run under-load O_DSYNC median latency |
| `\ChStrongSixFourViol` | 0 of 5 | E19 ch 6-node shared P=4 runs failing any check |
| `\ChStrongSixEightTps` | 293 | E19 ch 6-node shared P=8 mean throughput |
| `\ChStrongSixEightTpsPm` | 293 $\pm$ 16 | E19 ch 6-node shared P=8 throughput mean +/- 95% CI |
| `\ChStrongSixEightSpeedup` | 2.57 | E19 ch 6-node shared P=8 speedup over P=1 |
| `\ChStrongSixEightEff` | 0.32 | E19 ch 6-node shared P=8 scaling efficiency (speedup / P) |
| `\ChStrongSixEightPnf` | 1,307~ms | E19 ch 6-node shared P=8 mean p95 latency |
| `\ChStrongSixEightWaves` | 15.1 | E19 ch 6-node shared P=8 merged rounds per request |
| `\ChStrongSixEightRpu` | 1.81 | E19 ch 6-node shared P=8 engine HTTP requests per consolidation |
| `\ChStrongSixEightEngCpu` | 58\% | E19 ch 6-node shared P=8 mean engine container CPU % of 2-thread limit |
| `\ChStrongSixEightEngMaxCpu` | 66\% | E19 ch 6-node shared P=8 hottest-node engine container CPU % of 2-thread limit |
| `\ChStrongSixEightMgrCpu` | 1.5\% | E19 ch 6-node shared P=8 mean manager host CPU % |
| `\ChStrongSixEightMgrCoreCpu` | 12\% | E19 ch 6-node shared P=8 mean manager single-thread CPU % |
| `\ChStrongSixEightFsyncMs` | 1.61~ms | E19 ch 6-node shared P=8 mid-run under-load O_DSYNC median latency |
| `\ChStrongSixEightViol` | 0 of 5 | E19 ch 6-node shared P=8 runs failing any check |
| `\ChStrongSixViolTotal` | 0 of 20 | E19 ch 6-node shared total runs failing any check |
| `\ChStrongSixPeakTps` | 293 | E19 ch 6-node shared peak mean throughput across P=1..8 |
| `\ChStrongSixOverThreePeak` | 1.40 | E19 ch ratio of 6-node to 3-node shared-cluster peak throughput |
| `\ChStrongViolAll` | 0 of 40 | E19 ch total runs failing any check across 3-node and 6-node shared clusters |
| `\StrongViolAll` | 0 of 80 | E19 total runs failing any check across all 80 runs |
| `\StrongWarmupS` | 60~s | E19 discarded P=1 cluster warmup duration before measured runs |
| `\StrongClientMaxMeanCpu` | 6.1\% | M2 peak mean Client VM CPU % across all P=4,8 runs |
| `\StrongClientMaxCoreCpu` | 7.2\% | M2 peak single-core Client VM CPU % across all P=4,8 runs |
| `\StrongClientMaxNetMbps` | 37~Mbps | M2 peak Client VM network TX+RX throughput across all P=4,8 runs |
| `\EsDiagSixRejected` | 0 | M3 6-node ES thread-pool rejected tasks across write/get/search at P=1 and P=8 |
| `\EsDiagSixOneWriteRoundsMs` | 27~ms | M3 6-node ES P=1 mean 3-write-round latency per consolidation |
| `\EsDiagSixEightWriteRoundsMs` | 79~ms | M3 6-node ES P=8 mean 3-write-round latency per consolidation |
| `\EsDiagSixOneWriteTasks` | 34,398 | M3 6-node ES P=1 write thread-pool completed shard tasks in 30 s |
| `\EsDiagSixEightWriteTasks` | 138,448 | M3 6-node ES P=8 write thread-pool completed shard tasks in 30 s |
| `\EsDiagSixWriteTasksGain` | 4.0 | M3 6-node ES P=8 / P=1 write thread-pool completed tasks ratio |
| `\EsDiagSixEightShardCopies` | 28 | M3 6-node ES P=8 active data + record shard copies |
| `\EsDiagSixOneWriteActive` | 0.36 | M3 6-node ES P=1 mean active write threads per 2-thread node |
| `\EsDiagSixEightWriteActive` | 2.14 | M3 6-node ES P=8 mean active write threads per 2-thread node |
| `\EsDiagSixEightWriteActiveMax` | 6 | M3 6-node ES P=8 peak active write threads per 2-thread node |
| `\EsDiagSixEightWriteQueueMax` | 2 | M3 6-node ES P=8 peak write thread-pool queue depth per node |
| `\EsDiagSixEightGetQueueMax` | 3 | M3 6-node ES P=8 peak get thread-pool queue depth per node |
| `\EsDiagSixDocsMin` | 6,493 | M3 6-node ES smallest primary-shard doc count on agent-mem |
| `\EsDiagSixDocsMax` | 6,783 | M3 6-node ES largest primary-shard doc count on agent-mem |
| `\ChDiagSixOneZkWaitS` | 106~s | M3 6-node CH P=1 cumulative ZooKeeperWaitSeconds across 6 replicas in 30 s |
| `\ChDiagSixEightZkWaitS` | 821~s | M3 6-node CH P=8 cumulative ZooKeeperWaitSeconds across 6 replicas in 30 s |
| `\ChDiagSixZkWaitGain` | 7.7 | M3 6-node CH P=8 / P=1 cumulative ZooKeeper wait ratio |
| `\ChDiagSixOneInsertMs` | 23~ms | M3 6-node CH P=1 mean quorum INSERT latency |
| `\ChDiagSixEightInsertMs` | 94~ms | M3 6-node CH P=8 mean quorum INSERT latency across all 6 replicas |
| `\ChDiagSixEightInsertPnfMs` | 153~ms | M3 6-node CH P=8 p95 quorum INSERT latency across all 6 replicas |
| `\ChDiagSixOneSelectMs` | 8.0~ms | M3 6-node CH P=1 mean SELECT FINAL latency |
| `\ChDiagSixEightSelectMs` | 12.7~ms | M3 6-node CH P=8 mean SELECT FINAL latency |
| `\ChDiagSixOneWriteRoundsMs` | 247~ms | M3 6-node CH P=1 mean 3-write-round latency per consolidation |
| `\ChDiagSixEightWriteRoundsMs` | 773~ms | M3 6-node CH P=8 mean 3-write-round latency per consolidation |
| `\ChDiagSixEightMetaPartsMax` | 36 | M3 6-node CH P=8 peak active unmerged record-table parts per replica |
| `\ChDiagSixEightDataPartsMax` | 12 | M3 6-node CH P=8 peak active unmerged document-table parts per replica |
| `\ChDiagSixEightMergesMax` | 2 | M3 6-node CH P=8 peak concurrent background merges per replica |
| `\CgBRuns` | 90 | B3cg Client-coordinated crash runs on Elasticsearch |
| `\CgBAllOK` | 90 of 90 | B3cg Client-coordinated crash runs passing all checks |
| `\CgBIncomplete` | 351 | B3cg incomplete transactions with pending writes before reader sweep |
| `\CgBPendingLeft` | 0 | B3cg pending writes left on documents after post-lease reader sweep |
| `\CgBMarkerFail` | 0 | B3cg effect-marker failures across all runs |
| `\CgBStatusRange` | 9--289 | B3cg retained cg-status records per run |
| `\CgBStatusTotal` | 8,052 | B3cg total retained cg-status records across all runs |
| `\CgBMaxRecoveryS` | 2.20~s | B3cg max recovery sweep time including 2 s lease wait |
| `\EsEightVer` | 8.17.0 | Elasticsearch 8.x release verified |
| `\EsEightPcdlOneTps` | 103 | ES 8.17.0 2PCDL 1-client tps |
| `\EsEightPcdlThirtyTwoTps` | 1,047 | ES 8.17.0 2PCDL 32-client tps |
| `\EsEightRawgcThirtyTwoTps` | 2,443 | ES 8.17.0 Grouped Unprotected 32-client tps |
| `\EsEightPcdlPctRawgc` | 43\% | ES 8.17.0 2PCDL as percentage of Grouped Unprotected at 32 clients |
| `\EsEightHangFenced` | 0 | ES 8.17.0 delayed-write runs fenced writes |
| `\EsEightPcdlRuns` | 18 | ES 8.17.0 total 2PCDL verification runs (E1 + E6 + B3) |
| `\EsEightViolTotal` | 0 | ES 8.17.0 2PCDL runs failing any check |
