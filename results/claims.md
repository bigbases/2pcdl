# Claims checked by ledger.py

| | Claim |
|---|---|
| PASS | Q1, Abstract: 2PCDL keeps the invariant and passes the reconciliation in every run of every experiment, both engines, hung requests and delayed creates included |
| PASS | Q1: the client-coordinated protocol keeps the invariant and passes the reconciliation in every run |
| PASS | Q1: CW-retry violates the invariant in every E1 run with more than one client (Elasticsearch) |
| PASS | Q1: Unprotected (plain, grouped, direct, direct grouped) violates it in every E1 run with more than one client |
| PASS | Q1: CW-retry passes the reconciliation in every run |
| PASS | Q1: Unprotected fails the reconciliation in every E1 run with more than one client |
| PASS | Q1: ClickHouse's own transactions violate the invariant in every run with more than one client |
| PASS | Q1: under partial-unit injection the client-coordinated protocol abandons units with both leases, 2PCDL none |
| PASS | Q2: 2PCDL's throughput grows with the number of clients on both engines |
| PASS | Q2: 2PCDL is faster than the client-coordinated protocol at 32 clients, with disjoint 95% intervals |
| PASS | Q2: in E1 the client-coordinated protocol is ahead of 2PCDL at 4 clients with disjoint intervals and behind it in the means at 16 with overlapping ones; in E11 it is behind at 16 clients with disjoint intervals |
| PASS | Q2: on Elasticsearch without group commit 2PCDL is faster than with it at 4 clients and ahead in the mean at 16 |
| PASS | Q2, Conclusion: 2PCDL needs fewer than a third of the client-coordinated protocol's requests per unit at 32 clients |
| PASS | Q2: group commit raises 2PCDL's throughput at 32 clients on both engines |
| PASS | Q2: without group commit, Elasticsearch still grows from 16 to 32 clients, ClickHouse levels off (within 15%) |
| PASS | Q3: on ClickHouse at 32 clients the batched read is faster without group commit; record creation, writes, and deletion slower |
| PASS | Q2: the serialized coordinator's throughput stays flat as clients are added |
| PASS | Q2: on ClickHouse at 32 clients 2PCDL's interval overlaps ungrouped direct Unprotected's, and 2PCDL is slower than grouped direct Unprotected (disjoint) and faster than ungrouped Unprotected through the adapter |
| PASS | Q2: on Elasticsearch Unprotected and grouped Unprotected are faster than 2PCDL at 32 clients |
| PASS | Q2: on Elasticsearch Unprotected is faster than 2PCDL in every E2 cell |
| PASS | Q2: on ClickHouse 2PCDL is faster than Unprotected in every uniform E2 cell with k >= 4 |
| PASS | Q2: under skew 0.99 with k = 8 and 16 the client-coordinated protocol has the lower p95 |
| PASS | Q2: on the TPC-C-derived workload the client-coordinated protocol keeps both conditions in every run |
| PASS | Q2: on ClickHouse 2PCDL's throughput under uniform access stays within 15% from k = 2 to k = 16 |
| PASS | Q2: on ClickHouse 2PCDL is faster than Unprotected on the TPC-C-derived workload at 32 clients |
| PASS | Q1: on one ClickHouse node 2PCDL is faster than the native transactions at 16 clients |
| PASS | Q2: on ClickHouse partitioning lowers throughput (1 > 2 > 4 managers); on Elasticsearch the intervals at 1, 2, and 4 managers overlap |
| PASS | Q3: on ClickHouse throughput falls monotonically as requests in flight grow from 1 to 32 |
| PASS | Q3: on Elasticsearch no number of requests in flight above one is faster than one with disjoint intervals, the lowest mean is at four, and 32 in flight overlaps one |
| PASS | Q3: with 32 requests in flight throughput is within 10% of no group commit, both engines |
| PASS | Q3: on both engines the last five minutes keep about nine tenths (85 to 92%) of the first five minutes' throughput |
| PASS | Q3: on ClickHouse the record table keeps about one row per transaction (rows >= 0.98 x committed) after 20 minutes |
| PASS | Q3: on Elasticsearch the record index grows well beyond its first sample (x5) and merges have shrunk it below its maximum by 20 minutes |
| PASS | Q3: on Elasticsearch the document indices grow too (end > 5 x first sample) |
| PASS | Q4: every crash repetition passes all checks, including the outcome reconciliation and the effect markers, both engines |
| PASS | Q4: hung requests produced fenced writes and no violation on both engines |
| PASS | Q4: delayed record creates: late creates were fenced, none applied, no violation, on both engines |
| PASS | Q4: with 1,024 records, 64 workers recover faster than 1, and every recovery repetition is OK, both engines |
| PASS | Q2: with the auditor on and off, the 95% intervals overlap for 2PCDL and Unprotected on both engines |
| PASS | Q4: in the reported separated-node runs every watchdog takeover preserves the invariant and reconciliation |
| PASS | E11 (E12 data, 10 seeds), Abstract, Conclusion: at 32 clients 2PCDL is faster than both the ungrouped and the grouped client-coordinated protocol with disjoint 95% intervals, and both have a higher p95 than 2PCDL, disjoint intervals |
| PASS | E11: at 16 clients the grouped client-coordinated variant is slower than the ungrouped one, disjoint intervals |
| PASS | E11: at 32 clients grouping cuts the client-coordinated protocol's requests per unit below 1.6 and raises its throughput (disjoint intervals), closing the gap to 2PCDL |
| PASS | E8b: with one request in flight, merging raises throughput more than fivefold on both engines, and the unmerged control is slower than no group commit |
| PASS | E2t: including abandoned units, the client-coordinated protocol still has the lower p95 at k = 8 and 16, and it abandons units while 2PCDL abandons none |
| PASS | E4b: on ClickHouse grouped Unprotected (adapter and direct) is faster than 2PCDL on the TPC-C-derived workload, ungrouped adapter Unprotected slower |
| PASS | Q2 (E13 data, every seed): the grouped client-coordinated protocol's document storage exceeds 2PCDL's, 2PCDL's record index exceeds its status index, and neither ends with a violation |
| PASS | E13, every seed: 2PCDL commits more transactions in 20 minutes than the grouped client-coordinated protocol, is faster in the first and in the last five minutes, and has the lower p95, including the seed in which 2PCDL ran after both baselines |
| PASS | E14: on both engines every host-loss run keeps the invariant, passes the reconciliation, leaves no record, and every error rolled back |
| PASS | E14: on Elasticsearch every run stalls at least 30 s after the power-off; in the traced run throughput between unassigned shards and the rebuild is at least 90% of the earlier level, and below half of it from the rebuild to the power-on |
| PASS | E14: on ClickHouse throughput never falls below half its earlier level between power-off and power-on (stall 0 s in every run), and the longest committed transaction is below 5 s |
| PASS | E14: the restarted ClickHouse replica found broken parts in every run |
| PASS | E15: delayed document creates: on both engines every 2PCDL run passes every check with creates injected, and on Elasticsearch the control without tombstones resurrects rolled-back creates in every run |
| PASS | E16: the startup listing reads every deletion row (read rows >= rows), grows with them, and stays below 1 s at 1e7 rows |
| PASS | Setup: no native ClickHouse transaction unit failed in any run |
| PASS | Q3: in most E9 samples on Elasticsearch the record index is smaller than the document indices |
| PASS | Setup: every run started with the storage probe below 3 ms (both engines) |
| PASS | S: in the Elasticsearch sweep of F, the 95% confidence interval of F=4 is the only one that does not overlap that of F=1 |
| PASS | Q4: in every Elasticsearch machine-loss run the longest committed transaction spends at least 95% of its time waiting for locks |
| PASS | Q1: CW-retry and both Unprotected variants violate the invariant in every multi-client run of the client sweep and in no single-client run |
| PASS | Q1: on the TPC-C-derived workload Unprotected (both engines) and CW-retry (Elasticsearch) violate a condition in every multi-client run and in no single-client run |
| PASS | Q1: ClickHouse's experimental transactions violate the invariant in every multi-client run and in no single-client run |
| PASS | Q4: every crash repetition passes all checks, and there are crash points x repetitions of them on each engine |
| PASS | S: with the auditor off the mean throughput of 2PCDL and Unprotected is lower on both engines (the text says 'lower') |
| PASS | Agents: across Mem0 and Letta on both Elasticsearch and ClickHouse, every 2PCDL run has zero state anomalies, zero fractured reads, and zero active records left |
| PASS | Agents: Unprotected corrupts state and produces fractured reads in every run across Mem0 and Letta on both engines, and CW-retry corrupts state on Elasticsearch |
| PASS | Agents: 2PCDL's 4-round commit accounts for under 3% of mean turn latency on Elasticsearch and under 7% on ClickHouse across Mem0 and Letta |
| PASS | Agents: every agent run started with the storage probe below 3 ms |
| PASS | Agents: reconnaissance retries under 6-on-4 contention raise 2PCDL mean turn latency to 1.4x-2.3x Unprotected, and Letta CW-retry leaves unreferenced duplicate-tier rows (corrupted > 0, fractured == 0) |
| PASS | Agents: Unprotected Mem0 partial writes equal on both engines (text says 'on each engine') |
| PASS | Agents: 2PCDL + turn queue eliminates reconnaissance retries (0 in every run, 24 attempts) and preserves invariants in all 20 runs across Mem0 and Letta on both engines |
| PASS | Agents: Client-coordinated on Elasticsearch preserves invariants in all runs and has higher mean engine write time than 2PCDL on both Mem0 and Letta |
| PASS | E17: both 2PCDL and External WAL (PostgreSQL 16) pass every invariant, reconciliation, and leftover-record check across all client counts on both engines, with storage probe < 3 ms |
| PASS | E16b: ClickHouse deletion-row compaction across 3 replicas preserves live ABORTED markers, resurrects zero of 10,000 superseded rows, and speeds up 10M-row record scans over 30x in steady state |
| PASS | E14b: powering off Node 1 (the manager's connected endpoint) triggers automatic endpoint failover and preserves the invariant, reconciliation, and zero leftover records across all runs on both engines |
| PASS | E18 (C1): multi-host partition scale-out grows throughput monotonically across P=1,2,4,8 on both engines with zero violations, zero mismatches, zero leftover records, and storage probe < 3 ms |
| PASS | B3cg (C3): all 90 Client-coordinated 9-point crash runs preserve the invariant, reconciliation, and effect markers and leave zero pending writes after post-lease reader sweep while retaining cg-status documents |
| PASS | B5: Elasticsearch 8.17.0 passes all 2PCDL E1, E6 delayed writes at F=1, and B3 9-point crash recovery checks with zero violations |
| PASS | E19 (C4): all 80 shared-cluster manager strong-scaling runs (3-node and 6-node on Elasticsearch and ClickHouse, P=1..8) pass every invariant, audit, reconciliation, and leftover-record check with idle storage probe < 3 ms, and 6-node shared cluster lifts peak throughput over 3-node on both engines |
| PASS | E19 (C4) bottleneck diagnosis: P=1->2 efficiency >= 0.70 on 3-node ES, 6-node ES, and 3-node CH (>= 0.65 on 6-node CH); across P=1..8 engine CPU rises monotonically while manager host CPU stays < 8% and falls monotonically, with under-load O_DSYNC fsync < 2.5 ms |
| PASS | C4 M2 & M3: Client VM mean and peak-core CPU stay below 10% (well under 80%) and network below 50 Mbps at P=4,8; on 6-node ES P=8 has 0 thread-pool rejections while shard write tasks and 3-round write time grow >2.5x over P=1; on 6-node CH P=8 raises cumulative ZooKeeper wait >7x and mean quorum INSERT latency >3.5x over P=1 |
