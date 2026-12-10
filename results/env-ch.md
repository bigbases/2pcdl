# Separated-node testbed, ch (captured 2026-10-25T15:14:49Z)

## ch1 (FAULT-DOMAIN-1)
```
node1
CPU(s):                                  8
Model name:                              AMD EPYC 9J14 96-Core Processor
Thread(s) per core:                      2
Core(s) per socket:                      4
Socket(s):                               1
               total        used        free      shared  buff/cache   available
Mem:            15Gi       1.1Gi        12Gi       5.3Mi       2.6Gi        14Gi
NAME   SIZE MODEL
loop0 55.5M 
loop1  119M 
mount: rw,relatime,errors=remount-ro,commit=30
fstrim.timer: inactive
probe (median O_DSYNC 4 KiB in data/): 1.332 ms
/pcdl-ch1 image=clickhouse/clickhouse-server:24.8@sha256:1ffa82edee000a42c09313bd9f1293d94c570aee74babc1b3ca9983a35fa597b nanocpus=2000000000 mem=3221225472 net=host
```

## ch2 (FAULT-DOMAIN-2)
```
node2
CPU(s):                                  8
Model name:                              AMD EPYC 9J14 96-Core Processor
Thread(s) per core:                      2
Core(s) per socket:                      4
Socket(s):                               1
               total        used        free      shared  buff/cache   available
Mem:            15Gi       1.1Gi        12Gi       5.3Mi       2.6Gi        14Gi
NAME   SIZE MODEL
loop0 55.5M 
loop1  119M 
mount: rw,relatime,errors=remount-ro,commit=30
fstrim.timer: inactive
probe (median O_DSYNC 4 KiB in data/): 1.125 ms
/pcdl-ch2 image=clickhouse/clickhouse-server:24.8@sha256:1ffa82edee000a42c09313bd9f1293d94c570aee74babc1b3ca9983a35fa597b nanocpus=2000000000 mem=3221225472 net=host
```

## ch3 (FAULT-DOMAIN-3)
```
node3
CPU(s):                                  8
Model name:                              AMD EPYC 9J14 96-Core Processor
Thread(s) per core:                      2
Core(s) per socket:                      4
Socket(s):                               1
               total        used        free      shared  buff/cache   available
Mem:            15Gi       1.1Gi        12Gi       5.3Mi       2.6Gi        14Gi
NAME   SIZE MODEL
loop0 55.5M 
loop1  119M 
mount: rw,relatime,errors=remount-ro,commit=30
fstrim.timer: inactive
probe (median O_DSYNC 4 KiB in data/): 1.334 ms
/pcdl-ch3 image=clickhouse/clickhouse-server:24.8@sha256:1ffa82edee000a42c09313bd9f1293d94c570aee74babc1b3ca9983a35fa597b nanocpus=2000000000 mem=3221225472 net=host
```

## chc (FAULT-DOMAIN-2)
```
client
CPU(s):                                  16
Model name:                              AMD EPYC 9J14 96-Core Processor
Thread(s) per core:                      2
Core(s) per socket:                      8
Socket(s):                               1
               total        used        free      shared  buff/cache   available
Mem:            31Gi       911Mi        29Gi       5.3Mi       1.4Gi        30Gi
NAME   SIZE MODEL
loop0 55.5M 
loop1  119M 
mount: rw,relatime,discard,errors=remount-ro,commit=30
fstrim.timer: active
```

## Engine view
```
   ┌─host_name─┬─host_address─┬─replica_num─┐
1. │ ch1       │ node1        │           1 │
2. │ ch2       │ node2        │           2 │
3. │ ch3       │ node3        │           3 │
   └───────────┴──────────────┴─────────────┘
```

## Client
The harness (agentbench, tmcrash) runs on chc (`client`), a separate VM in the same subnet, and sends every request to ch1 (`node1`).
