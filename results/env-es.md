# Separated-node testbed, es (captured 2026-10-25T15:14:32Z)

## es1 (FAULT-DOMAIN-1)
```
node1
CPU(s):                                  8
Model name:                              AMD EPYC 9J14 96-Core Processor
Thread(s) per core:                      2
Core(s) per socket:                      4
Socket(s):                               1
               total        used        free      shared  buff/cache   available
Mem:            15Gi       2.8Gi        10Gi       5.3Mi       3.0Gi        12Gi
NAME   SIZE MODEL
loop0 55.5M 
loop1  119M 
mount: rw,relatime,errors=remount-ro,commit=30
fstrim.timer: inactive
probe (median O_DSYNC 4 KiB in data/): 1.166 ms
/pcdl-es1 image=docker.elastic.co/elasticsearch/elasticsearch:7.10.1@sha256:5d8f1962907ef60746a8cf61c8a7f2b8755510ee36bdee0f65417f90a38a0139 nanocpus=2000000000 mem=3221225472 net=host
```

## es2 (FAULT-DOMAIN-2)
```
node2
CPU(s):                                  8
Model name:                              AMD EPYC 9J14 96-Core Processor
Thread(s) per core:                      2
Core(s) per socket:                      4
Socket(s):                               1
               total        used        free      shared  buff/cache   available
Mem:            15Gi       2.8Gi        10Gi       5.3Mi       3.0Gi        12Gi
NAME   SIZE MODEL
loop0 55.5M 
loop1  119M 
mount: rw,relatime,errors=remount-ro,commit=30
fstrim.timer: inactive
probe (median O_DSYNC 4 KiB in data/): 1.069 ms
/pcdl-es2 image=docker.elastic.co/elasticsearch/elasticsearch:7.10.1@sha256:5d8f1962907ef60746a8cf61c8a7f2b8755510ee36bdee0f65417f90a38a0139 nanocpus=2000000000 mem=3221225472 net=host
```

## es3 (FAULT-DOMAIN-3)
```
node3
CPU(s):                                  8
Model name:                              AMD EPYC 9J14 96-Core Processor
Thread(s) per core:                      2
Core(s) per socket:                      4
Socket(s):                               1
               total        used        free      shared  buff/cache   available
Mem:            15Gi       2.7Gi        10Gi       5.3Mi       3.0Gi        12Gi
NAME   SIZE MODEL
loop0 55.5M 
loop1  119M 
mount: rw,relatime,errors=remount-ro,commit=30
fstrim.timer: inactive
probe (median O_DSYNC 4 KiB in data/): 1.122 ms
/pcdl-es3 image=docker.elastic.co/elasticsearch/elasticsearch:7.10.1@sha256:5d8f1962907ef60746a8cf61c8a7f2b8755510ee36bdee0f65417f90a38a0139 nanocpus=2000000000 mem=3221225472 net=host
```

## esc (FAULT-DOMAIN-2)
```
client
CPU(s):                                  16
Model name:                              AMD EPYC 9J14 96-Core Processor
Thread(s) per core:                      2
Core(s) per socket:                      8
Socket(s):                               1
               total        used        free      shared  buff/cache   available
Mem:            31Gi       888Mi        29Gi       5.3Mi       1.4Gi        30Gi
NAME   SIZE MODEL
loop0 55.5M 
loop1  119M 
mount: rw,relatime,discard,errors=remount-ro,commit=30
fstrim.timer: active
```

## Engine view
```
host  name version heap.max ram.max node.role master
node1 es1  7.10.1     1.5gb     3gb cdhimrstw *
node3 es3  7.10.1     1.5gb     3gb cdhimrstw -
node2 es2  7.10.1     1.5gb     3gb cdhimrstw -
```

## Client
The harness (agentbench, tmcrash) runs on esc (`client`), a separate VM in the same subnet, and sends every request to es1 (`node1`).
