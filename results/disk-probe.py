#!/usr/bin/env python3
"""Median latency (ms) of 4 KiB synchronous writes in a directory (default: .).
On POSIX systems uses O_DSYNC + os.pwrite; on Windows falls back to os.fsync."""
import os, statistics, sys, time

d = sys.argv[1] if len(sys.argv) > 1 else "."
os.makedirs(d, exist_ok=True)
p = os.path.join(d, f".disk-probe-{os.getpid()}")
buf = b"\x5a" * 4096
samples = []
flags = os.O_CREAT | os.O_WRONLY | getattr(os, "O_DSYNC", 0)
fd = os.open(p, flags, 0o600)
try:
    for i in range(65):
        t0 = time.perf_counter_ns()
        if hasattr(os, "pwrite"):
            os.pwrite(fd, buf, (i % 16) * 4096)
        else:
            os.lseek(fd, (i % 16) * 4096, os.SEEK_SET)
            os.write(fd, buf)
        if not hasattr(os, "O_DSYNC"):
            os.fsync(fd)
        if i:  # drop the file-creation write
            samples.append((time.perf_counter_ns() - t0) / 1e6)
finally:
    os.close(fd)
    os.unlink(p)
print(f"{statistics.median(samples):.3f}")
