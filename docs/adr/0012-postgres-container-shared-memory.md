# ADR 0012: Allocate container shared memory for the scale benchmark

Status: accepted.

The scale mart checks failed when PostgreSQL attempted to enlarge a parallel-query shared-memory segment in Docker's default 64 MiB `/dev/shm`. Disk space was available. The benchmark container now uses `--shm-size=8g`, the same pinned PostgreSQL image, and the same volume on the ephemeral SSD.

This is container runtime capacity, not a PostgreSQL server tuning parameter. Server settings remain at their defaults, including 128 MiB shared buffers, 4 MiB work memory, and two parallel workers per gather. A larger shm limit permits allocations but does not reserve 8 GiB of RAM. Report the limit alongside hardware and server settings when reproducing the benchmark.

Alternatives were disabling parallel query or changing server settings, which would change the benchmark configuration. Keeping 64 MiB cannot run the default workload reliably.