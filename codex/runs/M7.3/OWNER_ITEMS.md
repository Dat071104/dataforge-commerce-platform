# M7.3 owner items

## OWNER_ITEM C-R2 — Laptop receipt

The owner runs this only when the laptop is free. The command refuses to start Docker unless host free RAM is at least 6,144 MiB and Docker can provide the full 5,376 MiB stack cap. It writes a timestamped sanitized receipt under `docs/week8/evidence/` and tears down the Week 8 stack and volumes after T1 plus the Kafka key-order test.

Copy/paste from the M7 worktree:

```powershell
python -m labs.streaming_cdc.cli laptop-receipt
```

If the preflight fails or the owner has not run the command, W8-01 remains PARTIAL and the VM lab is alternate evidence only.
