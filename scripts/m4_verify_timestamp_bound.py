"""VM-only real PostgreSQL transaction controls for timestamp limitations."""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path


def main() -> None:
    import psycopg

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    dsn = "host=127.0.0.1 port=5544 dbname=dataforge_m4_lab user=m4_lab"
    anchor = datetime(2026, 12, 1, 12, tzinfo=timezone.utc)
    controls: dict[str, object] = {}
    with psycopg.connect(dsn) as reader, psycopg.connect(dsn) as writer:
        # New exact identity, no adoption/overwrite of an existing source table.
        writer.execute("CREATE TABLE m4_source.timestamp_boundary_probe "
                       "(pk text PRIMARY KEY,updated_at timestamptz,payload text,deleted bool)")
        writer.execute("INSERT INTO m4_source.timestamp_boundary_probe VALUES "
                       "('z',%s,'initial',false)", (anchor,))
        writer.commit()
        reader.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        initial = reader.execute("SELECT count(*) FROM m4_source.timestamp_boundary_probe").fetchone()
        writer.execute("INSERT INTO m4_source.timestamp_boundary_probe VALUES "
                       "('a',%s,'delayed-lower-key',false)", (anchor,))
        # This row exists in an uncommitted transaction while the reader's
        # snapshot is fixed; committing cannot make it visible in that snapshot.
        writer.commit()
        same_snapshot = reader.execute("SELECT count(*) FROM m4_source.timestamp_boundary_probe").fetchone()
        if initial != (1,) or same_snapshot != (1,):
            raise ValueError("repeatable-read snapshot control failed")
        reader.commit()
        inclusive = reader.execute("SELECT pk FROM m4_source.timestamp_boundary_probe "
                                   "WHERE updated_at >= %s ORDER BY updated_at,pk",
                                   (anchor-timedelta(days=1),)).fetchall()
        strict_tuple = reader.execute("SELECT pk FROM m4_source.timestamp_boundary_probe "
                                      "WHERE (updated_at,pk)>(%s,'z')", (anchor,)).fetchall()
        if inclusive != [("a",),("z",)] or strict_tuple:
            raise ValueError("inclusive lower-key late tie control failed")
        controls["delayed_commit_and_lower_key_tie"] = "inclusive selects a,z; strict tuple misses a"
        reader.commit()
        writer.execute("UPDATE m4_source.timestamp_boundary_probe SET "
                       "payload='stale',updated_at=%s WHERE pk='a'",
                       (anchor-timedelta(days=2),))
        writer.execute("UPDATE m4_source.timestamp_boundary_probe SET "
                       "payload='tombstone',deleted=true,updated_at=%s WHERE pk='z'",
                       (anchor+timedelta(hours=1),))
        writer.commit()
        bounded = reader.execute("SELECT pk,deleted FROM m4_source.timestamp_boundary_probe "
                                 "WHERE updated_at >= %s ORDER BY pk",
                                 (anchor-timedelta(days=1),)).fetchall()
        if bounded != [("z",True)]:
            raise ValueError("outside-bound/tombstone controls failed")
        reader.commit()
        writer.execute("DELETE FROM m4_source.timestamp_boundary_probe WHERE pk='z'")
        writer.commit()
        remaining = reader.execute("SELECT pk FROM m4_source.timestamp_boundary_probe "
                                   "WHERE updated_at >= %s", (anchor-timedelta(days=1),)).fetchall()
        if remaining:
            raise ValueError("hard-delete invisibility control failed")
        controls["outside_bound"] = "stale a update is missed (negative, unsupported)"
        controls["tombstone"] = "timestamped z tombstone selected"
        controls["physical_delete"] = "no event observed after z physical deletion (negative)"
    args.output.write_text(json.dumps({"status":"VERIFIED_BOUNDED_CONTROLS",
                                      "controls":controls}, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
