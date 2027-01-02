#!/usr/bin/env python3
"""C-SQLite FTS5 corpus preloader for SEE-1827 isolated repro.

Modes:
  seed <in_plain_sqlite> <out_seed_sqlite>
    in_plain has table raw_chunks(chunk_key, file_path, start_line, end_line, project, content).
    Builds chunks_fts with journal_mode=delete (production seed_fts.sqlite shape).
  worktree <in_plain_sqlite> <out_worktree_sqlite>
    in_plain has raw_wt(chunk_key, file_path, start_line, end_line, content, sha)
    and wt_digest(project_id, chunk_version).
    Builds exact worktreeFTSSyncer schema (chunks_fts, wt_fts_meta, idx_wt_fts_meta_project,
    wt_sync_digest, wt_fts_ledger generation=2) with journal_mode=wal.
"""
import json
import sqlite3
import sys
import time
import os

CHUNKS_FTS_DDL = (
    "CREATE VIRTUAL TABLE IF NOT EXISTS chunks_fts USING fts5("
    "chunk_key UNINDEXED, file_path UNINDEXED, start_line UNINDEXED, "
    "end_line UNINDEXED, project UNINDEXED, content, tokenize='trigram')"
)


def build_seed(src, dst):
    if os.path.exists(dst):
        os.remove(dst)
    t0 = time.time()
    in_db = sqlite3.connect(src)
    out = sqlite3.connect(dst)
    out.execute("PRAGMA journal_mode=delete")
    out.execute("PRAGMA synchronous=NORMAL")
    out.execute(CHUNKS_FTS_DDL)
    rows = list(in_db.execute("SELECT chunk_key, file_path, start_line, end_line, project, content FROM raw_chunks"))
    t1 = time.time()
    with out:
        out.executemany(
            "INSERT INTO chunks_fts (chunk_key, file_path, start_line, end_line, project, content) VALUES (?,?,?,?,?,?)",
            rows,
        )
    build_s = time.time() - t1
    out.close()
    in_db.close()
    return {"rows": len(rows), "bytes": os.path.getsize(dst), "read_rows_seconds": round(t1 - t0, 3), "build_seconds": round(build_s, 3)}


def build_worktree(src, dst):
    if os.path.exists(dst):
        os.remove(dst)
    t0 = time.time()
    in_db = sqlite3.connect(src)
    out = sqlite3.connect(dst)
    out.execute("PRAGMA journal_mode=wal")
    out.execute("PRAGMA synchronous=NORMAL")
    for stmt in [
        CHUNKS_FTS_DDL,
        "CREATE TABLE IF NOT EXISTS wt_fts_meta (chunk_key TEXT PRIMARY KEY, project_id TEXT NOT NULL, rowid INTEGER NOT NULL, sha TEXT NOT NULL)",
        "CREATE INDEX IF NOT EXISTS idx_wt_fts_meta_project ON wt_fts_meta(project_id)",
        "CREATE TABLE IF NOT EXISTS wt_sync_digest (project_id TEXT PRIMARY KEY, chunk_version INTEGER NOT NULL DEFAULT 0)",
        "CREATE TABLE IF NOT EXISTS wt_fts_ledger (id INTEGER PRIMARY KEY CHECK (id = 1), generation INTEGER NOT NULL)",
        "INSERT INTO wt_fts_ledger (id, generation) VALUES (1, 2)",
    ]:
        out.execute(stmt)

    meta_rows = []
    t1 = time.time()
    with out:
        cur = out.cursor()
        for (ck, fp, sl, el, content, sha, pid) in in_db.execute(
            "SELECT chunk_key, file_path, start_line, end_line, content, sha, project_id FROM raw_wt"
        ):
            cur.execute(
                "INSERT INTO chunks_fts (chunk_key, file_path, start_line, end_line, project, content) VALUES (?,?,?,?,?,?)",
                (ck, fp, sl, el, pid, content),
            )
    # Read authoritative FTS5 rowids (never trust cursor.lastrowid on FTS5).
    meta_by_key = {r[0]: (r[1], r[2]) for r in in_db.execute("SELECT chunk_key, sha, project_id FROM raw_wt")}
    n = len(meta_by_key)
    with out:
        for (rowid, ck) in out.execute("SELECT rowid, chunk_key FROM chunks_fts ORDER BY rowid").fetchall():
            sha, pid = meta_by_key[ck]
            meta_rows.append((ck, pid, rowid, sha))
            if len(meta_rows) >= 1000:
                out.executemany("INSERT INTO wt_fts_meta (chunk_key, project_id, rowid, sha) VALUES (?,?,?,?)", meta_rows)
                meta_rows.clear()
        if meta_rows:
            out.executemany("INSERT INTO wt_fts_meta (chunk_key, project_id, rowid, sha) VALUES (?,?,?,?)", meta_rows)
            meta_rows.clear()
        out.executemany(
            "INSERT INTO wt_sync_digest (project_id, chunk_version) VALUES (?,?)",
            list(in_db.execute("SELECT project_id, chunk_version FROM wt_digest")),
        )
    out.commit()
    out.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    build_s = time.time() - t1
    out.close()
    in_db.close()
    return {"rows": n, "bytes": os.path.getsize(dst), "read_rows_seconds": round(t1 - t0, 3), "build_seconds": round(build_s, 3)}


if __name__ == "__main__":
    mode, src, dst = sys.argv[1], sys.argv[2], sys.argv[3]
    res = build_seed(src, dst) if mode == "seed" else build_worktree(src, dst)
    print(json.dumps(res))
