# -*- coding: utf-8 -*-
"""SQLite 存储层（aiosqlite，WAL）。"""
from __future__ import annotations

import os
import time
from typing import Iterable, Optional

import aiosqlite

from .config import settings

_db: Optional[aiosqlite.Connection] = None

SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;

CREATE TABLE IF NOT EXISTS candidates (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ep TEXT UNIQUE NOT NULL,
  proto TEXT NOT NULL,
  src INTEGER NOT NULL,
  seen INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_cand_id ON candidates(id);

CREATE TABLE IF NOT EXISTS alive (
  ep TEXT PRIMARY KEY,
  proto TEXT NOT NULL,
  ms INTEGER NOT NULL,
  at INTEGER NOT NULL,
  fails INTEGER NOT NULL DEFAULT 0,
  cls TEXT NOT NULL DEFAULT 'd',
  cc TEXT NOT NULL DEFAULT '--'
);
CREATE INDEX IF NOT EXISTS idx_alive_at ON alive(at);
CREATE INDEX IF NOT EXISTS idx_alive_cc ON alive(cc);

CREATE TABLE IF NOT EXISTS junk (
  ep TEXT PRIMARY KEY,
  proto TEXT NOT NULL,
  fails INTEGER NOT NULL,
  at INTEGER NOT NULL,
  err TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_junk_at ON junk(at);

CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT NOT NULL);
"""


async def init() -> aiosqlite.Connection:
    global _db
    os.makedirs(os.path.dirname(settings.db_path) or ".", exist_ok=True)
    _db = await aiosqlite.connect(settings.db_path)
    _db.row_factory = aiosqlite.Row
    await _db.executescript(SCHEMA)
    await _db.commit()
    return _db


def db() -> aiosqlite.Connection:
    assert _db is not None, "db not initialized"
    return _db


async def close() -> None:
    if _db is not None:
        await _db.close()


async def meta_get(k: str, default: str = "") -> str:
    cur = await db().execute("SELECT v FROM meta WHERE k=?", (k,))
    row = await cur.fetchone()
    return row["v"] if row else default


async def meta_set(k: str, v: str) -> None:
    await db().execute(
        "INSERT INTO meta(k,v) VALUES(?,?) "
        "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
        (k, v),
    )
    await db().commit()


async def execute(sql: str, args: tuple = ()):
    return await db().execute(sql, args)


async def commit() -> None:
    await db().commit()


async def fetchall(sql: str, args: tuple = ()):
    cur = await db().execute(sql, args)
    return await cur.fetchall()


async def scalar(sql: str, args: tuple = ()) -> int:
    cur = await db().execute(sql, args)
    row = await cur.fetchone()
    if row is None:
        return 0
    return int(row[0])


async def add_candidates(items: Iterable[tuple[str, str, int, int]]) -> int:
    """items: (ep, proto, src, seen)，返回新增条数"""
    added = 0
    cur = await db().execute("SELECT COUNT(*) AS n FROM candidates")
    before = (await cur.fetchone())["n"]
    await db().executemany(
        "INSERT INTO candidates(ep,proto,src,seen) VALUES(?,?,?,?) "
        "ON CONFLICT(ep) DO UPDATE SET proto=excluded.proto, src=excluded.src",
        list(items),
    )
    await db().commit()
    cur = await db().execute("SELECT COUNT(*) AS n FROM candidates")
    after = (await cur.fetchone())["n"]
    added = max(0, after - before)
    return added


async def count_candidates() -> int:
    cur = await db().execute("SELECT COUNT(*) AS n FROM candidates")
    return (await cur.fetchone())["n"]


async def pick_batch(cursor: int, need: int, recheck_before: int) -> list[tuple[str, str]]:
    """先取到期的存活复测，再按 rowid 游标取新候选"""
    picks: list[tuple[str, str]] = []
    cur = await db().execute(
        "SELECT ep, proto FROM alive WHERE at <= ? ORDER BY at LIMIT ?",
        (recheck_before, max(1, int(need * 0.15))),
    )
    picks.extend((r["ep"], r["proto"]) for r in await cur.fetchall())

    seen = {p[0] for p in picks}
    max_id_cur = await db().execute("SELECT MAX(id) AS m FROM candidates")
    max_id = (await max_id_cur.fetchone())["m"] or 0

    remaining = need - len(picks)
    if remaining > 0 and max_id > 0:
        cursor = cursor % (max_id + 1)
        cur = await db().execute(
            "SELECT id, ep, proto FROM candidates "
            "WHERE id > ? AND ep NOT IN (SELECT ep FROM alive) "
            "ORDER BY id LIMIT ?",
            (cursor, remaining),
        )
        rows = await cur.fetchall()
        for r in rows:
            if r["ep"] not in seen:
                picks.append((r["ep"], r["proto"]))
                seen.add(r["ep"])
        if rows:
            cursor = rows[-1]["id"]
        else:
            # 到尾部了，从头再来一轮
            cur = await db().execute(
                "SELECT id, ep, proto FROM candidates "
                "WHERE ep NOT IN (SELECT ep FROM alive) ORDER BY id LIMIT ?",
                (remaining - len([1 for _ in rows]),),
            )
            rows = await cur.fetchall()
            for r in rows:
                if r["ep"] not in seen:
                    picks.append((r["ep"], r["proto"]))
                    seen.add(r["ep"])
            if rows:
                cursor = rows[-1]["id"]
    await meta_set("cursor", str(cursor))
    return picks[:need]


async def apply_results(
    results: list[dict],
    tolerance: int,
    alive_ttl: int,
    junk_ttl: int,
    max_alive: int,
    max_junk: int,
) -> tuple[int, int]:
    """results: [{p,t,ok,ms,stage,cls,cc}]，返回 (alive_count, junk_count)"""
    now = int(time.time())
    ok_n = 0
    for r in results:
        ep = r["p"]
        if r.get("ok"):
            ok_n += 1
            await db().execute(
                "INSERT INTO alive(ep,proto,ms,at,fails,cls,cc) VALUES(?,?,?,?,0,?,?) "
                "ON CONFLICT(ep) DO UPDATE SET proto=excluded.proto, ms=excluded.ms, "
                "at=excluded.at, fails=0, cls=excluded.cls, cc=excluded.cc",
                (ep, r["t"], r.get("ms", 0), now, r.get("cls", "d"), r.get("cc", "--")),
            )
            await db().execute("DELETE FROM junk WHERE ep=?", (ep,))
        else:
            cur = await db().execute("SELECT fails FROM alive WHERE ep=?", (ep,))
            row = await cur.fetchone()
            if row is not None:
                fails = row["fails"] + 1
                if fails < tolerance:
                    await db().execute(
                        "UPDATE alive SET fails=? WHERE ep=?", (fails, ep)
                    )
                    continue
                await db().execute("DELETE FROM alive WHERE ep=?", (ep,))
            await db().execute(
                "INSERT INTO junk(ep,proto,fails,at,err) VALUES(?,?,?,?,?) "
                "ON CONFLICT(ep) DO UPDATE SET fails=fails+1, at=excluded.at, err=excluded.err",
                (ep, r["t"], 1, now, str(r.get("stage", ""))[:40]),
            )
    # TTL 清理 + 上限
    await db().execute("DELETE FROM alive WHERE at < ?", (now - alive_ttl,))
    await db().execute("DELETE FROM junk WHERE at < ?", (now - junk_ttl,))
    keep = await fetchall(
        "SELECT ep FROM alive ORDER BY ms ASC LIMIT ?", (max_alive,)
    )
    if keep:
        marks = ",".join("?" for _ in keep)
        await db().execute(
            f"DELETE FROM alive WHERE ep NOT IN ({marks})",
            tuple(r["ep"] for r in keep),
        )
    keep_j = await fetchall(
        "SELECT ep FROM junk ORDER BY fails DESC, at DESC LIMIT ?", (max_junk,)
    )
    if keep_j:
        marks = ",".join("?" for _ in keep_j)
        await db().execute(
            f"DELETE FROM junk WHERE ep NOT IN ({marks})",
            tuple(r["ep"] for r in keep_j),
        )
    await db().commit()

    cur = await db().execute("SELECT COUNT(*) AS n FROM alive")
    alive_n = (await cur.fetchone())["n"]
    cur = await db().execute("SELECT COUNT(*) AS n FROM junk")
    junk_n = (await cur.fetchone())["n"]
    return alive_n, junk_n