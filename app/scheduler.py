# -*- coding: utf-8 -*-
"""后台调度：抓源 -> 选批 -> 异步测活 -> 分类 -> 落库。"""
from __future__ import annotations

import asyncio
import logging
import time

from . import db
from .checker import check
from .classify import classify
from .config import settings
from .sources import SOURCES, fetch_source, parse_endpoints

log = logging.getLogger("proxy_sum")
_lock = asyncio.Lock()

_state = {
    "runs": 0,
    "checked": 0,
    "ok": 0,
    "src_cursor": 0,
    "last_run": 0,
    "last_ms": 0,
}


async def load_state() -> None:
    _state["runs"] = int(await db.meta_get("runs", "0") or 0)
    _state["checked"] = int(await db.meta_get("checked", "0") or 0)
    _state["ok"] = int(await db.meta_get("ok", "0") or 0)
    _state["src_cursor"] = int(await db.meta_get("src_cursor", "0") or 0)
    _state["last_run"] = int(await db.meta_get("last_run", "0") or 0)


async def _save_state() -> None:
    for k in ("runs", "checked", "ok", "src_cursor", "last_run", "last_ms"):
        await db.meta_set(k, str(_state[k]))


async def run_once(force: bool = False, batch: int | None = None) -> dict:
    async with _lock:
        t0 = time.time()
        now = int(t0)
        if not force and _state["last_run"] and now - _state["last_run"] < settings.refresh_seconds:
            return {"skipped": True}

        # 1) 抓源
        fresh = 0
        if _state["runs"] % settings.fetch_every == 0:
            idx = _state["src_cursor"] % len(SOURCES)
            url, note = SOURCES[idx]
            try:
                body = await fetch_source(url, settings.source_timeout,
                                          settings.max_source_chars)
                items = parse_endpoints(body, settings.max_source_chars)
                fresh = await db.add_candidates(
                    [(ep, proto, idx, now) for ep, proto in items]
                )
                log.info("source %s: %d parsed, %d new", note, len(items), fresh)
            except Exception as e:  # noqa: BLE001
                log.warning("source %s failed: %s", note, e)
            _state["src_cursor"] = (idx + 1) % len(SOURCES)

        # 2) 选批
        need = batch or settings.batch_size
        cursor = int(await db.meta_get("cursor", "0") or 0)
        recheck_before = now - max(600, settings.refresh_seconds * 5)
        picks = await db.pick_batch(cursor, need, recheck_before)
        if not picks:
            return {"skipped": True, "reason": "no candidates"}

        # 3) 测活（高并发）
        sem = asyncio.Semaphore(settings.concurrency)

        async def one(ep: str, proto: str) -> dict:
            async with sem:
                ok, ms, stage = await check(ep, proto, settings.timeout)
                return {"p": ep, "t": proto, "ok": ok, "ms": ms, "stage": stage}

        results = await asyncio.gather(*(one(ep, proto) for ep, proto in picks))
        ok_n = sum(1 for r in results if r["ok"])

        # 4) 新存活分类
        if settings.classify_enabled and ok_n:
            new_eps = [r["p"] for r in results if r["ok"]]
            info = await classify(
                [ep.rsplit(":", 1)[0] for ep in new_eps],
                max_batches=3,
            )
            for r in results:
                if not r["ok"]:
                    continue
                ip = r["p"].rsplit(":", 1)[0]
                cls, cc = info.get(ip, ("d", "--"))
                r["cls"], r["cc"] = cls, cc

        # 5) 落库
        alive_n, junk_n = await db.apply_results(
            results,
            tolerance=settings.tolerance,
            alive_ttl=settings.alive_ttl,
            junk_ttl=settings.junk_ttl,
            max_alive=settings.max_alive,
            max_junk=settings.max_junk,
        )

        _state["runs"] += 1
        _state["checked"] += len(results)
        _state["ok"] += ok_n
        _state["last_run"] = now
        _state["last_ms"] = int((time.time() - t0) * 1000)
        await _save_state()

        out = {
            "skipped": False,
            "batch": len(picks),
            "ok": ok_n,
            "alive": alive_n,
            "junk": junk_n,
            "fresh": fresh,
            "ms": _state["last_ms"],
        }
        log.info("round %s", out)
        return out


async def loop() -> None:
    await load_state()
    await asyncio.sleep(1.0)
    while True:
        try:
            await run_once()
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            log.exception("round failed: %s", e)
        await asyncio.sleep(settings.refresh_seconds)


def stats() -> dict:
    return dict(_state)