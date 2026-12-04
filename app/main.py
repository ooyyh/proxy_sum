# -*- coding: utf-8 -*-
"""proxy_sum 满血版：FastAPI + SQLite + 异步高并发测活。"""
from __future__ import annotations

import asyncio
import logging
import os
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, Response
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, PlainTextResponse

from . import db, scheduler
from .checker import check
from .config import settings
from .sources import SOURCES, parse_endpoints

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
log = logging.getLogger("proxy_sum")

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
INDEX = os.path.join(BASE_DIR, "static", "index.html")

PROTO_OK = {"http", "https", "socks4", "socks5"}
POOL_OK = {"residential", "datacenter", "junk", "candidates"}
LOGIN_HTML = """<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Proxy Pool · 登录</title>
<style>
:root{--bg:#0a0d13;--panel:#111623;--line:#1d2534;--txt:#d8dee9;--dim:#7c8798;--acc:#4cc9f0;--bad:#ff5d5d}
*{box-sizing:border-box}html,body{height:100%}
body{margin:0;background:radial-gradient(1200px 600px at 50% -10%,#12203a,#0a0d13 55%);
color:var(--txt);font:14px/1.6 ui-monospace,Menlo,Consolas,monospace;display:flex;
align-items:center;justify-content:center;padding:20px}
.box{width:100%;max-width:360px;background:var(--panel);border:1px solid var(--line);
border-radius:14px;padding:26px 24px;box-shadow:0 20px 60px rgba(0,0,0,.45)}
h1{font-size:17px;margin:0 0 4px}.sub{color:var(--dim);font-size:12px;margin-bottom:18px}
label{display:block;font-size:11px;color:var(--dim);letter-spacing:.7px;margin-bottom:6px}
input{width:100%;background:#0c111b;color:var(--txt);border:1px solid var(--line);
border-radius:9px;padding:10px 12px;font:inherit;outline:none}
input:focus{border-color:var(--acc)}
button{width:100%;margin-top:14px;background:var(--acc);color:#08111c;border:0;
border-radius:9px;padding:10px;font:inherit;font-weight:700;cursor:pointer}
.err{color:var(--bad);font-size:12px;min-height:18px;margin-top:10px}
.foot{color:var(--dim);font-size:11px;margin-top:16px;text-align:center}
</style></head><body><form class="box" id="f"><h1>Proxy Pool</h1>
<div class="sub">家宽 / 机房 / 垃圾 · 需要管理员令牌</div>
<label for="t">Admin token</label><input id="t" type="password" autofocus>
<button type="submit">进入</button><div class="err" id="e"></div>
<div class="foot">Token 仅保存在 HttpOnly Cookie</div></form>
<script>
document.getElementById("f").onsubmit = async (ev) => {
  ev.preventDefault();
  const r = await fetch("/api/auth/login", {method:"POST",
    headers:{"content-type":"application/json"},
    body: JSON.stringify({token: document.getElementById("t").value.trim()})});
  if (r.ok) location.href = "/";
  else document.getElementById("e").textContent = "令牌不正确";
};
</script></body></html>"""


@asynccontextmanager
async def lifespan(app: FastAPI):
    await db.init()
    task = asyncio.create_task(scheduler.loop())
    log.info("scheduler started, db=%s", settings.db_path)
    try:
        yield
    finally:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        await db.close()


app = FastAPI(title="proxy_sum", lifespan=lifespan)


def token_of(req: Request) -> str:
    h = req.headers.get("authorization", "")
    if h.lower().startswith("bearer "):
        return h[7:].strip()
    return req.headers.get("x-admin-token") or req.cookies.get("pp_token") or ""


def authed(req: Request) -> bool:
    if not settings.admin_token:
        return True
    return token_of(req) == settings.admin_token


def unauth() -> JSONResponse:
    return JSONResponse({"error": "unauthorized"}, status_code=401)


@app.get("/", response_class=HTMLResponse)
async def index(req: Request):
    if not authed(req):
        return HTMLResponse(LOGIN_HTML)
    return FileResponse(INDEX, media_type="text/html; charset=utf-8")


@app.post("/api/auth/login")
async def login(req: Request, resp: Response):
    try:
        body = await req.json()
    except Exception:  # noqa: BLE001
        body = {}
    if settings.admin_token and body.get("token") != settings.admin_token:
        return JSONResponse({"error": "unauthorized"}, status_code=401)
    resp.set_cookie(
        "pp_token", settings.admin_token or "",
        httponly=True, samesite="strict", max_age=7 * 86400,
        secure=os.environ.get("COOKIE_SECURE", "0") == "1",
    )
    return {"ok": True}


@app.post("/api/auth/logout")
async def logout(resp: Response):
    resp.delete_cookie("pp_token")
    return {"ok": True}


@app.get("/health")
async def health():
    stats = scheduler.stats()
    return {
        "ok": True,
        "alive": await db.scalar("SELECT COUNT(*) FROM alive"),
        "junk": await db.scalar("SELECT COUNT(*) FROM junk"),
        "candidates": await db.count_candidates(),
        "lastRun": stats["last_run"],
    }


@app.get("/api/stats")
async def api_stats(req: Request):
    if not authed(req):
        return unauth()
    alive = await db.scalar("SELECT COUNT(*) FROM alive")
    junk = await db.scalar("SELECT COUNT(*) FROM junk")
    cand = await db.count_candidates()
    rows = await db.fetchall(
        "SELECT cls, COUNT(*) AS n FROM alive GROUP BY cls"
    )
    cls = {r["cls"]: r["n"] for r in rows}
    rows = await db.fetchall(
        "SELECT cc, COUNT(*) AS n FROM alive GROUP BY cc ORDER BY n DESC"
    )
    countries = [{"cc": r["cc"], "n": r["n"]} for r in rows]
    rows = await db.fetchall(
        "SELECT proto, COUNT(*) AS n FROM alive GROUP BY proto"
    )
    by_proto = {r["proto"]: r["n"] for r in rows}
    st = scheduler.stats()
    return {
        "alive": alive,
        "candidates": cand,
        "refreshMinutes": max(1, settings.refresh_seconds // 60),
        "pools": {"residential": cls.get("r", 0), "datacenter": cls.get("d", 0), "junk": junk},
        "byProto": by_proto,
        "countries": countries,
        "stats": {
            "runs": st["runs"],
            "checked": st["checked"],
            "ok": st["ok"],
            "lastRun": st["last_run"],
            "lastRunMs": st["last_ms"],
        },
    }


@app.get("/api/sources")
async def api_sources(req: Request):
    if not authed(req):
        return unauth()
    st = scheduler.stats()
    return {
        "cursor": st["src_cursor"],
        "sources": [
            {"i": i, "note": n, "url": u}
            for i, (u, n) in enumerate(SOURCES)
        ],
    }


@app.get("/api/list")
async def api_list(req: Request, pool: str = "residential", limit: int = 50,
                   offset: int = 0, proto: str = "", country: str = ""):
    if not authed(req):
        return unauth()
    limit = max(1, min(500, limit))
    offset = max(0, offset)
    if pool == "junk":
        sql = "SELECT ep AS p, proto AS t, fails, at, err FROM junk"
        args: list = []
        where = []
        if proto in PROTO_OK:
            where.append("proto=?")
            args.append(proto)
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY fails DESC, at DESC LIMIT ? OFFSET ?"
        args += [limit, offset]
        rows = await db.fetchall(sql, tuple(args))
        total = await db.scalar("SELECT COUNT(*) FROM junk")
        return {"pool": pool, "total": total, "data": [dict(r) for r in rows]}

    if pool == "candidates":
        pass  # 候选分片在服务器版里统一存 candidates 表，下面返回样本
        rows = await db.fetchall(
            "SELECT ep AS p, proto AS t, src, seen FROM candidates "
            "ORDER BY id DESC LIMIT ? OFFSET ?", (limit, offset)
        )
        total = await db.count_candidates()
        return {"pool": pool, "total": total, "data": [dict(r) for r in rows]}

    cls = "d" if pool == "datacenter" else "r"
    sql = ("SELECT ep AS p, proto AS t, ms, at, fails, cls, cc "
           "FROM alive WHERE cls=?")
    args = [cls]
    if proto in PROTO_OK:
        sql += " AND proto=?"
        args.append(proto)
    if country and country.upper() not in ("ALL", ""):
        sql += " AND cc=?"
        args.append(country.upper())
    sql += " ORDER BY ms ASC LIMIT ? OFFSET ?"
    args += [limit, offset]
    rows = await db.fetchall(sql, tuple(args))
    total_sql = "SELECT COUNT(*) FROM alive WHERE cls=?"
    total_args = [cls]
    if proto in PROTO_OK:
        total_sql += " AND proto=?"
        total_args.append(proto)
    if country and country.upper() not in ("ALL", ""):
        total_sql += " AND cc=?"
        total_args.append(country.upper())
    total = await db.scalar(total_sql, tuple(total_args))
    return {"pool": pool, "total": total, "data": [dict(r) for r in rows]}


@app.get("/api/random")
async def api_random(req: Request, n: int = 1, pool: str = "residential",
                     country: str = ""):
    if not authed(req):
        return unauth()
    n = max(1, min(50, n))
    sql = "SELECT ep AS p, proto AS t, ms, at, fails, cls, cc FROM alive"
    where = []
    args: list = []
    if pool in ("residential", "datacenter"):
        where.append("cls=?")
        args.append("r" if pool == "residential" else "d")
    if country and country.upper() not in ("ALL", ""):
        where.append("cc=?")
        args.append(country.upper())
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += " ORDER BY RANDOM() LIMIT ?"
    args.append(n)
    rows = await db.fetchall(sql, tuple(args))
    return {"pool": pool, "data": [dict(r) for r in rows]}


@app.get("/api/export")
async def api_export(req: Request, pool: str = "all", format: str = "txt",
                     country: str = "", proto: str = ""):
    if not authed(req):
        return unauth()
    sql = "SELECT ep, proto FROM alive"
    where, args = [], []
    if pool in ("residential", "datacenter"):
        where.append("cls=?")
        args.append("r" if pool == "residential" else "d")
    if country and country.upper() not in ("ALL", ""):
        where.append("cc=?")
        args.append(country.upper())
    if proto in PROTO_OK:
        where.append("proto=?")
        args.append(proto)
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += " ORDER BY ms ASC"
    rows = await db.fetchall(sql, tuple(args))
    if format == "json":
        return {"data": [dict(r) for r in rows]}
    if format == "proxy":
        return PlainTextResponse("".join(f"{r['proto']}://{r['ep']}\n" for r in rows))
    return PlainTextResponse("".join(f"{r['ep']}\n" for r in rows))


@app.get("/api/check")
async def api_check(req: Request, p: str = "", t: str = "http", timeout: float = 4.0):
    if not authed(req):
        return unauth()
    if ":" not in p or t not in PROTO_OK:
        return JSONResponse({"error": "bad params"}, status_code=400)
    ok, ms, stage = await check(p, t, max(0.5, min(15.0, timeout)))
    return {"p": p, "t": t, "ok": ok, "ms": ms, "stage": stage}


# ---------------- admin ----------------
@app.post("/api/admin/verify")
async def admin_verify(req: Request):
    if not authed(req):
        return unauth()
    return {"ok": True}


@app.post("/api/admin/run")
async def admin_run(req: Request, batch: int = 2000):
    if not authed(req):
        return unauth()
    out = await scheduler.run_once(force=True, batch=max(10, min(20000, batch)))
    return {"ok": True, **out}


@app.post("/api/admin/import")
async def admin_import(req: Request):
    if not authed(req):
        return unauth()
    body = (await req.body()).decode("utf-8", "replace")
    items = parse_endpoints(body, settings.max_source_chars)
    added = await db.add_candidates(
        [(ep, proto, -1, int(time.time())) for ep, proto in items]
    )
    return {"ok": True, "parsed": len(items), "added": added}


@app.post("/api/admin/delete")
async def admin_delete(req: Request, p: str, pool: str = "residential"):
    if not authed(req):
        return unauth()
    if ":" not in p:
        return JSONResponse({"error": "bad p"}, status_code=400)
    if pool == "junk":
        await db.execute("DELETE FROM junk WHERE ep=?", (p,))
    else:
        await db.execute("DELETE FROM alive WHERE ep=?", (p,))
    await db.commit()
    return {"ok": True, "p": p, "pool": pool}


@app.post("/api/admin/clear-junk")
async def admin_clear_junk(req: Request):
    if not authed(req):
        return unauth()
    await db.execute("DELETE FROM junk")
    await db.commit()
    return {"ok": True}


@app.post("/api/admin/reset")
async def admin_reset(req: Request, what: str = "cursor"):
    if not authed(req):
        return unauth()
    if what in ("cursor", "all"):
        await db.meta_set("cursor", "0")
        await db.meta_set("src_cursor", "0")
    if what in ("junk", "all"):
        await db.execute("DELETE FROM junk")
        await db.commit()
    return {"ok": True, "what": what}