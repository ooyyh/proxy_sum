# -*- coding: utf-8 -*-
"""18 个公开源 + 端点解析（正则 + JSON 截断容错）。"""
from __future__ import annotations

import json
import re

import httpx

SOURCES = [
    ("https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/protocols/socks5/data.txt", "proxifly socks5"),
    ("https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/protocols/http/data.txt", "proxifly http"),
    ("https://raw.githubusercontent.com/Dahono-com/free-proxy-list/main/proxies/http.txt", "dahono http"),
    ("https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/http.txt", "thespeedx http"),
    ("https://raw.githubusercontent.com/proxmint/free-proxy-list/main/proxies/all.txt", "proxmint all"),
    ("https://freeproxyhub.net/api/v1/proxies?protocol=all&format=txt&limit=1000", "freeproxyhub"),
    ("https://raw.githubusercontent.com/iplocate/free-proxy-list/main/protocols/http.txt", "iplocate http"),
    ("https://api.proxora.io/api/tools/free-proxies?per_page=500&format=txt", "proxora"),
    ("https://api.proxyscraper.com/v1/http.txt", "proxyscraper http"),
    ("https://api.proxyscraper.com/v1/socks5.txt", "proxyscraper socks5"),
    ("https://proxylist.geonode.com/api/proxy-list?limit=100&page=1&sort_by=lastChecked&sort_type=desc", "geonode"),
    ("https://proxy.skuuy.com/api/proxies", "skuuy"),
    ("https://litport.net/api/free-proxy?limit=1000&sortBy=responseTimeMs_asc", "litport"),
    ("https://hproxy.com/api/proxy-list?format=json&limit=10000", "hproxy"),
    ("https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=http&proxy_format=ipport&format=text", "proxyscrape v4"),
    ("https://proxynest.live/api/proxies?protocol=all&limit=200&sort=latency", "proxynest"),
    ("https://rapidproxylist.org/", "rapidproxylist (html)"),
    ("https://hotproxylist.info/", "hotproxylist (html)"),
]

ENDPOINT_RE = re.compile(
    r"(?:(https?|socks4|socks5)://)?"
    r"(\d{1,3}(?:\.\d{1,3}){3}):(\d{2,5})",
    re.I,
)
LOCAL = {"http", "https", "socks4", "socks5"}


def _valid_ip(ip: str) -> bool:
    parts = ip.split(".")
    if len(parts) != 4:
        return False
    for p in parts:
        if not p.isdigit() or not 0 <= int(p) <= 255:
            return False
        if str(int(p)) != p:
            return False
    return True


def _valid_port(p: int) -> bool:
    return 0 < p <= 65535


def _norm_proto(v) -> str | None:
    if isinstance(v, str):
        s = v.lower()
        for k in ("socks5", "socks4"):
            if k in s:
                return k
        if "https" in s:
            return "https"
        if "http" in s:
            return "http"
        return None
    if isinstance(v, list):
        for x in v:
            p = _norm_proto(x)
            if p:
                return p
    return None


def _walk_json(node, out: set, depth: int = 0) -> None:
    if depth > 6 or node is None:
        return
    if isinstance(node, list):
        for x in node:
            _walk_json(x, out, depth + 1)
        return
    if not isinstance(node, dict):
        return
    ip = node.get("ip") or node.get("host") or node.get("address") \
        or node.get("ip_address") or node.get("hostname")
    port = node.get("port") or node.get("proxy_port") or node.get("proxyPort")
    if isinstance(ip, str) and port is not None:
        try:
            pn = int(port)
        except (TypeError, ValueError):
            pn = 0
        if _valid_ip(ip) and _valid_port(pn):
            proto = _norm_proto(node.get("protocol") or node.get("protocols")
                                or node.get("type") or node.get("proto")) or "http"
            out.add(f"{ip}:{pn}|{proto}")
    for v in node.values():
        if isinstance(v, (dict, list)):
            _walk_json(v, out, depth + 1)


def _try_json(text: str):
    try:
        return json.loads(text)
    except Exception:
        pass
    last = text.rfind("}")
    if last > 0:
        head = text.lstrip()[:1]
        sliced = text[: last + 1] + ("]" if head == "[" else "")
        try:
            return json.loads(sliced)
        except Exception:
            pass
    arr = []
    for m in re.finditer(r"\{[^{}]*\}", text):
        try:
            arr.append(json.loads(m.group(0)))
        except Exception:
            pass
    return arr or None


def parse_endpoints(text: str, max_chars: int) -> list[tuple[str, str]]:
    """返回 [(ep, proto)]，已去重"""
    text = text[:max_chars]
    out: set[str] = set()
    for m in ENDPOINT_RE.finditer(text):
        proto = (m.group(1) or "http").lower()
        ip, port = m.group(2), int(m.group(3))
        if proto not in LOCAL or not _valid_ip(ip) or not _valid_port(port):
            continue
        out.add(f"{ip}:{port}|{proto}")

    head = text.lstrip()[:1]
    if head in ("{", "["):
        parsed = _try_json(text)
        if parsed is not None:
            _walk_json(parsed, out)

    return [tuple(x.split("|", 1)) for x in out]  # type: ignore[return-value]


async def fetch_source(url: str, timeout: float, max_chars: int) -> str:
    async with httpx.AsyncClient(timeout=timeout, follow_redirects=True) as c:
        r = await c.get(url, headers={
            "user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                          "AppleWebKit/537.36 (KHTML, like Gecko) "
                          "Chrome/134.0.0.0 Safari/537.36",
            "accept": "text/plain,text/html,application/json,*/*",
        })
        r.raise_for_status()
        return r.text[:max_chars]