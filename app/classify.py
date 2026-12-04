# -*- coding: utf-8 -*-
"""IP 归属：家宽/机房 + 国家码（ip-api.com 批量，免费无 key）。"""
from __future__ import annotations

import httpx

DC_WORDS = [
    "hosting", "cloud", "data center", "datacenter", "server", "vps",
    "dedicated", "colocation", "colo", "amazon", "aws", "google", "microsoft",
    "azure", "digitalocean", "linode", "ovh", "hetzner", "vultr", "contabo",
    "alibaba", "aliyun", "tencent", "leaseweb", "choopa", "colocrossing",
    "m247", "psychz", "quadranet", "gcore", "oracle", "cloudflare", "akamai",
    "fastly", "upcloud", "scaleway", "idc", "cnservers", "hostkey",
    "serverhub", "zenlayer", "cogent", "hurricane electric", "ntt",
]
RES_WORDS = [
    "telecom", "unicom", "broadband", "cable", "fiber", "fibre", "dsl",
    "internet service", "communications", "verizon", "comcast", "at&t",
    "charter", "cox", "centurylink", "vodafone", "deutsche telekom", "kddi",
    "softbank", "telstra", "rogers", "bell canada", "shaw", "telus",
    "virgin media", "talktalk", "sky broadband", "mobile", "cellular",
    "wireless", "china mobile", "china telecom", "china unicom", "isp",
]


def _hit(text: str, words: list[str]) -> bool:
    t = text.lower()
    return any(w in t for w in words)


def classify_by_text(hosting, asname: str, isp: str, org: str) -> str:
    blob = f"{asname} {isp} {org}".strip()
    if hosting is True:
        return "d"
    if _hit(blob, DC_WORDS):
        return "d"
    if _hit(blob, RES_WORDS):
        return "r"
    return "d"


async def classify(ips: list[str], max_batches: int = 3) -> dict[str, tuple[str, str]]:
    """返回 {ip: (cls, cc)}；失败返回空 dict（调用方按机房兜底）"""
    out: dict[str, tuple[str, str]] = {}
    unique = list(dict.fromkeys([ip for ip in ips if ip]))
    if not unique:
        return out
    chunks = [unique[i:i + 100] for i in range(0, len(unique), 100)][:max_batches]
    async with httpx.AsyncClient(timeout=8.0) as c:
        for chunk in chunks:
            try:
                r = await c.post(
                    "http://ip-api.com/batch"
                    "?fields=status,query,hosting,countryCode,as,asname,isp,org",
                    json=chunk,
                )
                if r.status_code != 200:
                    continue
                for row in r.json():
                    if row.get("status") != "success" or not row.get("query"):
                        continue
                    cc = (row.get("countryCode") or "").upper()[:2] or "--"
                    out[row["query"]] = (
                        classify_by_text(
                            row.get("hosting"),
                            row.get("asname") or row.get("as") or "",
                            row.get("isp") or "",
                            row.get("org") or "",
                        ),
                        cc,
                    )
            except Exception:  # noqa: BLE001
                continue
    return out