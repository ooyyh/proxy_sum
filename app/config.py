# -*- coding: utf-8 -*-
"""环境配置（全部可用环境变量覆盖）。"""
from __future__ import annotations

import os


def _int(name: str, default: int, lo: int = 0, hi: int = 10**9) -> int:
    try:
        v = int(os.environ.get(name, default))
    except ValueError:
        v = default
    return max(lo, min(hi, v))


def _float(name: str, default: float, lo: float = 0.1, hi: float = 600.0) -> float:
    try:
        v = float(os.environ.get(name, default))
    except ValueError:
        v = default
    return max(lo, min(hi, v))


class Settings:
    # 服务
    host: str = os.environ.get("HOST", "0.0.0.0")
    port: int = _int("PORT", 8080, 1, 65535)
    db_path: str = os.environ.get("DB_PATH", "/data/proxy.db")
    admin_token: str = os.environ.get("ADMIN_TOKEN", "change-me-admin-token")

    # 调度
    refresh_seconds: int = _int("REFRESH_SECONDS", 60, 5, 86400)
    batch_size: int = _int("BATCH_SIZE", 2000, 10, 20000)
    concurrency: int = _int("CONCURRENCY", 300, 1, 2000)
    timeout: float = _float("TIMEOUT_SEC", 4.0, 0.3, 60.0)
    fetch_every: int = _int("FETCH_EVERY", 6, 1, 100)
    classify_enabled: bool = os.environ.get("CLASSIFY", "1") == "1"

    # 池
    alive_ttl: int = _int("ALIVE_TTL_HOURS", 12, 1, 720) * 3600
    junk_ttl: int = _int("JUNK_TTL_HOURS", 12, 1, 720) * 3600
    tolerance: int = _int("ALIVE_TOLERANCE", 3, 1, 20)
    max_alive: int = _int("MAX_ALIVE", 5000, 10, 100000)
    max_junk: int = _int("MAX_JUNK", 5000, 10, 100000)
    max_candidates: int = _int("MAX_CANDIDATES", 200000, 100, 2_000_000)

    # 源
    source_timeout: float = _float("SOURCE_TIMEOUT_SEC", 20.0, 1.0, 120.0)
    max_source_chars: int = _int("MAX_SOURCE_CHARS", 2_000_000, 20_000, 20_000_000)


settings = Settings()