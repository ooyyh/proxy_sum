# -*- coding: utf-8 -*-
"""异步 TCP 测活：HTTP CONNECT / SOCKS5 / SOCKS4 + 端到端 204 校验。"""
from __future__ import annotations

import asyncio
import time

TARGET_HOST = "cp.cloudflare.com"
TARGET_PATH = "/generate_204"


class _Reader:
    def __init__(self, reader: asyncio.StreamReader):
        self.r = reader
        self.buf = b""

    async def _fill(self, deadline: float) -> None:
        remain = deadline - time.monotonic()
        if remain <= 0:
            raise TimeoutError("read")
        chunk = await asyncio.wait_for(self.r.read(4096), remain)
        if not chunk:
            raise ConnectionError("closed")
        self.buf += chunk
        if len(self.buf) > 131072:
            raise ConnectionError("too-large")

    async def until(self, needle: bytes, deadline: float) -> bytes:
        while True:
            i = self.buf.find(needle)
            if i >= 0:
                end = i + len(needle)
                out, self.buf = self.buf[:end], self.buf[end:]
                return out
            await self._fill(deadline)

    async def exact(self, n: int, deadline: float) -> bytes:
        while len(self.buf) < n:
            await self._fill(deadline)
        out, self.buf = self.buf[:n], self.buf[n:]
        return out


def _status(head: bytes) -> int:
    parts = head.split(b" ", 2)
    if len(parts) >= 2 and parts[1].isdigit():
        return int(parts[1])
    return 0


async def check(ep: str, proto: str, timeout: float) -> tuple[bool, int, str]:
    """返回 (ok, ms, stage)"""
    t0 = time.monotonic()
    deadline = t0 + timeout
    host, port_s = ep.rsplit(":", 1)
    try:
        port = int(port_s)
    except ValueError:
        return False, 0, "bad-port"

    writer = None
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port), timeout
        )
        rd = _Reader(reader)

        if proto == "socks5":
            writer.write(b"\x05\x01\x00")
            await writer.drain()
            hello = await rd.exact(2, deadline)
            if hello != b"\x05\x00":
                return False, int((time.monotonic() - t0) * 1000), "socks5-auth"
            hb = TARGET_HOST.encode()
            writer.write(b"\x05\x01\x00\x03" + bytes([len(hb)]) + hb +
                         (80).to_bytes(2, "big"))
            await writer.drain()
            rep = await rd.exact(4, deadline)
            if rep[1] != 0:
                return False, int((time.monotonic() - t0) * 1000), "socks5-connect"
            atyp = rep[3]
            if atyp == 1:
                await rd.exact(6, deadline)
            elif atyp == 3:
                ln = (await rd.exact(1, deadline))[0]
                await rd.exact(ln + 2, deadline)
            elif atyp == 4:
                await rd.exact(18, deadline)

        elif proto == "socks4":
            writer.write(b"\x04\x01\x00\x50\x01\x01\x01\x01\x00")
            await writer.drain()
            rep = await rd.exact(8, deadline)
            if rep[1] != 0x5A:
                return False, int((time.monotonic() - t0) * 1000), "socks4-connect"
            return True, int((time.monotonic() - t0) * 1000), "socks4"

        else:
            writer.write(
                f"CONNECT {TARGET_HOST}:80 HTTP/1.1\r\n"
                f"Host: {TARGET_HOST}:80\r\n"
                "Proxy-Connection: keep-alive\r\n\r\n".encode()
            )
            await writer.drain()
            head = await rd.until(b"\r\n\r\n", deadline)
            st = _status(head)
            if st != 200:
                # 有些代理只支持绝对 URL 转发
                writer.write(
                    f"GET http://{TARGET_HOST}{TARGET_PATH} HTTP/1.1\r\n"
                    f"Host: {TARGET_HOST}\r\nConnection: close\r\n\r\n".encode()
                )
                await writer.drain()
                head2 = await rd.until(b"\r\n\r\n", deadline)
                st2 = _status(head2)
                if st2 == 204:
                    return True, int((time.monotonic() - t0) * 1000), "http-forward"
                return False, int((time.monotonic() - t0) * 1000), f"http-{st2 or st}"

        writer.write(
            f"GET {TARGET_PATH} HTTP/1.1\r\n"
            f"Host: {TARGET_HOST}\r\nConnection: close\r\n\r\n".encode()
        )
        await writer.drain()
        head = await rd.until(b"\r\n\r\n", deadline)
        st = _status(head)
        if st == 204:
            return True, int((time.monotonic() - t0) * 1000), "tunnel"
        return False, int((time.monotonic() - t0) * 1000), f"tunnel-{st}"

    except asyncio.TimeoutError:
        return False, int((time.monotonic() - t0) * 1000), "timeout"
    except Exception as e:  # noqa: BLE001
        return False, int((time.monotonic() - t0) * 1000), type(e).__name__.lower()
    finally:
        if writer is not None:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass