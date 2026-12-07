"""并发原语、持久化与压缩的公共工具。"""

from __future__ import annotations

import json
import os
import threading
import time
import zlib
from contextlib import contextmanager

from .errors import CorruptionError


def now_ms() -> int:
    return int(time.time() * 1000)


# ---------------------------------------------------------------- 文件持久化

def fsync_dir(path: str) -> None:
    """fsync 目录, 保证目录项( rename / create )落盘。失败时静默降级。"""
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def atomic_write(path: str, data: bytes, sync: bool = True) -> None:
    """写临时文件后 rename, 保证任意崩溃点下要么旧版本要么新版本。"""
    tmp = path + ".tmp"
    with open(tmp, "wb") as f:
        f.write(data)
        f.flush()
        if sync:
            os.fsync(f.fileno())
    os.replace(tmp, path)
    if sync:
        fsync_dir(os.path.dirname(os.path.abspath(path)))


def atomic_write_json(path: str, obj, sync: bool = True) -> None:
    payload = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    atomic_write(path, payload, sync=sync)


# ---------------------------------------------------------------- 压缩

def compress(data: bytes, dict_bytes: bytes | None) -> bytes:
    if dict_bytes:
        c = zlib.compressobj(
            6, zlib.DEFLATED, zlib.MAX_WBITS, 8, zlib.Z_DEFAULT_STRATEGY, dict_bytes
        )
        return c.compress(data) + c.flush()
    return zlib.compress(data, 6)


def decompress(comp: bytes, dict_bytes: bytes | None) -> bytes:
    if dict_bytes:
        d = zlib.decompressobj(zlib.MAX_WBITS, zdict=dict_bytes)
        out = d.decompress(comp)
        if not d.eof:
            raise CorruptionError("压缩流不完整(可能被截断)")
        return out
    return zlib.decompress(comp)


def decompress_checked(
    comp: bytes,
    dict_bytes: bytes | None,
    raw_len: int,
    crc32: int,
    block_id: str = "?",
) -> bytes:
    """解压并校验长度与 CRC32(对解压后数据)。任何不匹配都视为损坏。"""
    try:
        data = decompress(comp, dict_bytes)
    except zlib.error as e:  # 含"用了字典压缩但没给字典"等情形
        raise CorruptionError(f"块 {block_id} 解压失败: {e}") from e
    if len(data) != raw_len:
        raise CorruptionError(
            f"块 {block_id} 长度校验失败: {len(data)} != {raw_len}"
        )
    if (zlib.crc32(data) & 0xFFFFFFFF) != crc32:
        raise CorruptionError(f"块 {block_id} CRC32 校验失败")
    return data


# ---------------------------------------------------------------- 并发原语

class RWLock:
    """写者优先的读写锁。索引查找走读锁, 变更走写锁。"""

    def __init__(self) -> None:
        self._cond = threading.Condition()
        self._readers = 0
        self._writer = False
        self._writers_waiting = 0

    @contextmanager
    def read(self):
        with self._cond:
            while self._writer or self._writers_waiting > 0:
                self._cond.wait()
            self._readers += 1
        try:
            yield
        finally:
            with self._cond:
                self._readers -= 1
                if self._readers == 0:
                    self._cond.notify_all()

    @contextmanager
    def write(self):
        with self._cond:
            self._writers_waiting += 1
            try:
                while self._writer or self._readers > 0:
                    self._cond.wait()
                self._writer = True
            finally:
                self._writers_waiting -= 1
        try:
            yield
        finally:
            with self._cond:
                self._writer = False
                self._cond.notify_all()


class TokenBucket:
    """令牌桶限流。后台迁移的读+写字节都必须先取到令牌才能进行。

    - ``rate_per_sec``: 稳态速率(字节/秒)
    - ``burst``: 允许的瞬间突发(字节)
    ``consume(n)`` 阻塞直到攒够 n 个令牌; n 可以大于 burst(等待时间相应变长)。
    传入 ``cancel`` 事件可在停止时提前返回 False。
    """

    def __init__(self, rate_per_sec: float, burst: float) -> None:
        if rate_per_sec <= 0:
            raise ValueError("rate_per_sec 必须为正")
        self._rate = float(rate_per_sec)
        self._capacity = float(max(burst, 1))
        self._tokens = self._capacity
        self._ts = time.monotonic()
        self._cond = threading.Condition()

    def set_rate(self, rate_per_sec: float) -> None:
        if rate_per_sec <= 0:
            raise ValueError("rate_per_sec 必须为正")
        with self._cond:
            now = time.monotonic()
            self._tokens = min(
                self._capacity, self._tokens + (now - self._ts) * self._rate
            )
            self._ts = now
            self._rate = float(rate_per_sec)
            self._cond.notify_all()

    @property
    def rate(self) -> float:
        return self._rate

    def consume(self, n: float, cancel: threading.Event | None = None) -> bool:
        if n <= 0:
            return True
        with self._cond:
            while True:
                now = time.monotonic()
                # 等待大额请求时允许令牌累积到 n, 否则封顶于 burst
                cap = max(self._capacity, n)
                self._tokens = min(cap, self._tokens + (now - self._ts) * self._rate)
                self._ts = now
                if self._tokens >= n:
                    self._tokens -= n
                    return True
                if cancel is not None and cancel.is_set():
                    return False
                wait = (n - self._tokens) / self._rate
                self._cond.wait(timeout=min(wait, 0.1))
