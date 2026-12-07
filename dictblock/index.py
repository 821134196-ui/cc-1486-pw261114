"""块索引(内存结构 + WAL + manifest 持久化)。

索引项是不可变的 ``IndexEntry``: 任何变更都是整体替换(读侧无锁)。
每个块一个物理文件 ``<block_id>.<gen>.blk``, ``gen`` 随替换递增,
因此新旧版本文件名不同, 崩溃后的"部分替换"总能被识别并清理。
"""

from __future__ import annotations

import json
import os
import threading
from dataclasses import dataclass, replace
from typing import Iterator, Optional

from .errors import CorruptionError
from .util import RWLock, fsync_dir

_UNSET = object()


@dataclass(frozen=True)
class IndexEntry:
    """一个块的全部元数据。frozen: 更新 = 生成新实例换入索引。"""

    block_id: str
    file_name: str          # blocks/ 下的文件名, 含 gen
    dict_id: Optional[str]  # 压缩所用字典; None = 无字典(纯 zlib)
    comp_len: int           # 压缩后字节数
    raw_len: int            # 解压后字节数
    crc32: int              # 解压后数据的 CRC32
    gen: int                # 替换代数, 从 0 递增
    written_ms: int
    read_count: int = 0     # 访问统计(近似值, 崩溃可丢失最近增量)
    last_read_ms: int = 0

    def to_json(self) -> dict:
        return {
            "block_id": self.block_id,
            "file": self.file_name,
            "dict": self.dict_id,
            "comp_len": self.comp_len,
            "raw_len": self.raw_len,
            "crc32": self.crc32,
            "gen": self.gen,
            "written_ms": self.written_ms,
            "read_count": self.read_count,
            "last_read_ms": self.last_read_ms,
        }

    @staticmethod
    def from_json(d: dict) -> "IndexEntry":
        return IndexEntry(
            block_id=d["block_id"],
            file_name=d["file"],
            dict_id=d.get("dict"),
            comp_len=int(d["comp_len"]),
            raw_len=int(d["raw_len"]),
            crc32=int(d["crc32"]),
            gen=int(d["gen"]),
            written_ms=int(d["written_ms"]),
            read_count=int(d.get("read_count", 0)),
            last_read_ms=int(d.get("last_read_ms", 0)),
        )


class Index:
    """block_id -> IndexEntry 的线程安全映射。"""

    def __init__(self) -> None:
        self._m: dict[str, IndexEntry] = {}
        self._lock = RWLock()

    def get(self, block_id: str) -> Optional[IndexEntry]:
        with self._lock.read():
            return self._m.get(block_id)

    def put(self, entry: IndexEntry, expected_gen=_UNSET) -> bool:
        """写入索引项; 指定 expected_gen 时为 CAS(仅当前代数匹配才生效)。"""
        with self._lock.write():
            if expected_gen is not _UNSET:
                cur = self._m.get(entry.block_id)
                if cur is None or cur.gen != expected_gen:
                    return False
            self._m[entry.block_id] = entry
            return True

    def delete(self, block_id: str) -> Optional[IndexEntry]:
        with self._lock.write():
            return self._m.pop(block_id, None)

    def touch(self, block_id: str, read_ms: int) -> None:
        """记录一次读取(仅内存; 由检查点周期性落盘, 崩溃可丢失)。"""
        with self._lock.write():
            e = self._m.get(block_id)
            if e is not None:
                self._m[block_id] = replace(
                    e, read_count=e.read_count + 1, last_read_ms=read_ms
                )

    def snapshot(self) -> dict[str, IndexEntry]:
        """一致性快照(浅拷贝; entry 不可变, 因此拷贝即安全)。"""
        with self._lock.read():
            return dict(self._m)

    def stats_by_dict(self) -> dict[Optional[str], dict]:
        """按字典版本聚合: 块数 / 压缩字节 / 原始字节 / 读取次数。"""
        agg: dict[Optional[str], dict] = {}
        with self._lock.read():
            for e in self._m.values():
                s = agg.setdefault(
                    e.dict_id, {"blocks": 0, "comp_bytes": 0, "raw_bytes": 0, "reads": 0}
                )
                s["blocks"] += 1
                s["comp_bytes"] += e.comp_len
                s["raw_bytes"] += e.raw_len
                s["reads"] += e.read_count
        return agg

    def __len__(self) -> int:
        with self._lock.read():
            return len(self._m)


class Wal:
    """索引变更的追加日志。每条记录带单调递增 seq。

    manifest 检查点之后 WAL 被截断; 重开时回放 seq > manifest.seq 的记录。
    崩溃可能留下半行(仅可能出现在末尾), 回放时容忍并忽略。
    """

    def __init__(self, path: str, sync: bool = True) -> None:
        self.path = path
        self.sync = sync
        self._lock = threading.Lock()
        self._f = open(path, "ab")

    def append(self, seq: int, record: dict) -> None:
        line = json.dumps(
            dict(record, seq=seq), ensure_ascii=False, separators=(",", ":")
        ).encode("utf-8") + b"\n"
        with self._lock:
            self._f.write(line)
            self._f.flush()
            if self.sync:
                os.fsync(self._f.fileno())

    @staticmethod
    def read_all(path: str) -> list[dict]:
        if not os.path.exists(path):
            return []
        with open(path, "rb") as f:
            raw = f.read()
        records = []
        lines = raw.split(b"\n")
        for i, line in enumerate(lines):
            if not line.strip():
                continue
            try:
                records.append(json.loads(line))
            except json.JSONDecodeError:
                if i == len(lines) - 1:
                    break  # 崩溃留下的半截尾行, 忽略
                raise CorruptionError(f"WAL 第 {i + 1} 行损坏: {path}")
        return records

    def reset(self) -> None:
        """检查点完成后截断 WAL。"""
        with self._lock:
            self._f.close()
            with open(self.path, "wb") as f:
                if self.sync:
                    os.fsync(f.fileno())
            fsync_dir(os.path.dirname(os.path.abspath(self.path)))
            self._f = open(self.path, "ab")

    def close(self) -> None:
        with self._lock:
            if not self._f.closed:
                self._f.flush()
                if self.sync:
                    os.fsync(self._f.fileno())
                self._f.close()
