"""压缩字典的注册、分发与惰性获取。

- 字典内容是不可变文件 ``dicts/<dict_id>.zdict``;
- 元数据(版本、active/retired 状态)持久化在 ``dicts/registry.json``;
- 任意时刻至多一个 active 字典(新写入使用); retired 字典只要还有块
  引用就必须保留——这是"保留旧字典"策略的空间代价来源;
- 读取侧通过 ``DictSource`` 接口取字典, 允许"索引已到、字典未到":
  ``fetch`` 返回 None 表示尚未同步到。
"""

from __future__ import annotations

import json
import os
import threading
from dataclasses import dataclass
from typing import Iterable, Optional, Protocol

from .errors import CorruptionError
from .util import atomic_write, atomic_write_json, now_ms

DICTS_DIR = "dicts"
REGISTRY_FILE = "registry.json"

STATE_ACTIVE = "active"
STATE_RETIRED = "retired"


@dataclass(frozen=True)
class DictMeta:
    dict_id: str
    size: int
    created_ms: int
    state: str  # active | retired
    note: str = ""

    def to_json(self) -> dict:
        return {
            "size": self.size,
            "created_ms": self.created_ms,
            "state": self.state,
            "note": self.note,
        }


class DictRegistry:
    """字典版本注册表(线程安全)。持久化: registry.json 原子替换。"""

    def __init__(self, root: str) -> None:
        self.dir = os.path.join(root, DICTS_DIR)
        os.makedirs(self.dir, exist_ok=True)
        self._lock = threading.RLock()
        self._metas: dict[str, DictMeta] = {}
        self._active: Optional[str] = None
        self._counter = 0
        self._cache: dict[str, bytes] = {}

    # ------------------------------------------------------------ 持久化

    @classmethod
    def open(cls, root: str) -> "DictRegistry":
        reg = cls(root)
        path = os.path.join(reg.dir, REGISTRY_FILE)
        if os.path.exists(path):
            with open(path, "rb") as f:
                data = json.loads(f.read().decode("utf-8"))
            reg._counter = int(data.get("counter", 0))
            reg._active = data.get("active")
            for dict_id, m in data.get("dicts", {}).items():
                reg._metas[dict_id] = DictMeta(
                    dict_id=dict_id,
                    size=int(m["size"]),
                    created_ms=int(m["created_ms"]),
                    state=m["state"],
                    note=m.get("note", ""),
                )
        reg._reconcile()
        return reg

    def _reconcile(self) -> None:
        """启动对账: 清理未注册的字典文件; 注册了的文件缺失则视为损坏。"""
        with self._lock:
            for name in os.listdir(self.dir):
                if name.endswith(".tmp"):
                    os.unlink(os.path.join(self.dir, name))  # 中断的原子写
                elif name.endswith(".zdict"):
                    dict_id = name[: -len(".zdict")]
                    if dict_id not in self._metas:
                        os.unlink(os.path.join(self.dir, name))  # 崩溃遗留的孤儿
            for dict_id in self._metas:
                if not os.path.exists(self._path_of(dict_id)):
                    raise CorruptionError(f"注册表引用的字典文件缺失: {dict_id}")

    def _persist_locked(self) -> None:
        payload = {
            "counter": self._counter,
            "active": self._active,
            "dicts": {k: v.to_json() for k, v in self._metas.items()},
        }
        atomic_write_json(os.path.join(self.dir, REGISTRY_FILE), payload)

    def _path_of(self, dict_id: str) -> str:
        return os.path.join(self.dir, f"{dict_id}.zdict")

    # ------------------------------------------------------------ 查询

    def active(self) -> Optional[DictMeta]:
        with self._lock:
            return self._metas.get(self._active) if self._active else None

    def get(self, dict_id: str) -> DictMeta:
        with self._lock:
            try:
                return self._metas[dict_id]
            except KeyError:
                raise KeyError(f"未知字典: {dict_id}") from None

    def list(self) -> list[DictMeta]:
        with self._lock:
            return sorted(self._metas.values(), key=lambda m: m.dict_id)

    def read_bytes(self, dict_id: str) -> bytes:
        with self._lock:
            cached = self._cache.get(dict_id)
            if cached is not None:
                return cached
            self.get(dict_id)  # 校验存在性
            with open(self._path_of(dict_id), "rb") as f:
                data = f.read()
            self._cache[dict_id] = data
            return data

    # ------------------------------------------------------------ 变更

    def add(self, data: bytes, note: str = "") -> DictMeta:
        """登记新字典并设为 active(原 active 转为 retired)。"""
        if not data:
            raise ValueError("字典内容不能为空")
        with self._lock:
            self._counter += 1
            dict_id = f"d{self._counter:04d}"
            # 先写字典文件(原子), 再更新注册表; 崩溃只会产生孤儿文件
            atomic_write(self._path_of(dict_id), data)
            if self._active and self._active in self._metas:
                old = self._metas[self._active]
                self._metas[self._active] = DictMeta(
                    old.dict_id, old.size, old.created_ms, STATE_RETIRED, old.note
                )
            meta = DictMeta(dict_id, len(data), now_ms(), STATE_ACTIVE, note)
            self._metas[dict_id] = meta
            self._active = dict_id
            self._cache[dict_id] = data
            self._persist_locked()
            return meta

    def delete_unreferenced(self, referenced: set[str]) -> list[str]:
        """删除不再被任何块引用的 retired 字典, 返回删除的 dict_id 列表。"""
        deleted = []
        with self._lock:
            for dict_id, meta in list(self._metas.items()):
                if meta.state == STATE_RETIRED and dict_id not in referenced:
                    try:
                        os.unlink(self._path_of(dict_id))
                    except FileNotFoundError:
                        pass
                    del self._metas[dict_id]
                    self._cache.pop(dict_id, None)
                    deleted.append(dict_id)
            if deleted:
                self._persist_locked()
        return deleted


# ------------------------------------------------------------ 读取侧字典获取

class DictSource(Protocol):
    """读取侧获取字典的接口。返回 None 表示"字典尚未同步到"。"""

    def fetch(self, dict_id: str) -> Optional[bytes]: ...


class LocalDictSource:
    """默认实现: 直接从本地注册表读。"""

    def __init__(self, registry: DictRegistry) -> None:
        self._registry = registry

    def fetch(self, dict_id: str) -> Optional[bytes]:
        try:
            return self._registry.read_bytes(dict_id)
        except KeyError:
            return None


def train_dict(samples: Iterable[bytes], max_bytes: int = 112 * 1024) -> bytes:
    """从样本启发式构造字典: 截取各样本尾部拼接。

    注意: 这是演示用的简化实现。生产环境应使用 zstd 的词典训练
    (``zstd --train`` / ZDICT), 并以 zstd 字典替换本库的 zlib zdict。
    """
    chunks: list[bytes] = []
    total = 0
    for s in samples:
        if not s:
            continue
        take = s[-4096:] if len(s) > 4096 else s
        chunks.append(take)
        total += len(take)
        if total >= max_bytes:
            break
    result = b"".join(chunks)[-max_bytes:]
    if not result:
        raise ValueError("样本为空, 无法训练字典")
    return result
