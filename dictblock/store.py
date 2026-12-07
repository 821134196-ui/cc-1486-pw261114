"""BlockStore: 可并发读取、压缩写入、字典升级与后台迁移的块库。

目录布局::

    <root>/
      blocks/<block_id>.<gen>.blk   # 每块一个文件, gen 随替换递增
      dicts/<dict_id>.zdict         # 不可变字典文件
      dicts/registry.json           # 字典注册表(原子替换)
      index/manifest.json           # 索引+迁移进度的检查点(原子替换)
      index/wal.log                 # 检查点之间的增量日志

持久化顺序(任意崩溃点都可恢复):
    写块文件+fsync -> WAL 追加+fsync -> 换内存索引 -> 异步删旧文件
崩溃恢复:
    manifest + WAL 回放重建索引; 扫描 blocks/ 清理未被索引引用的
    孤儿文件(部分替换的残骸); 未完成的迁移从上次游标继续。
"""

from __future__ import annotations

import json
import logging
import os
import re
import threading
import time
import uuid
import zlib
from dataclasses import dataclass
from typing import Callable, Optional

from .dicts import (
    DictRegistry,
    DictSource,
    LocalDictSource,
    train_dict,
)
from .errors import (
    CorruptionError,
    DictUnavailable,
    InvalidBlockId,
    MigrationActiveError,
)
from .index import Index, IndexEntry, Wal
from .migration import (
    STATE_DONE,
    STATE_REWRITING,
    MigrationProgress,
    Migrator,
    RewritePolicy,
)
from .util import (
    atomic_write_json,
    compress,
    decompress_checked,
    fsync_dir,
    now_ms,
)

log = logging.getLogger("dictblock")

BLOCKS_DIR = "blocks"
INDEX_DIR = "index"
MANIFEST_FILE = "manifest.json"
WAL_FILE = "wal.log"
SNAPSHOT_VERSION = 1

_BLOCK_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")


@dataclass
class StoreConfig:
    sync_writes: bool = True                 # 每次写/WAL 追加后 fsync
    checkpoint_ops: int = 256                # 多少次索引变更做一次 manifest 检查点
    autostart_migration: bool = True         # 打开时自动恢复未完成的迁移
    migration_rate_bytes_per_sec: float = 8 * 1024 * 1024   # 迁移稳态流量上限
    migration_burst_bytes: float = 4 * 1024 * 1024          # 迁移突发额度


class BlockStore:
    """块库主入口。单进程内线程安全; 不支持多进程同时打开同一目录。"""

    def __init__(self, root: str, config: Optional[StoreConfig] = None) -> None:
        self.config = config or StoreConfig()
        self.root = os.fspath(root)
        self.blocks_dir = os.path.join(self.root, BLOCKS_DIR)
        self.index_dir = os.path.join(self.root, INDEX_DIR)
        os.makedirs(self.blocks_dir, exist_ok=True)
        os.makedirs(self.index_dir, exist_ok=True)

        self._write_lock = threading.RLock()   # 单写者: 串行化 WAL/索引变更
        self._index = Index()
        self._seq = 0
        self._ops_since_ckpt = 0
        self._migration: Optional[MigrationProgress] = None
        self._migrator: Optional[Migrator] = None
        self._closed = False
        self._crashed = False

        self.dict_registry = DictRegistry.open(self.root)
        self._load_manifest()
        self._replay_wal()
        self._wal = Wal(self._wal_path, sync=self.config.sync_writes)
        try:
            self._reconcile_blocks()
            self._cleanup_tmp_files()
        except Exception:
            self._wal.close()
            raise
        if (
            self.config.autostart_migration
            and self._migration is not None
            and self._migration.state == STATE_REWRITING
        ):
            self._start_migrator(self._migration)

    @classmethod
    def open(cls, root: str, config: Optional[StoreConfig] = None) -> "BlockStore":
        return cls(root, config)

    def __enter__(self) -> "BlockStore":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    # ------------------------------------------------------------ 路径

    @property
    def _manifest_path(self) -> str:
        return os.path.join(self.index_dir, MANIFEST_FILE)

    @property
    def _wal_path(self) -> str:
        return os.path.join(self.index_dir, WAL_FILE)

    def _block_path(self, file_name: str) -> str:
        return os.path.join(self.blocks_dir, file_name)

    # ------------------------------------------------------------ 打开与恢复

    def _load_manifest(self) -> None:
        if not os.path.exists(self._manifest_path):
            return
        with open(self._manifest_path, "rb") as f:
            m = json.loads(f.read().decode("utf-8"))
        if m.get("version") != SNAPSHOT_VERSION:
            raise CorruptionError(f"不支持的 manifest 版本: {m.get('version')}")
        self._seq = int(m["seq"])
        for bid, ej in m.get("index", {}).items():
            self._index.put(IndexEntry.from_json(ej))
        if m.get("migration"):
            self._migration = MigrationProgress.from_json(m["migration"])

    def _replay_wal(self) -> None:
        for rec in Wal.read_all(self._wal_path):
            seq = int(rec.get("seq", -1))
            if seq <= self._seq:
                continue  # 检查点之前的历史记录
            op = rec.get("op")
            if op == "put":
                self._index.put(IndexEntry.from_json(rec["entry"]))
            elif op == "del":
                self._index.delete(rec["block_id"])
            elif op == "migration":
                self._migration = MigrationProgress.from_json(rec["progress"])
            else:
                raise CorruptionError(f"WAL 未知操作: {op!r}")
            self._seq = seq

    def _reconcile_blocks(self) -> None:
        """对账: 删除未被索引引用的孤儿文件; 索引引用的文件缺失即损坏。"""
        referenced = {e.file_name for e in self._index.snapshot().values()}
        for name in os.listdir(self.blocks_dir):
            if name not in referenced:
                os.unlink(self._block_path(name))  # 部分替换的残骸
        for name in referenced:
            if not os.path.exists(self._block_path(name)):
                raise CorruptionError(f"索引引用的块文件缺失: {name}")

    def _cleanup_tmp_files(self) -> None:
        for name in os.listdir(self.index_dir):
            if name.endswith(".tmp"):
                os.unlink(os.path.join(self.index_dir, name))

    # ------------------------------------------------------------ 写入路径

    def _validate_block_id(self, block_id: str) -> None:
        if not _BLOCK_ID_RE.match(block_id or ""):
            raise InvalidBlockId(f"非法 block_id: {block_id!r}")

    def _write_block_file(self, file_name: str, data: bytes) -> None:
        path = self._block_path(file_name)
        with open(path, "wb") as f:
            f.write(data)
            f.flush()
            if self.config.sync_writes:
                os.fsync(f.fileno())
        if self.config.sync_writes:
            fsync_dir(self.blocks_dir)

    def _read_block_file(self, file_name: str) -> bytes:
        with open(self._block_path(file_name), "rb") as f:
            return f.read()

    def _wal_append_locked(self, record: dict) -> None:
        self._seq += 1
        self._wal.append(self._seq, record)
        self._ops_since_ckpt += 1

    def _maybe_checkpoint_locked(self) -> None:
        if self._ops_since_ckpt >= self.config.checkpoint_ops:
            self._checkpoint_locked()

    def put(self, block_id: str, data: bytes) -> IndexEntry:
        """压缩写入一个块(覆盖同 id 旧块)。返回新索引项。"""
        self._check_open()
        self._validate_block_id(block_id)
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError("data 必须是 bytes")
        data = bytes(data)
        with self._write_lock:
            old = self._index.get(block_id)
            gen = old.gen + 1 if old else 0
            active = self.dict_registry.active()
            dict_id = active.dict_id if active else None
            dict_bytes = active and self.dict_registry.read_bytes(dict_id)
            comp = compress(data, dict_bytes)
            entry = IndexEntry(
                block_id=block_id,
                file_name=f"{block_id}.{gen}.blk",
                dict_id=dict_id,
                comp_len=len(comp),
                raw_len=len(data),
                crc32=zlib.crc32(data) & 0xFFFFFFFF,
                gen=gen,
                written_ms=now_ms(),
            )
            self._write_block_file(entry.file_name, comp)
            self._wal_append_locked({"op": "put", "entry": entry.to_json()})
            self._index.put(entry)
            if old is not None:
                self._unlink_block_quiet(old.file_name)
            self._maybe_checkpoint_locked()
            return entry

    def delete(self, block_id: str) -> bool:
        self._check_open()
        with self._write_lock:
            old = self._index.delete(block_id)
            if old is None:
                return False
            self._wal_append_locked({"op": "del", "block_id": block_id})
            self._unlink_block_quiet(old.file_name)
            self._maybe_checkpoint_locked()
            return True

    def _unlink_block_quiet(self, file_name: str) -> None:
        try:
            os.unlink(self._block_path(file_name))
        except FileNotFoundError:
            pass
        except OSError as e:  # 删除失败留下孤儿, 启动对账会清理
            log.warning("删除旧块文件失败 %s: %s", file_name, e)

    # ------------------------------------------------------------ 读取路径

    def _dict_bytes_for(self, dict_id: Optional[str]) -> Optional[bytes]:
        if dict_id is None:
            return None
        try:
            return self.dict_registry.read_bytes(dict_id)
        except KeyError:
            raise CorruptionError(f"索引引用的字典不存在: {dict_id}") from None

    def get(self, block_id: str) -> bytes:
        """读取一个块。与迁移/覆盖并发时自动重试(索引项可能刚被换掉)。"""
        self._check_open()
        for _ in range(3):
            entry = self._index.get(block_id)
            if entry is None:
                raise KeyError(block_id)
            try:
                comp = self._read_block_file(entry.file_name)
            except FileNotFoundError:
                continue  # 旧文件刚被替换删除, 重读索引
            data = decompress_checked(
                comp,
                self._dict_bytes_for(entry.dict_id),
                entry.raw_len,
                entry.crc32,
                block_id,
            )
            self._index.touch(block_id, now_ms())
            return data
        raise CorruptionError(f"块 {block_id} 读取反复竞争失败")

    def _read_entry_data(self, entry: IndexEntry) -> Optional[bytes]:
        """供迁移线程按索引项读取; 若该项已被并发替换/删除则返回 None。"""
        try:
            comp = self._read_block_file(entry.file_name)
        except FileNotFoundError:
            latest = self._index.get(entry.block_id)
            if latest is None or latest.gen != entry.gen:
                return None  # 已删除或已替换(新版本用新字典), 跳过
            raise CorruptionError(f"块文件丢失: {entry.file_name}") from None
        return decompress_checked(
            comp,
            self._dict_bytes_for(entry.dict_id),
            entry.raw_len,
            entry.crc32,
            entry.block_id,
        )

    # ------------------------------------------------------------ 快照读

    def index_snapshot(self) -> dict[str, IndexEntry]:
        return self._index.snapshot()

    def reader(self) -> "Reader":
        """基于当前索引快照的只读视图(共享本地字典缓存)。"""
        return Reader(
            self._index.snapshot(),
            self._read_block_file,
            LocalDictSource(self.dict_registry),
        )

    def export_index_snapshot(self) -> bytes:
        """导出索引快照(可分发给远端读者; 字典经另一通道同步)。"""
        payload = {
            "version": SNAPSHOT_VERSION,
            "entries": {b: e.to_json() for b, e in self._index.snapshot().items()},
        }
        return json.dumps(payload, ensure_ascii=False).encode("utf-8")

    @staticmethod
    def reader_from_snapshot(
        data: bytes,
        block_reader: Callable[[str], bytes],
        dict_source: DictSource,
    ) -> "Reader":
        """从导出的快照构造读者。``dict_source`` 可尚未持有全部字典。"""
        payload = json.loads(data.decode("utf-8"))
        if payload.get("version") != SNAPSHOT_VERSION:
            raise CorruptionError(f"不支持的快照版本: {payload.get('version')}")
        entries = {
            bid: IndexEntry.from_json(ej) for bid, ej in payload["entries"].items()
        }
        return Reader(entries, block_reader, dict_source)

    # ------------------------------------------------------------ 字典升级与迁移

    def upgrade_dictionary(
        self,
        dict_bytes: Optional[bytes] = None,
        *,
        samples=None,
        policy: Optional[RewritePolicy] = None,
        note: str = "",
    ) -> MigrationProgress:
        """升级压缩字典: 登记新字典为 active, 并启动后台迁移。

        旧块保持可读(其 dict_id 不变); 迁移按 policy 决定改写或永久保留。
        返回迁移进度对象; 若无旧数据, 返回的进度直接为 done。
        """
        self._check_open()
        if dict_bytes is None:
            if samples is None:
                raise ValueError("必须提供 dict_bytes 或 samples")
            dict_bytes = train_dict(samples)
        policy = policy or RewritePolicy()
        with self._write_lock:
            if self._migration is not None and self._migration.state != STATE_DONE:
                raise MigrationActiveError(
                    f"迁移 {self._migration.plan_id} 尚未完成"
                )
            meta = self.dict_registry.add(dict_bytes, note=note)
            stats = self._index.stats_by_dict()
            sources = [d for d in stats.keys() if d != meta.dict_id]
            progress = MigrationProgress(
                plan_id=uuid.uuid4().hex,
                target_dict_id=meta.dict_id,
                source_dict_ids=sources,
                state=STATE_DONE if not sources else STATE_REWRITING,
                policy=policy.to_json(),
                started_ms=now_ms(),
                updated_ms=now_ms(),
            )
            self._migration = progress
            self._persist_migration_locked(progress)
            if sources:
                self._start_migrator(progress)
            return progress.snapshot()

    def _start_migrator(self, progress: MigrationProgress) -> None:
        policy = RewritePolicy.from_json(progress.policy)
        self._migrator = Migrator(
            self,
            progress,
            policy,
            rate_bytes_per_sec=self.config.migration_rate_bytes_per_sec,
            burst_bytes=self.config.migration_burst_bytes,
        )
        self._migrator.start()

    def resume_migration(self, rate_bytes_per_sec: Optional[float] = None) -> bool:
        """(重)启动未完成的迁移。已在运行时可用来调整速率。"""
        self._check_open()
        with self._write_lock:
            if self._migration is None or self._migration.state == STATE_DONE:
                return False
            if self._migrator is not None and self._migrator.is_alive():
                if rate_bytes_per_sec:
                    self._migrator.set_rate(rate_bytes_per_sec)
                return True
            self._start_migrator(self._migration)
            if rate_bytes_per_sec and self._migrator is not None:
                self._migrator.set_rate(rate_bytes_per_sec)
            return True

    def migration_progress(self) -> Optional[MigrationProgress]:
        """当前/最近一次迁移的进度快照。"""
        if self._migrator is not None and self._migrator.is_alive():
            return self._migrator.progress
        return self._migration.snapshot() if self._migration else None

    def wait_for_migration(self, timeout: float = 60.0) -> MigrationProgress:
        """阻塞直到迁移完成(测试/演示辅助)。"""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            p = self.migration_progress()
            if p is None:
                raise RuntimeError("没有进行中的迁移")
            if p.state == STATE_DONE:
                return p
            time.sleep(0.02)
        raise TimeoutError("等待迁移完成超时")

    def cold_blocks_on_old_dicts(self) -> dict[Optional[str], list[str]]:
        """仍引用非 active 字典的块(迁移完成后即"永久保留旧字典"的冷块)。"""
        active = self.dict_registry.active()
        active_id = active.dict_id if active else None
        result: dict[Optional[str], list[str]] = {}
        for e in self._index.snapshot().values():
            if e.dict_id != active_id:
                result.setdefault(e.dict_id, []).append(e.block_id)
        return result

    def _replace_block(
        self, entry: IndexEntry, comp: bytes, dict_id: Optional[str]
    ) -> bool:
        """迁移用: 以新压缩内容替换 entry 指向的块(CAS 保护并发 put)。"""
        with self._write_lock:
            cur = self._index.get(entry.block_id)
            if cur is None or cur.gen != entry.gen:
                return False  # 已被并发改写, 放弃本次替换
            new_entry = IndexEntry(
                block_id=entry.block_id,
                file_name=f"{entry.block_id}.{entry.gen + 1}.blk",
                dict_id=dict_id,
                comp_len=len(comp),
                raw_len=entry.raw_len,
                crc32=entry.crc32,
                gen=entry.gen + 1,
                written_ms=now_ms(),
                read_count=entry.read_count,
                last_read_ms=entry.last_read_ms,
            )
            self._write_block_file(new_entry.file_name, comp)
            self._wal_append_locked({"op": "put", "entry": new_entry.to_json()})
            self._index.put(new_entry)
            self._unlink_block_quiet(entry.file_name)
            self._maybe_checkpoint_locked()
            return True

    # ------------------------------------------------------------ 进度持久化

    def _persist_migration_locked(self, progress: MigrationProgress) -> None:
        self._migration = progress
        self._wal_append_locked({"op": "migration", "progress": progress.to_json()})

    def _persist_migration(self, progress: MigrationProgress) -> None:
        if self._closed or self._crashed:
            return
        with self._write_lock:
            self._persist_migration_locked(progress)

    def _on_migration_done(self, progress: MigrationProgress) -> None:
        with self._write_lock:
            self._migration = progress
            referenced = set(self._index.stats_by_dict().keys()) - {None}
            deleted = self.dict_registry.delete_unreferenced(referenced)
            if deleted:
                log.info("迁移完成, 回收无引用字典: %s", deleted)
            self._checkpoint_locked()

    def _on_migration_error(self, progress: MigrationProgress) -> None:
        log.exception("迁移线程异常退出(plan=%s), 进度已持久化可恢复", progress.plan_id)

    # ------------------------------------------------------------ 检查点与关闭

    def _checkpoint_locked(self) -> None:
        manifest = {
            "version": SNAPSHOT_VERSION,
            "seq": self._seq,
            "created_ms": now_ms(),
            "index": {b: e.to_json() for b, e in self._index.snapshot().items()},
            "migration": self._migration.to_json() if self._migration else None,
        }
        atomic_write_json(self._manifest_path, manifest, sync=self.config.sync_writes)
        self._wal.reset()
        self._ops_since_ckpt = 0

    def checkpoint(self) -> None:
        self._check_open()
        with self._write_lock:
            self._checkpoint_locked()

    def close(self) -> None:
        if self._closed:
            return
        if self._migrator is not None and self._migrator.is_alive():
            self._migrator.stop()
            self._migrator.join(timeout=30)
        with self._write_lock:
            self._checkpoint_locked()
            self._wal.close()
        self._closed = True

    def _simulate_crash(self) -> None:
        """测试专用: 模拟进程崩溃 —— 停迁移线程, 不做检查点, 直接丢弃内存态。

        已 fsync 的 WAL/文件保留, 重开时走恢复路径。
        """
        if self._closed:
            return
        self._crashed = True
        if self._migrator is not None and self._migrator.is_alive():
            self._migrator.stop()
            self._migrator.join(timeout=30)
        try:
            self._wal.close()
        except Exception:
            pass
        self._closed = True

    def _check_open(self) -> None:
        if self._closed:
            raise RuntimeError("BlockStore 已关闭")


class Reader:
    """索引快照 + 惰性字典获取的只读视图。

    建模"读者拿到索引时可能还没拿到字典": 索引与块数据经一条通道到达,
    字典经另一条通道(``DictSource``)到达。缺字典时 ``get`` 抛
    :class:`DictUnavailable`, 调用方可重试, 或先按 ``required_dicts()``
    预取。字典按 reader 缓存, 每版本至多取一次。
    """

    def __init__(
        self,
        entries: dict[str, IndexEntry],
        block_reader: Callable[[str], bytes],
        dict_source: DictSource,
    ) -> None:
        self._entries = entries
        self._block_reader = block_reader
        self._source = dict_source
        self._dict_cache: dict[str, bytes] = {}
        self._cache_lock = threading.Lock()

    def required_dicts(self) -> set[str]:
        """该快照中所有块引用到的字典版本。"""
        return {e.dict_id for e in self._entries.values() if e.dict_id is not None}

    def __contains__(self, block_id: str) -> bool:
        return block_id in self._entries

    def __len__(self) -> int:
        return len(self._entries)

    def get(self, block_id: str) -> bytes:
        entry = self._entries.get(block_id)
        if entry is None:
            raise KeyError(block_id)
        dict_bytes: Optional[bytes] = None
        if entry.dict_id is not None:
            dict_bytes = self._dict_cache.get(entry.dict_id)
            if dict_bytes is None:
                fetched = self._source.fetch(entry.dict_id)
                if fetched is None:
                    raise DictUnavailable(entry.dict_id)
                with self._cache_lock:
                    self._dict_cache.setdefault(entry.dict_id, fetched)
                dict_bytes = fetched
        comp = self._block_reader(entry.file_name)
        return decompress_checked(
            comp, dict_bytes, entry.raw_len, entry.crc32, block_id
        )
