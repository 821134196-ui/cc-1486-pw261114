"""字典迁移: 限流的后台改写、冷块去留决策、可恢复的进度。

工作流程(一次字典升级 = 一个 plan):
  pass 1: 处理"热"块 —— 无条件改写到新字典;
  pass 2: 处理"冷"块 —— 先读+试压缩测量真实节省率,
          节省率 >= 阈值则改写, 否则**永久保留旧字典**(该字典因此被钉住,
          这就是"保留旧字典"策略的空间与读放大代价的来源)。

所有读/写字节都必须先通过令牌桶, 这是"控制重写流量"的硬约束。
进度(游标+计数器+策略快照)经 WAL/manifest 持久化, 崩溃重启后从
上次游标继续; 已改写的块因 dict_id 已变而自然跳过, 保证幂等。
"""

from __future__ import annotations

import threading
from dataclasses import asdict, dataclass, field
from typing import TYPE_CHECKING, Optional

from .index import IndexEntry
from .util import TokenBucket, compress, now_ms

if TYPE_CHECKING:  # 避免循环导入
    from .store import BlockStore

STATE_REWRITING = "rewriting"
STATE_DONE = "done"
STATE_ABORTED = "aborted"


@dataclass(frozen=True)
class RewritePolicy:
    """冷/热判定与冷块去留阈值。

    - ``cold_after_ms``: 最近一次活动(读或写)距今超过该值即为冷块;
    - ``min_savings_ratio``: 冷块试压缩后, 节省率达到该值才值得改写,
      否则永久保留旧字典。
    """

    cold_after_ms: int = 7 * 24 * 3600 * 1000
    min_savings_ratio: float = 0.05

    def is_hot(self, entry: IndexEntry, now: int) -> bool:
        last_activity = max(entry.last_read_ms, entry.written_ms)
        return (now - last_activity) < self.cold_after_ms

    def to_json(self) -> dict:
        return asdict(self)

    @staticmethod
    def from_json(d: dict) -> "RewritePolicy":
        return RewritePolicy(
            cold_after_ms=int(d["cold_after_ms"]),
            min_savings_ratio=float(d["min_savings_ratio"]),
        )


@dataclass
class MigrationProgress:
    """一次字典迁移的全部状态(可 JSON 序列化, 随 WAL/manifest 持久化)。"""

    plan_id: str
    target_dict_id: str
    source_dict_ids: list  # 可含 None(无字典时代写入的块)
    state: str = STATE_REWRITING
    pass_no: int = 1
    cursor: Optional[str] = None  # 已扫描到的 block_id(按字典序)
    blocks_scanned: int = 0
    blocks_rewritten: int = 0
    blocks_kept: int = 0          # 决策为"永久保留旧字典"的冷块数
    bytes_read: int = 0           # 迁移读流量(计费)
    bytes_written: int = 0        # 迁移写流量(计费)
    measured_old_bytes: int = 0   # 已改写块的旧压缩字节
    measured_new_bytes: int = 0   # 已改写块的新压缩字节
    policy: dict = field(default_factory=lambda: RewritePolicy().to_json())
    started_ms: int = 0
    updated_ms: int = 0

    @property
    def measured_ratio(self) -> Optional[float]:
        """实测 新压缩字节/旧压缩字节; 尚无样本时为 None。"""
        if self.measured_old_bytes > 0:
            return self.measured_new_bytes / self.measured_old_bytes
        return None

    def snapshot(self) -> "MigrationProgress":
        return MigrationProgress(**self.to_json())

    def to_json(self) -> dict:
        return asdict(self)

    @staticmethod
    def from_json(d: dict) -> "MigrationProgress":
        d = dict(d)
        d.setdefault("policy", RewritePolicy().to_json())
        return MigrationProgress(**d)


class Migrator(threading.Thread):
    """后台迁移线程。每个 BlockStore 至多一个实例在运行。"""

    CHECKPOINT_EVERY_OPS = 32
    CHECKPOINT_EVERY_MS = 1000

    def __init__(
        self,
        store: "BlockStore",
        progress: MigrationProgress,
        policy: RewritePolicy,
        rate_bytes_per_sec: float,
        burst_bytes: float,
    ) -> None:
        super().__init__(name=f"migrator-{progress.plan_id[:8]}", daemon=True)
        self._store = store
        self._progress = progress
        self._policy = policy
        self._bucket = TokenBucket(rate_bytes_per_sec, burst_bytes)
        self._stop_event = threading.Event()
        self._plock = threading.Lock()  # 保护 progress 的读侧快照
        self._last_ckpt_ms = 0
        self._ops_since_ckpt = 0

    # ------------------------------------------------------------ 控制面

    def stop(self) -> None:
        self._stop_event.set()

    def set_rate(self, rate_bytes_per_sec: float) -> None:
        self._bucket.set_rate(rate_bytes_per_sec)

    @property
    def progress(self) -> MigrationProgress:
        with self._plock:
            return self._progress.snapshot()

    # ------------------------------------------------------------ 主循环

    def run(self) -> None:
        store = self._store
        try:
            new_dict = store.dict_registry.read_bytes(self._progress.target_dict_id)
        except KeyError:
            with self._plock:
                self._progress.state = STATE_ABORTED
                self._progress.updated_ms = now_ms()
            self._persist()
            return

        sources = set(self._progress.source_dict_ids)
        start_pass = self._progress.pass_no
        try:
            for pass_no in (1, 2):
                if pass_no < start_pass:
                    continue
                if self._stop_event.is_set():
                    return
                if pass_no != self._progress.pass_no:
                    with self._plock:
                        self._progress.pass_no = pass_no
                        self._progress.cursor = None
                    self._persist()
                # 每遍扫描基于一个一致性快照; 扫描期间的新写入都用新字典,
                # 不在 sources 内, 自然被跳过
                entries = sorted(
                    store.index_snapshot().values(), key=lambda e: e.block_id
                )
                for entry in entries:
                    if self._stop_event.is_set():
                        return
                    cursor = self._progress.cursor
                    if cursor is not None and entry.block_id <= cursor:
                        continue
                    with self._plock:
                        self._progress.cursor = entry.block_id
                    if entry.dict_id not in sources:
                        continue
                    with self._plock:
                        self._progress.blocks_scanned += 1
                    hot = self._policy.is_hot(entry, now_ms())
                    if pass_no == 1 and not hot:
                        continue  # 冷块留到第二遍
                    self._process(entry, new_dict, hot)
                    self._maybe_persist()
            with self._plock:
                self._progress.state = STATE_DONE
                self._progress.updated_ms = now_ms()
            self._persist()
            store._on_migration_done(self._progress)
        except Exception:
            # 迁移失败不应拖垮进程; 进度已持久化, 可重开后恢复
            store._on_migration_error(self._progress)
            raise

    def _process(self, entry: IndexEntry, new_dict: bytes, hot: bool) -> None:
        store = self._store
        data = store._read_entry_data(entry)
        if data is None:
            return  # 被并发 put 替换(新版本已用新字典), 跳过
        if not self._bucket.consume(entry.comp_len, self._stop_event):
            return  # 读流量计费
        with self._plock:
            self._progress.bytes_read += entry.comp_len
        comp = compress(data, new_dict)
        savings = 1.0 - (len(comp) / entry.comp_len if entry.comp_len else 1.0)
        if not hot and savings < self._policy.min_savings_ratio:
            # 冷块且收益不足: 永久保留旧字典
            with self._plock:
                self._progress.blocks_kept += 1
            return
        if not self._bucket.consume(len(comp), self._stop_event):
            return  # 写流量计费
        if store._replace_block(entry, comp, self._progress.target_dict_id):
            with self._plock:
                self._progress.blocks_rewritten += 1
                self._progress.bytes_written += len(comp)
                self._progress.measured_old_bytes += entry.comp_len
                self._progress.measured_new_bytes += len(comp)

    # ------------------------------------------------------------ 进度持久化

    def _maybe_persist(self) -> None:
        self._ops_since_ckpt += 1
        now = now_ms()
        if (
            self._ops_since_ckpt >= self.CHECKPOINT_EVERY_OPS
            or now - self._last_ckpt_ms >= self.CHECKPOINT_EVERY_MS
        ):
            self._persist()

    def _persist(self) -> None:
        with self._plock:
            self._progress.updated_ms = now_ms()
            snap = self._progress.snapshot()
        self._store._persist_migration(snap)
        self._last_ckpt_ms = now_ms()
        self._ops_since_ckpt = 0
