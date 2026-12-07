"""成本模型: 量化"保留旧字典"与"压缩重写"两种策略的空间与读放大开销。

字典升级后, 旧数据有两条出路:

A. 保留旧字典(retain)
   冷块永远不改写, 旧字典被钉住。
   - 空间开销 = 旧字典本体字节 + 陈旧压缩差距(旧字典压缩率落后新字典的部分)
   - 读放大   = 读者为读一个块可能要先取整个字典(冷缓存时),
               且内存里要常驻多个字典版本

B. 压缩重写(rewrite)
   后台把旧块全部改写到新字典, 完成后旧字典可回收。
   - 空间开销 = 迁移窗口内新旧两份短暂共存(本库逐块替换, 窗口 ≈ 单块级)
   - 读放大   = 稳态为 0; 迁移期间后台流量与前台读共享带宽(由限流约束)
   - 代价     = 一次性写放大(每块读一次+写一次)

数字均从当前索引统计与(实测或抽样的)新旧压缩率推算, 可直接比较。
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import TYPE_CHECKING, Optional

from .util import compress, now_ms

if TYPE_CHECKING:
    from .store import BlockStore


@dataclass
class StrategyCost:
    name: str
    space_overhead_bytes: int          # 稳态额外空间(字节)
    space_detail: dict = field(default_factory=dict)
    read_amplification: dict = field(default_factory=dict)
    write_amplification: dict = field(default_factory=dict)
    notes: list[str] = field(default_factory=list)

    def to_json(self) -> dict:
        return asdict(self)


@dataclass
class CostReport:
    generated_ms: int
    total_blocks: int
    total_comp_bytes: int
    dicts: list[dict]                  # 每个字典版本: id/state/size/引用块数
    measured_ratio: float              # 新压缩字节/旧压缩字节(实测或抽样)
    retain_old_dicts: StrategyCost
    rewrite_all: StrategyCost

    def to_json(self) -> dict:
        return asdict(self)

    def pretty(self) -> str:
        def mb(n: float) -> str:
            return f"{n / 1024 / 1024:.2f} MiB" if n >= 1024 * 1024 else f"{n / 1024:.1f} KiB"

        r, w = self.retain_old_dicts, self.rewrite_all
        lines = [
            "================ 字典升级成本报告 ================",
            f"块总数 {self.total_blocks}, 压缩数据共 {mb(self.total_comp_bytes)}, "
            f"剩余旧块压缩率(新/旧) {self.measured_ratio:.3f}",
            "字典版本:",
        ]
        for d in self.dicts:
            lines.append(
                f"  {d['dict_id']:<8} {d['state']:<8} 字典 {mb(d['size'])}, "
                f"被 {d['blocks']} 块引用 / {mb(d['comp_bytes'])}"
            )
        lines += [
            "",
            f"[A] {r.name}",
            f"    稳态额外空间: {mb(r.space_overhead_bytes)} "
            f"(字典保留 {mb(r.space_detail.get('dict_retention_bytes', 0))} + "
            f"陈旧压缩差距 {mb(r.space_detail.get('stale_compression_bytes', 0))})",
            f"    读放大: 冷缓存单读额外取字典 {mb(r.read_amplification.get('cold_cache_extra_bytes_per_read', 0))}"
            f"(单读放大 ~{r.read_amplification.get('worst_single_read_factor', 1)}x); "
            f"期望额外 {r.read_amplification.get('expected_extra_bytes_per_read', 0):.0f} B/读; "
            f"常驻字典内存 {mb(r.read_amplification.get('resident_dict_bytes', 0))}",
            f"    写放大: 无",
        ]
        for n in r.notes:
            lines.append(f"    - {n}")
        lines += [
            "",
            f"[B] {w.name}",
            f"    稳态额外空间: {mb(w.space_overhead_bytes)} "
            f"(迁移窗口内新旧共存峰值 {mb(w.space_detail.get('transient_bytes', 0))})",
            f"    读放大: 稳态 0; 迁移期间后台占用带宽 "
            f"{mb(w.read_amplification.get('background_bytes_per_sec', 0))}/s",
            f"    写放大: 一次性迁移 IO {mb(w.write_amplification.get('migration_io_bytes', 0))}"
            f"(读 {mb(w.write_amplification.get('migration_read_bytes', 0))} + "
            f"写 {mb(w.write_amplification.get('migration_write_bytes', 0))}), "
            f"按当前限流约 {w.write_amplification.get('migration_seconds_at_rate', 0):.1f} s",
        ]
        for n in w.notes:
            lines.append(f"    - {n}")
        lines.append("==================================================")
        return "\n".join(lines)


def _sample_ratio(
    store: "BlockStore", old_dict_ids: set, active_dict_id: str, sample_size: int
) -> Optional[float]:
    """对旧字典块做真实 解压->新字典压缩 抽样, 估计新旧压缩率。"""
    try:
        new_dict = store.dict_registry.read_bytes(active_dict_id)
    except KeyError:
        return None
    old_b = new_b = 0
    for e in store.index_snapshot().values():
        if e.dict_id not in old_dict_ids:
            continue
        try:
            data = store._read_entry_data(e)
        except Exception:
            continue
        if data is None:
            continue
        old_b += e.comp_len
        new_b += len(compress(data, new_dict))
        sample_size -= 1
        if sample_size <= 0:
            break
    return (new_b / old_b) if old_b > 0 else None


def compute_cost_report(store: "BlockStore", sample_size: int = 32) -> CostReport:
    """基于当前索引统计, 对比两种策略的开销。

    新旧压缩率优先从"当前仍引用旧字典的块"真实重压缩抽样(最多
    ``sample_size`` 个)得到; 抽样不可行时退化为迁移实测值。
    """
    stats = store._index.stats_by_dict()
    registry = store.dict_registry
    active = registry.active()
    active_id = active.dict_id if active else None

    old_dict_ids = {d for d in stats.keys() if d is not None and d != active_id}
    mig = store.migration_progress()

    ratio: Optional[float] = None
    if old_dict_ids and active_id is not None:
        # 优先对"当前仍引用旧字典的块"做真实重压缩抽样——它们正是两种
        # 策略共同的作用对象(迁移完成后剩下的即被保留的冷块)
        ratio = _sample_ratio(store, old_dict_ids, active_id, sample_size)
    if ratio is None and mig is not None and mig.measured_ratio is not None:
        ratio = mig.measured_ratio
    if ratio is None:
        ratio = 1.0

    # ---- 字典维度统计
    dicts_info = []
    dict_retention = 0
    old_comp_bytes = 0
    old_reads = 0
    total_reads = sum(s["reads"] for s in stats.values())
    for meta in registry.list():
        s = stats.get(meta.dict_id, {"blocks": 0, "comp_bytes": 0, "raw_bytes": 0, "reads": 0})
        dicts_info.append(
            {
                "dict_id": meta.dict_id,
                "state": meta.state,
                "size": meta.size,
                "blocks": s["blocks"],
                "comp_bytes": s["comp_bytes"],
            }
        )
        if meta.dict_id in old_dict_ids and s["blocks"] > 0:
            dict_retention += meta.size
            old_comp_bytes += s["comp_bytes"]
            old_reads += s["reads"]
    none_stats = stats.get(None)
    if none_stats:  # 无字典时代的块, 视作"必须改写"而非"保留"
        dicts_info.append(
            {
                "dict_id": "(none)",
                "state": "legacy",
                "size": 0,
                "blocks": none_stats["blocks"],
                "comp_bytes": none_stats["comp_bytes"],
            }
        )
        old_comp_bytes += none_stats["comp_bytes"]
        old_reads += none_stats["reads"]

    stale_gap = max(0.0, old_comp_bytes * (1.0 - ratio))
    n_old_dicts_with_blocks = len(
        [d for d in dicts_info if d["dict_id"] in old_dict_ids and d["blocks"] > 0]
    )
    avg_old_dict_size = dict_retention / max(1, n_old_dicts_with_blocks)
    old_block_count = sum(d["blocks"] for d in dicts_info if d["dict_id"] in old_dict_ids or d["dict_id"] == "(none)")
    avg_old_block_comp = old_comp_bytes / max(1, old_block_count)
    read_share_old = (old_reads / total_reads) if total_reads > 0 else 0.0
    # 单读放大: 冷缓存下读一个旧块需额外拉取整个字典
    worst_single_read_factor = 1.0 + avg_old_dict_size / max(1.0, avg_old_block_comp)

    retain = StrategyCost(
        name="保留旧字典(冷块不改写)",
        space_overhead_bytes=int(dict_retention + stale_gap),
        space_detail={
            "dict_retention_bytes": dict_retention,
            "stale_compression_bytes": int(stale_gap),
        },
        read_amplification={
            "warm_cache_extra_bytes_per_read": 0,
            "cold_cache_extra_bytes_per_read": int(avg_old_dict_size),
            "worst_single_read_factor": round(worst_single_read_factor, 2),
            "expected_extra_bytes_per_read": read_share_old * avg_old_dict_size,
            "resident_dict_bytes": sum(d["size"] for d in dicts_info),
            "resident_dict_versions": len([d for d in dicts_info if d["blocks"] > 0]),
        },
        write_amplification={},
        notes=[
            "旧字典被冷块钉住, 不能回收",
            "冷缓存读一个旧块需先取整个字典(读放大 = 字典大小/块大小)",
        ],
    )

    rate = store.config.migration_rate_bytes_per_sec
    migration_read = old_comp_bytes
    migration_write = int(old_comp_bytes * ratio)
    # 逐块替换: 索引换边后才删旧文件, 新旧共存窗口 ≈ 单块量级
    max_block_comp = max((e.comp_len for e in store.index_snapshot().values()), default=0)
    rewrite = StrategyCost(
        name="压缩重写(全部迁移到新字典)",
        space_overhead_bytes=0,
        space_detail={
            "transient_bytes": int(2 * max_block_comp),
        },
        read_amplification={
            "steady_state_extra_bytes_per_read": 0,
            "background_bytes_per_sec": int(rate),
        },
        write_amplification={
            "migration_read_bytes": migration_read,
            "migration_write_bytes": migration_write,
            "migration_io_bytes": migration_read + migration_write,
            "migration_seconds_at_rate": (migration_read + migration_write) / rate if rate else 0.0,
        },
        notes=[
            "逐块替换, 新旧共存窗口 ≈ 2×最大单块, 可忽略",
            "迁移完成后旧字典可回收, 稳态零额外空间",
        ],
    )

    total_blocks = sum(s["blocks"] for s in stats.values())
    total_comp = sum(s["comp_bytes"] for s in stats.values())
    return CostReport(
        generated_ms=now_ms(),
        total_blocks=total_blocks,
        total_comp_bytes=total_comp,
        dicts=dicts_info,
        measured_ratio=ratio,
        retain_old_dicts=retain,
        rewrite_all=rewrite,
    )
