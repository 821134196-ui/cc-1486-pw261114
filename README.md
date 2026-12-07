# dictblock

可并发读取、压缩写入的块库, 支持**压缩字典在线升级**: 旧块永远可解压,
后台迁移在严格限流下推进, 冷块可被决策为"永久保留旧字典", 崩溃后从
部分替换中自恢复。纯 Python 标准库实现(zlib `zdict`), 零依赖。

## 需求到机制的映射

| 需求 | 机制 |
| --- | --- |
| 并发读取 + 压缩写入 | 索引项不可变(frozen dataclass), 读路径只在查表时持读锁, 文件 IO 在锁外; 写入由单写者锁串行化 |
| 字典升级后旧块能解压 | 每个索引项携带 `dict_id`; 字典是不可变文件, 只要还有块引用就保留 |
| 后台改写限流 | 令牌桶(`TokenBucket`), 迁移的**读+写字节都计费**; 运行中可 `set_rate` |
| 读者拿到索引时还没拿到字典 | `Reader` = 索引快照 + `DictSource` 惰性取字典; 缺字典抛 `DictUnavailable`, `required_dicts()` 支持预取 |
| 块索引 / 字典引用 / 迁移进度 | `IndexEntry`(manifest+WAL 持久化) / `DictRegistry` / `MigrationProgress`(游标+计数器, 随 WAL 落盘) |
| 哪些冷块一直用旧字典 | `RewritePolicy`: 热块直接改写; 冷块**试压缩测真实节省率**, 低于阈值则永久保留旧字典 |
| 重启从部分替换恢复 | 持久化顺序 + 启动对账(见下) |
| 两种策略的开销 | `compute_cost_report()` 量化空间与读放大, 见[成本模型](#成本模型) |

## 目录布局

```
<root>/
  blocks/<block_id>.<gen>.blk   # 每块一个文件; gen 随替换递增, 新旧永不同名
  dicts/<dict_id>.zdict         # 不可变字典文件
  dicts/registry.json           # 字典注册表(原子替换): 版本、active/retired
  index/manifest.json           # 索引 + 迁移进度的检查点(原子替换)
  index/wal.log                 # 检查点之间的增量日志(JSONL, 每条带 seq)
```

## 持久化顺序与崩溃恢复

每次变更(put / 迁移改写)严格按序:

```
写块文件 + fsync  →  WAL 追加 + fsync  →  换内存索引  →  异步删旧文件
```

由此, 任意崩溃点都是可恢复的:

| 崩溃点 | 恢复动作 |
| --- | --- |
| 块文件写了一半 | 索引未引用该文件 → 启动对账当孤儿删除 |
| 文件已写、WAL 未写 | 同上(孤儿), 逻辑上写入未发生 |
| WAL 已写、内存索引未换/进程退出 | 重开时回放 WAL(seq > manifest.seq) |
| 索引已换、旧文件未删 | 旧文件成孤儿 → 启动对账删除 |
| manifest 写了一半 | 原子替换保证要么旧要么新; WAL 未截断, 回放补齐 |
| 迁移中途 | 游标与计数器随 WAL 持久化; 重开后续跑。WAL 顺序保证"已持久化的游标绝不越过未持久化的改写", 漏改的块会被重新处理(幂等) |

启动对账(`_reconcile_blocks`): 删除所有未被索引引用的块文件(部分替换
的残骸); 索引引用但文件缺失 → `CorruptionError`(按持久化顺序不应发生)。
字典目录同理对账。

## 字典升级与迁移

`upgrade_dictionary(dict_bytes | samples=..., policy=...)`:

1. 新字典登记为 active(原 active 转 retired), 此后新写入用新字典;
2. 以当前索引统计确定源字典集合, 生成 `MigrationProgress` 并启动 `Migrator`。

`Migrator` 两遍扫描(每遍基于一致性快照):

- **pass 1 — 热块**: 最近有读/写活动(`cold_after_ms` 内), 无条件改写;
- **pass 2 — 冷块**: 读原块、用新字典**试压缩**, 实测节省率
  `>= min_savings_ratio` 才改写, 否则**永久保留旧字典**(`blocks_kept` 计数,
  可通过 `cold_blocks_on_old_dicts()` 查询决策集)。试压缩的输出若决定改写
  则直接复用, 不浪费。

被保留的冷块使其旧字典无法回收(`delete_unreferenced` 只删零引用的 retired
字典)——这正是"保留旧字典"策略的长期代价, 由成本报告量化。

替换是 CAS 的: 迁移线程读出索引项后, 若用户并发 `put` 同一块(代数变化),
本次改写放弃, 用户写入优先。

## 读者: 索引先于字典到达

```python
snap = store.export_index_snapshot()          # 索引经通道 A 分发
reader = BlockStore.reader_from_snapshot(
    snap, block_reader, dict_source)          # 字典经通道 B, 可能滞后
reader.required_dicts()                       # 预取清单: {'d0002', ...}
reader.get(bid)                               # 字典未到 → DictUnavailable(dict_id)
```

字典按 reader 缓存, 每个版本至多取一次; 所有读都校验解压后长度 + CRC32,
用错/缺失字典不会静默返回脏数据。

## 成本模型

`compute_cost_report(store)` 从索引统计与**真实重压缩抽样**(对当前仍引用
旧字典的块)计算两种策略:

**A. 保留旧字典**(冷块不改写)

- 空间开销 = `Σ 被钉住的旧字典大小` + `Σ(旧块压缩字节 × (1 − 新/旧压缩率))`(陈旧压缩差距)
- 读放大 = 冷缓存下读一个旧块需先取整个字典: 单读放大
  `1 + 字典大小/块大小` 倍; 期望额外 `Σ_d 读占比(d) × 字典大小(d)` B/读;
  另加常驻多版本字典的内存

**B. 压缩重写**(全部迁到新字典)

- 空间开销 ≈ 0(逐块替换, 新旧共存窗口 ≈ 2×最大单块); 完成后旧字典可回收
- 读放大 = 稳态 0; 迁移期间后台流量与前台共享带宽(由限流约束)
- 一次性写放大 = 每旧块读一次 + 写一次, 报告给出按当前限流的预计耗时

demo 实测(`python3 examples/demo.py`, 900 块日志/随机混合数据):

```
[A] 保留旧字典(冷块不改写)
    稳态额外空间: 7.0 KiB (字典保留 7.0 KiB + 陈旧压缩差距 0.0 KiB)
    读放大: 冷缓存单读额外取字典 7.0 KiB(单读放大 ~2.74x); 常驻字典内存 119.0 KiB
[B] 压缩重写(全部迁移到新字典)
    稳态额外空间: 0.0 KiB (迁移窗口内新旧共存峰值 8.0 KiB)
    读放大: 稳态 0; 迁移期间后台占用带宽 8.00 MiB/s
    写放大: 一次性迁移 IO 802.9 KiB(读 401.5 KiB + 写 401.5 KiB)
```

解读: 被决策保留的 100 个冷块是随机数据(字典无收益), 所以保留策略的
陈旧压缩差距为 0、代价只剩 7 KiB 字典本体; 但若这些冷块偶尔被读, 每次
冷缓存读都要拉整个字典——冷块越冷、字典越大, 保留策略的读放大越刺眼,
这正是用 `min_savings_ratio` 而不是"一律保留"做决策的原因。

## API 速览

```python
from dictblock import BlockStore, StoreConfig, RewritePolicy, train_dict, compute_cost_report

store = BlockStore.open("/data/blocks", StoreConfig(
    migration_rate_bytes_per_sec=8 << 20,   # 迁移限流(硬约束)
    migration_burst_bytes=4 << 20,
))
store.put("block-1", payload)
store.get("block-1")

store.upgrade_dictionary(train_dict(samples), policy=RewritePolicy(
    cold_after_ms=7 * 24 * 3600 * 1000,     # 多久不活动算冷块
    min_savings_ratio=0.05,                 # 冷块节省率阈值, 低于则永久保留旧字典
))
store.migration_progress()                  # 游标/计数/实测压缩率
store.wait_for_migration(60)
store.cold_blocks_on_old_dicts()            # 决策集: 哪些块永久留在旧字典
report = compute_cost_report(store)
print(report.pretty())
store.close()
```

## 测试

```
python3 -m unittest discover -s tests -v
```

18 个用例: 并发读写、迁移中并发读、字典升级后旧块可读、读者缺字典、
限流上界、冷块三分决策(热改写/冷有收益改写/冷无收益保留)、崩溃恢复
(进度续跑 + 孤儿清理 + WAL 回放)、损坏检测、成本报告。

## 限制与生产化路线

本库聚焦机制正确性, 以下是有意的简化及对应的生产化方向:

- **zlib `zdict` + 启发式训练** → 换 zstd 字典(`zstd --train`/ZDICT), 压缩率与速度都更好;
- **每块一个文件** → 追加式段(segment)存储 + 按存活率 compaction; 索引项的
  `file_name` 换成 `(segment, offset, len)` 即可, 恢复逻辑不变;
- **JSON manifest 全量检查点** → LSM 式索引或分片 manifest; WAL 回放已是增量;
- **单写者锁** → 按 block_id 前缀分片写锁; 读路径已无锁化(IO 在锁外);
- **访问统计在内存、检查点落盘** → 崩溃丢失最近增量, 对冷/热判定无害(近似足够);
- **单进程打开** → 多副本分发时, `export_index_snapshot` + `DictSource` 即是
  索引/字典分离复制的接口雏形。
