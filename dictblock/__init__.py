"""dictblock: 可并发读取、压缩写入、支持字典升级与后台迁移的块库。"""

from .costs import CostReport, StrategyCost, compute_cost_report
from .dicts import (
    DictMeta,
    DictRegistry,
    DictSource,
    LocalDictSource,
    train_dict,
)
from .errors import (
    CorruptionError,
    DictBlockError,
    DictUnavailable,
    InvalidBlockId,
    MigrationActiveError,
)
from .index import IndexEntry
from .migration import MigrationProgress, RewritePolicy
from .store import BlockStore, Reader, StoreConfig

__all__ = [
    "BlockStore",
    "StoreConfig",
    "Reader",
    "IndexEntry",
    "DictRegistry",
    "DictMeta",
    "DictSource",
    "LocalDictSource",
    "train_dict",
    "RewritePolicy",
    "MigrationProgress",
    "compute_cost_report",
    "CostReport",
    "StrategyCost",
    "DictBlockError",
    "CorruptionError",
    "DictUnavailable",
    "InvalidBlockId",
    "MigrationActiveError",
]

__version__ = "0.1.0"
