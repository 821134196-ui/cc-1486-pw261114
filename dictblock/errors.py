"""dictblock 异常层次。"""

from __future__ import annotations


class DictBlockError(Exception):
    """库内所有异常的基类。"""


class CorruptionError(DictBlockError):
    """数据或索引损坏(校验和不匹配、索引引用的文件缺失等)。"""


class DictUnavailable(DictBlockError):
    """读取侧尚未拿到块所需的字典(索引已到达、字典仍在同步途中)。

    调用方可以稍后重试, 或先通过 ``Reader.required_dicts()`` 预取。
    """

    def __init__(self, dict_id: str):
        self.dict_id = dict_id
        super().__init__(f"字典尚未可用: {dict_id!r}")


class MigrationActiveError(DictBlockError):
    """已有一次字典迁移在进行中, 拒绝再次升级字典。"""


class InvalidBlockId(DictBlockError, ValueError):
    """非法 block_id。"""
