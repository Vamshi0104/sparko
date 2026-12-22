"""Spark Classic 3.5.10 named on-heap and disk levels. No runtime discovery."""

from types import MappingProxyType
from typing import NamedTuple


class Storage(NamedTuple):
    memory: bool
    disk: bool
    deserialized: bool
    replicas: int


STORAGE = MappingProxyType(
    {
        "MEMORY_ONLY": Storage(True, False, False, 1),
        "MEMORY_ONLY_2": Storage(True, False, False, 2),
        "MEMORY_AND_DISK": Storage(True, True, False, 1),
        "MEMORY_AND_DISK_2": Storage(True, True, False, 2),
        "MEMORY_AND_DISK_DESER": Storage(True, True, True, 1),
        "DISK_ONLY": Storage(False, True, False, 1),
        "DISK_ONLY_2": Storage(False, True, False, 2),
        "DISK_ONLY_3": Storage(False, True, False, 3),
    }
)
