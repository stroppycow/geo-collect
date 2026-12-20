"""Shared content descriptors for the cache destinations."""

from dataclasses import dataclass
from pathlib import Path

# A file to transfer to a cache destination: its local path and its path
# relative to the cache root (e.g. ``(".../01_processing/raw/communes.csv",
# "insee/communes.csv")``).
RawFile = tuple[Path, str]


@dataclass(frozen=True)
class ContentSummary:
    """Number of files and total size of the content of a destination."""

    file_count: int
    total_bytes: int


def format_size(total_bytes: int) -> str:
    """Format a byte count with a human-readable binary unit (KiB, MiB, ...)."""
    units = ("B", "KiB", "MiB", "GiB", "TiB", "PiB")
    size = float(total_bytes)
    index = 0
    while size >= 1024.0 and index < len(units) - 1:
        size /= 1024.0
        index += 1
    unit = units[index]
    if unit == "B":
        return f"{int(size)} {unit}"
    return f"{size:.1f} {unit}"
