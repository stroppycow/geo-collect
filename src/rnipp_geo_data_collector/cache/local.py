"""Local filesystem cache destination."""

import logging
import shutil
from pathlib import Path

from .content import ContentSummary, RawFile

logger = logging.getLogger(__name__)


def copy_local_tree(source_dir: Path, target_dir: Path) -> ContentSummary:
    """Copy the whole ``source_dir`` tree into ``target_dir`` (created if
    needed) and summarize what was copied."""
    shutil.copytree(source_dir, target_dir, dirs_exist_ok=True)
    file_count = 0
    total_bytes = 0
    for child in source_dir.rglob("*"):
        if child.is_file():
            file_count += 1
            total_bytes += child.stat().st_size
    return ContentSummary(file_count=file_count, total_bytes=total_bytes)


class LocalDestination:
    """A cache destination on the local filesystem.

    The destination directory is emptied before the raw data is copied into
    it, so stale files from a previous cache never survive. The destination
    directory itself is kept (it may be a mount point); only its content is
    removed.
    """

    def __init__(self, path: Path):
        self.path = path

    def label(self) -> str:
        """Human-readable description of the destination."""
        return str(self.path)

    def content(self) -> ContentSummary | None:
        """Content of the destination.

        Returns ``None`` when there is nothing to remove (the path does not
        exist or is an empty directory); raises when the path exists but is
        not a directory.
        """
        if not self.path.exists():
            return None
        if not self.path.is_dir():
            raise RuntimeError(
                f"Cache destination {self.path} exists but is not a directory"
            )
        if not any(self.path.iterdir()):
            return None
        file_count = 0
        total_bytes = 0
        for child in self.path.rglob("*"):
            if child.is_file():
                file_count += 1
                total_bytes += child.stat().st_size
        return ContentSummary(file_count=file_count, total_bytes=total_bytes)

    def clear(self) -> None:
        """Remove every entry of the destination directory (created if needed)."""
        if not self.path.exists():
            self.path.mkdir(parents=True, exist_ok=True)
            return
        if not self.path.is_dir():
            raise RuntimeError(
                f"Cache destination {self.path} exists but is not a directory"
            )
        for child in self.path.iterdir():
            if child.is_dir() and not child.is_symlink():
                shutil.rmtree(child)
            else:
                child.unlink()

    def upload_files(self, files: list[RawFile]) -> ContentSummary:
        """Copy each raw file to its relative location below the
        destination (created if needed)."""
        total_bytes = 0
        for path, relative in files:
            target = self.path / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(path, target)
            total_bytes += path.stat().st_size
        return ContentSummary(file_count=len(files), total_bytes=total_bytes)
