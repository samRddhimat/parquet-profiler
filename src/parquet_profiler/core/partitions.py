"""Partition view: rows, size and file count per partition, from footers and the file listing only.

A partition is a ``key=value`` folder combination (``year=2026/month=12``), a
Delta Lake or Iceberg partition, or for a plain folder simply the sub-folder a
file sits in. Each partition is flagged when it holds small files (lots of
tiny files slow every reader down: "the small-file problem"), oversized files
(one task has to read it alone), empty files, or far more rows than a typical
partition (skew).
"""

from __future__ import annotations

import statistics
from dataclasses import dataclass, field

MB = 1024 * 1024
DEFAULT_SMALL_MB = 32
DEFAULT_LARGE_MB = 1024
SKEW_FACTOR = 10  # a partition with 10x the median rows is flagged


@dataclass
class FileStat:
    path: str
    rows: int
    size: int  # bytes (from the listing, else the footer's compressed size)
    flag: str = ""


@dataclass
class PartitionStat:
    values: dict[str, str]
    files: list[FileStat] = field(default_factory=list)
    flags: list[str] = field(default_factory=list)

    @property
    def rows(self) -> int:
        return sum(f.rows for f in self.files)

    @property
    def size(self) -> int:
        return sum(f.size for f in self.files)

    @property
    def num_files(self) -> int:
        return len(self.files)

    @property
    def avg_file(self) -> float:
        return self.size / self.num_files if self.files else 0.0

    @property
    def smallest(self) -> int:
        return min((f.size for f in self.files), default=0)

    @property
    def largest(self) -> int:
        return max((f.size for f in self.files), default=0)

    def where(self, columns: set[str]) -> str | None:
        """SQL filter selecting this partition, when its keys are real columns of the table."""
        if not self.values or any(k not in columns for k in self.values):
            return None
        parts = []
        for k, v in self.values.items():
            col = '"' + k.replace('"', '""') + '"'
            parts.append(f"{col} IS NULL" if v == "null" else f"{col} = '{v.replace(chr(39), chr(39) * 2)}'")
        return " AND ".join(parts)


@dataclass
class PartitionReport:
    keys: list[str]
    partitions: list[PartitionStat]
    small_bytes: int
    large_bytes: int

    @property
    def files(self) -> list[FileStat]:
        return [f for p in self.partitions for f in p.files]

    def summary(self) -> str:
        files = self.files
        n = len(self.partitions)
        small = sum(1 for f in files if f.flag == "small")
        large = sum(1 for f in files if f.flag == "oversized")
        empty = sum(1 for f in files if f.flag == "empty")
        flagged = sum(1 for p in self.partitions if p.flags)
        text = f"{n:,} partition(s), {len(files):,} file(s)"
        bits = []
        if small:
            bits.append(f"{small:,} small file(s) under {self.small_bytes // MB} MB")
        if large:
            bits.append(f"{large:,} oversized file(s) over {self.large_bytes // MB} MB")
        if empty:
            bits.append(f"{empty:,} empty file(s)")
        if bits:
            text += ": " + ", ".join(bits)
        if flagged:
            text += f". {flagged:,} partition(s) flagged"
        if small >= 2 and small > len(files) / 2:
            text += ". Compacting would help (fewer, larger files: aim for 128 MB to 1 GB each)"
        return text + "."


def analyze(reader, small_mb: float = DEFAULT_SMALL_MB, large_mb: float = DEFAULT_LARGE_MB) -> PartitionReport:
    """Group the reader's files by partition and flag problems. Reads nothing new."""
    src = reader.source
    small, large = int(small_mb * MB), int(large_mb * MB)
    sizes = src.file_sizes or [None] * len(reader.parts)
    groups: dict[tuple, PartitionStat] = {}
    keys: list[str] = []
    for i, part in enumerate(reader.parts):
        labels = src.partition_labels(i) if src.is_dataset else {}
        for k in labels:
            if k not in keys:
                keys.append(k)
        key = tuple(sorted(labels.items()))
        md = part.metadata
        size = sizes[i]
        if size is None:
            size = sum(md.row_group(r).total_byte_size for r in range(md.num_row_groups))
        f = FileStat(part.path, part.live_rows, int(size))  # deleted rows of a table don't count
        if f.rows == 0:
            f.flag = "empty"
        elif f.size > large:
            f.flag = "oversized"
        elif f.size < small:
            f.flag = "small"
        groups.setdefault(key, PartitionStat(dict(labels))).files.append(f)
    parts = list(groups.values())
    median = statistics.median([p.rows for p in parts]) if parts else 0
    for p in parts:
        n_small = sum(1 for f in p.files if f.flag == "small")
        if n_small and p.num_files > 1:
            p.flags.append(f"{n_small} small files")
        elif n_small and len(parts) > 1 and p.num_files == 1 and p.size < small:
            p.flags.append("small file")
        n_large = sum(1 for f in p.files if f.flag == "oversized")
        if n_large:
            p.flags.append(f"{n_large} oversized")
        n_empty = sum(1 for f in p.files if f.flag == "empty")
        if n_empty:
            p.flags.append(f"{n_empty} empty")
        if len(parts) >= 3 and median and p.rows >= SKEW_FACTOR * median:
            p.flags.append(f"{p.rows / median:.0f}x median rows")
    parts.sort(key=lambda p: [(k, p.values.get(k, "")) for k in keys])
    for p in parts:
        p.values = {k: p.values.get(k, "") for k in keys}
    return PartitionReport(keys, parts, small, large)


def format_text(report: PartitionReport, only_flagged: bool = False) -> str:
    from .stats import human_bytes

    lines = [report.summary(), ""]
    head = report.keys + ["files", "rows", "size", "avg file", "flags"]
    data = []
    for p in report.partitions:
        if only_flagged and not p.flags:
            continue
        data.append([p.values.get(k, "") for k in report.keys] +
                    [f"{p.num_files:,}", f"{p.rows:,}", human_bytes(p.size), human_bytes(int(p.avg_file)),
                     "; ".join(p.flags)])
    widths = [max(len(h), *(len(r[i]) for r in data)) if data else len(h) for i, h in enumerate(head)]
    lines.append("  ".join(h.ljust(w) for h, w in zip(head, widths)).rstrip())
    lines += ["  ".join(c.ljust(w) for c, w in zip(r, widths)).rstrip() for r in data]
    return "\n".join(lines)
