#!/usr/bin/env python3

import argparse
import shutil
import signal
import sys
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path


VIDEO_SUFFIXES = {".mp4", ".ts", ".flv", ".mkv"}


def log(message: str) -> None:
    print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {message}", flush=True)


@dataclass(order=True)
class VideoCandidate:
    sort_time: float
    path: Path
    source_label: str


class DiskCleanupService:
    def __init__(self, watch_dir: Path, min_free_gb: float, poll_interval: int) -> None:
        self.watch_dir = watch_dir.resolve()
        self.min_free_gb = min_free_gb
        self.poll_interval = poll_interval
        self.stop_requested = False

    def validate(self) -> None:
        if not self.watch_dir.exists():
            raise FileNotFoundError(f"watch dir does not exist: {self.watch_dir}")
        if not self.watch_dir.is_dir():
            raise NotADirectoryError(f"watch dir is not a directory: {self.watch_dir}")
        if self.min_free_gb <= 0:
            raise ValueError("min-free-gb must be greater than 0")
        if self.poll_interval <= 0:
            raise ValueError("poll-interval must be greater than 0")

    def stop(self, _signum: int | None = None, _frame=None) -> None:
        self.stop_requested = True

    def get_free_gb(self) -> float:
        _total, _used, free = shutil.disk_usage(self.watch_dir)
        return free / (1024 ** 3)

    def get_sort_time(self, file_path: Path) -> tuple[float, str]:
        stat = file_path.stat()
        birth_time = getattr(stat, "st_birthtime", None)
        if birth_time is not None:
            return birth_time, "birthtime"
        return stat.st_mtime, "mtime"

    def iter_video_files(self):
        for file_path in self.watch_dir.rglob("*"):
            if not file_path.is_file():
                continue
            if file_path.suffix.lower() not in VIDEO_SUFFIXES:
                continue
            yield file_path

    def find_oldest_video(self) -> VideoCandidate | None:
        candidates = []
        for file_path in self.iter_video_files():
            sort_time, source_label = self.get_sort_time(file_path)
            candidates.append(VideoCandidate(sort_time=sort_time, path=file_path, source_label=source_label))
        return min(candidates, default=None)

    def cleanup_once(self) -> None:
        free_gb = self.get_free_gb()
        if free_gb >= self.min_free_gb:
            log(f"free space is sufficient: {free_gb:.2f} GB")
            return

        log(f"free space below threshold: {free_gb:.2f} GB < {self.min_free_gb:.2f} GB")
        candidate = self.find_oldest_video()
        if candidate is None:
            log("no video files found under watch dir, nothing to delete")
            return

        try:
            size_bytes = candidate.path.stat().st_size
            candidate.path.unlink()
            freed_gb = size_bytes / (1024 ** 3)
            log(
                f"deleted oldest video ({candidate.source_label}): {candidate.path} | "
                f"size={freed_gb:.2f} GB"
            )
        except FileNotFoundError:
            log(f"skip missing file during cleanup: {candidate.path}")
        except OSError as exc:
            log(f"failed to delete {candidate.path}: {exc}")

    def run(self) -> int:
        self.validate()
        log(
            f"watching free space on: {self.watch_dir} | min free: {self.min_free_gb:.2f} GB | "
            f"interval: {self.poll_interval}s"
        )
        try:
            while not self.stop_requested:
                self.cleanup_once()
                if self.stop_requested:
                    break
                time.sleep(self.poll_interval)
        except KeyboardInterrupt:
            log("received Ctrl+C, stopping disk cleanup service...")
        return 0


def build_parser() -> argparse.ArgumentParser:
    repo_root = Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(
        description="Delete the oldest video file when free disk space drops below the threshold."
    )
    parser.add_argument(
        "--watch-dir",
        default=str(repo_root / "downloads"),
        help="directory whose underlying filesystem free space will be checked (default: %(default)s)",
    )
    parser.add_argument(
        "--min-free-gb",
        type=float,
        default=2.0,
        help="minimum free space threshold in GB (default: %(default)s)",
    )
    parser.add_argument(
        "--poll-interval",
        type=int,
        default=60,
        help="check interval in seconds (default: %(default)s)",
    )
    return parser


def main() -> int:
    args = build_parser().parse_args()
    service = DiskCleanupService(
        watch_dir=Path(args.watch_dir),
        min_free_gb=args.min_free_gb,
        poll_interval=args.poll_interval,
    )
    signal.signal(signal.SIGINT, service.stop)
    try:
        return service.run()
    except (FileNotFoundError, NotADirectoryError, ValueError) as exc:
        log(str(exc))
        return 1


if __name__ == "__main__":
    sys.exit(main())
