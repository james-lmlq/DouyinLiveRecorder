#!/usr/bin/env python3

import argparse
import queue
import shutil
import signal
import subprocess
import sys
import threading
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path


def log(message: str) -> None:
    print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {message}", flush=True)


@dataclass
class FileState:
    size: int
    stable_count: int
    last_mtime: float


class Mp4ToMp3Watcher:
    def __init__(
        self,
        watch_dir: Path,
        mp3_dir: Path,
        poll_interval: int,
        stable_polls: int,
        ffmpeg_bin: str,
        bitrate: str,
        backfill: bool,
    ) -> None:
        self.watch_dir = watch_dir.resolve()
        self.mp3_dir = mp3_dir.resolve()
        self.poll_interval = poll_interval
        self.stable_polls = stable_polls
        self.ffmpeg_bin = ffmpeg_bin
        self.bitrate = bitrate
        self.backfill = backfill
        self.stop_event = threading.Event()
        self.job_queue: queue.Queue[Path] = queue.Queue()
        self.observed: dict[Path, FileState] = {}
        self.queued: set[Path] = set()
        self.lock = threading.Lock()
        self.worker = threading.Thread(target=self.worker_loop, name="mp4-to-mp3-worker", daemon=True)

    def validate(self) -> None:
        if not self.watch_dir.exists():
            raise FileNotFoundError(f"watch dir does not exist: {self.watch_dir}")
        if not self.watch_dir.is_dir():
            raise NotADirectoryError(f"watch dir is not a directory: {self.watch_dir}")
        if self.watch_dir == self.mp3_dir or self.watch_dir in self.mp3_dir.parents:
            raise ValueError("mp3-dir must not be the same as watch-dir or nested inside watch-dir")
        if self.poll_interval <= 0:
            raise ValueError("poll-interval must be greater than 0")
        if self.stable_polls <= 0:
            raise ValueError("stable-polls must be greater than 0")
        ffmpeg_path = shutil.which(self.ffmpeg_bin)
        if ffmpeg_path is None:
            raise FileNotFoundError(f"ffmpeg not found: {self.ffmpeg_bin}")
        self.ffmpeg_bin = ffmpeg_path
        self.mp3_dir.mkdir(parents=True, exist_ok=True)

    def run(self) -> int:
        self.validate()
        self.worker.start()

        if self.backfill:
            self.backfill_existing_files()

        log(f"watching mp4 files under: {self.watch_dir}")
        log(f"mp3 output dir: {self.mp3_dir}")
        log(
            f"poll interval: {self.poll_interval}s | stable polls: {self.stable_polls} | "
            f"bitrate: {self.bitrate}"
        )

        try:
            while not self.stop_event.is_set():
                self.scan_once()
                self.stop_event.wait(self.poll_interval)
        except KeyboardInterrupt:
            log("received Ctrl+C, stopping watcher...")
        finally:
            self.stop_event.set()
            self.worker.join()
        return 0

    def stop(self, _signum: int | None = None, _frame=None) -> None:
        self.stop_event.set()

    def iter_mp4_files(self):
        for file_path in sorted(self.watch_dir.rglob("*.mp4")):
            if file_path.is_file():
                yield file_path

    def target_path_for(self, source_path: Path) -> Path:
        relative_path = source_path.relative_to(self.watch_dir)
        return (self.mp3_dir / relative_path).with_suffix(".mp3")

    def temp_path_for(self, target_path: Path) -> Path:
        return target_path.with_suffix(target_path.suffix + ".tmp")

    def is_target_ready(self, target_path: Path) -> bool:
        return target_path.exists() and target_path.stat().st_size > 0

    def enqueue_for_conversion(self, source_path: Path, reason: str) -> None:
        with self.lock:
            if source_path in self.queued:
                return
            self.queued.add(source_path)
        self.job_queue.put(source_path)
        log(f"queued for conversion ({reason}): {source_path}")

    def backfill_existing_files(self) -> None:
        pending = 0
        for source_path in self.iter_mp4_files():
            target_path = self.target_path_for(source_path)
            if self.is_target_ready(target_path):
                continue
            pending += 1
            self.enqueue_for_conversion(source_path, "backfill")
        if pending == 0:
            log("backfill scan finished: no pending mp4 files")
        else:
            log(f"backfill scan finished: queued {pending} mp4 file(s)")

    def scan_once(self) -> None:
        now = time.time()
        current_files = set()

        for source_path in self.iter_mp4_files():
            current_files.add(source_path)
            target_path = self.target_path_for(source_path)
            if self.is_target_ready(target_path):
                self.observed.pop(source_path, None)
                continue

            try:
                stat = source_path.stat()
            except FileNotFoundError:
                self.observed.pop(source_path, None)
                continue

            previous = self.observed.get(source_path)
            if previous and stat.st_size == previous.size:
                stable_count = previous.stable_count + 1
            else:
                stable_count = 1

            self.observed[source_path] = FileState(
                size=stat.st_size,
                stable_count=stable_count,
                last_mtime=stat.st_mtime,
            )

            if stable_count < self.stable_polls:
                continue
            if now - stat.st_mtime < self.poll_interval:
                continue

            self.enqueue_for_conversion(source_path, "stable file")

        missing_files = set(self.observed) - current_files
        for source_path in missing_files:
            self.observed.pop(source_path, None)

    def worker_loop(self) -> None:
        while not self.stop_event.is_set() or not self.job_queue.empty():
            try:
                source_path = self.job_queue.get(timeout=0.5)
            except queue.Empty:
                continue

            try:
                self.convert_file(source_path)
            finally:
                with self.lock:
                    self.queued.discard(source_path)
                self.job_queue.task_done()

    def convert_file(self, source_path: Path) -> None:
        if not source_path.exists():
            log(f"skip missing file: {source_path}")
            return

        target_path = self.target_path_for(source_path)
        temp_path = self.temp_path_for(target_path)

        if self.is_target_ready(target_path):
            log(f"skip existing mp3: {target_path}")
            return

        target_path.parent.mkdir(parents=True, exist_ok=True)

        if temp_path.exists():
            try:
                temp_path.unlink()
                log(f"removed stale temp file: {temp_path}")
            except OSError as exc:
                log(f"failed to remove stale temp file {temp_path}: {exc}")
                return

        command = [
            self.ffmpeg_bin,
            "-y",
            "-i",
            str(source_path),
            "-vn",
            "-c:a",
            "libmp3lame",
            "-b:a",
            self.bitrate,
            str(temp_path),
        ]

        log(f"start converting: {source_path} -> {target_path}")
        result = subprocess.run(command, capture_output=True, text=True)
        if result.returncode != 0:
            if temp_path.exists():
                temp_path.unlink(missing_ok=True)
            error_message = result.stderr.strip() or result.stdout.strip() or "unknown ffmpeg error"
            log(f"convert failed: {source_path} | {error_message}")
            return

        if not temp_path.exists() or temp_path.stat().st_size == 0:
            temp_path.unlink(missing_ok=True)
            log(f"convert failed: empty temp file for {source_path}")
            return

        temp_path.replace(target_path)
        log(f"convert success: {target_path}")


def build_parser() -> argparse.ArgumentParser:
    repo_root = Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(
        description="Watch mp4 recordings and export mirrored mp3 files into a separate directory."
    )
    parser.add_argument(
        "--watch-dir",
        default=str(repo_root / "downloads"),
        help="root directory to recursively watch for mp4 files (default: %(default)s)",
    )
    parser.add_argument(
        "--mp3-dir",
        default=str(repo_root / "downloads_mp3"),
        help="root directory to store mirrored mp3 files (default: %(default)s)",
    )
    parser.add_argument(
        "--poll-interval",
        type=int,
        default=5,
        help="poll interval in seconds (default: %(default)s)",
    )
    parser.add_argument(
        "--stable-polls",
        type=int,
        default=2,
        help="number of consecutive stable polls before conversion (default: %(default)s)",
    )
    parser.add_argument(
        "--ffmpeg-bin",
        default="ffmpeg",
        help="ffmpeg executable path or name (default: %(default)s)",
    )
    parser.add_argument(
        "--bitrate",
        default="320k",
        help="target mp3 bitrate passed to ffmpeg (default: %(default)s)",
    )
    parser.add_argument(
        "--backfill",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="scan existing mp4 files on startup before realtime watching (default: enabled)",
    )
    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    watcher = Mp4ToMp3Watcher(
        watch_dir=Path(args.watch_dir),
        mp3_dir=Path(args.mp3_dir),
        poll_interval=args.poll_interval,
        stable_polls=args.stable_polls,
        ffmpeg_bin=args.ffmpeg_bin,
        bitrate=args.bitrate,
        backfill=args.backfill,
    )
    signal.signal(signal.SIGINT, watcher.stop)
    try:
        return watcher.run()
    except (FileNotFoundError, NotADirectoryError, ValueError) as exc:
        log(str(exc))
        return 1


if __name__ == "__main__":
    sys.exit(main())
