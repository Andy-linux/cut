#!/usr/bin/env python3
"""Lightweight monitor for post_crop_pipeline process and logs."""

from __future__ import annotations

import argparse
import json
import os
import shlex
import signal
import subprocess
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Deque, Dict, List, Optional, Tuple

from dotenv import load_dotenv


ENV_PATH_CANDIDATES = (
    Path(__file__).resolve().parent / ".env",
    Path(__file__).resolve().parent.parent / "env" / ".env",
    Path(__file__).resolve().parent.parent / ".env",
)


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def load_env_file() -> Optional[Path]:
    """Load .env with the same search order as pipeline."""
    for env_path in ENV_PATH_CANDIDATES:
        if env_path.exists():
            load_dotenv(dotenv_path=env_path, override=False)
            return env_path
    load_dotenv(override=False)
    return None


def get_env_str(name: str, default: str) -> str:
    """Read env var, treating blank as unset."""
    value = os.getenv(name)
    if value is None:
        return default
    stripped = value.strip()
    return stripped or default


def read_first_line(path: Path) -> Optional[str]:
    try:
        with path.open("r", encoding="utf-8") as fp:
            return fp.readline().strip()
    except OSError:
        return None


def parse_system_cpu_ticks() -> Optional[int]:
    line = read_first_line(Path("/proc/stat"))
    if not line or not line.startswith("cpu "):
        return None
    parts = line.split()
    if len(parts) < 2:
        return None
    total = 0
    for token in parts[1:]:
        try:
            total += int(token)
        except ValueError:
            return None
    return total


def parse_disk_bytes() -> Tuple[int, int]:
    read_bytes = 0
    write_bytes = 0
    path = Path("/proc/diskstats")
    try:
        with path.open("r", encoding="utf-8") as fp:
            for line in fp:
                parts = line.split()
                if len(parts) < 14:
                    continue
                name = parts[2]
                if name.startswith(("loop", "ram", "fd", "sr", "dm-")):
                    continue
                try:
                    sectors_read = int(parts[5])
                    sectors_written = int(parts[9])
                except ValueError:
                    continue
                read_bytes += sectors_read * 512
                write_bytes += sectors_written * 512
    except OSError:
        return 0, 0
    return read_bytes, write_bytes


def parse_net_bytes() -> Tuple[int, int]:
    rx_bytes = 0
    tx_bytes = 0
    path = Path("/proc/net/dev")
    try:
        with path.open("r", encoding="utf-8") as fp:
            for line in fp:
                if ":" not in line:
                    continue
                iface, data = line.split(":", 1)
                iface_name = iface.strip()
                if iface_name == "lo":
                    continue
                cols = data.split()
                if len(cols) < 16:
                    continue
                try:
                    rx_bytes += int(cols[0])
                    tx_bytes += int(cols[8])
                except ValueError:
                    continue
    except OSError:
        return 0, 0
    return rx_bytes, tx_bytes


def parse_pid_stat(pid: int) -> Optional[Dict[str, int]]:
    stat_path = Path(f"/proc/{pid}/stat")
    try:
        text = stat_path.read_text(encoding="utf-8")
    except OSError:
        return None
    rpar = text.rfind(")")
    if rpar < 0 or rpar + 2 >= len(text):
        return None
    rest = text[rpar + 2 :].split()
    if len(rest) < 22:
        return None
    try:
        utime = int(rest[11])
        stime = int(rest[12])
        num_threads = int(rest[17])
        vsize = int(rest[20])
        rss_pages = int(rest[21])
    except ValueError:
        return None
    page_size = os.sysconf("SC_PAGE_SIZE")
    return {
        "proc_ticks": utime + stime,
        "threads": num_threads,
        "vms_bytes": vsize,
        "rss_bytes": rss_pages * page_size,
    }


def parse_pid_open_fds(pid: int) -> Optional[int]:
    fd_path = Path(f"/proc/{pid}/fd")
    try:
        return len(list(fd_path.iterdir()))
    except OSError:
        return None


def parse_pid_io_bytes(pid: int) -> Dict[str, Optional[int]]:
    io_path = Path(f"/proc/{pid}/io")
    result: Dict[str, Optional[int]] = {"read_bytes": None, "write_bytes": None}
    try:
        with io_path.open("r", encoding="utf-8") as fp:
            for line in fp:
                if ":" not in line:
                    continue
                key, value = line.split(":", 1)
                key = key.strip()
                if key not in result:
                    continue
                try:
                    result[key] = int(value.strip())
                except ValueError:
                    continue
    except OSError:
        pass
    return result


@dataclass
class HostSnapshot:
    time_ts: float
    cpu_ticks: Optional[int]
    disk_read_bytes: int
    disk_write_bytes: int
    net_rx_bytes: int
    net_tx_bytes: int


@dataclass
class ProcSnapshot:
    time_ts: float
    proc_ticks: Optional[int]
    rss_bytes: Optional[int]
    vms_bytes: Optional[int]
    threads: Optional[int]
    open_fds: Optional[int]
    io_read_bytes: Optional[int]
    io_write_bytes: Optional[int]


class LogTracker:
    def __init__(self, label: str, file_path: str):
        self.label = label
        self.path = Path(file_path)
        self.offset = 0
        self.line_count = 0
        self.inode: Optional[int] = None
        self.recent: Deque[Tuple[float, int]] = deque()
        self.json_counters: Dict[str, int] = {}
        self._initialize_count()

    def _initialize_count(self) -> None:
        if not self.path.exists():
            return
        try:
            stat = self.path.stat()
            self.inode = stat.st_ino
            with self.path.open("rb") as fp:
                for line in fp:
                    if line.strip():
                        self.line_count += 1
            self.offset = stat.st_size
        except OSError:
            self.offset = 0
            self.line_count = 0

    def _parse_json_line(self, text: str) -> None:
        try:
            payload = json.loads(text)
        except json.JSONDecodeError:
            return

        if self.label == "crop":
            reason = str(payload.get("reason", ""))
            if "跳过" in reason:
                self.json_counters["skip"] = self.json_counters.get("skip", 0) + 1
            if bool(payload.get("applied", False)):
                self.json_counters["crop_applied"] = (
                    self.json_counters.get("crop_applied", 0) + 1
                )
            else:
                self.json_counters["crop_not_applied"] = (
                    self.json_counters.get("crop_not_applied", 0) + 1
                )
        elif self.label == "failed":
            stage = str(payload.get("stage", "unknown")).strip() or "unknown"
            key = f"stage_{stage}"
            self.json_counters[key] = self.json_counters.get(key, 0) + 1

    def poll(self, now_ts: float) -> Dict[str, Any]:
        if not self.path.exists():
            self.recent.append((now_ts, 0))
            self._trim_recent(now_ts)
            return self._snapshot(now_ts, 0)

        try:
            stat = self.path.stat()
        except OSError:
            self.recent.append((now_ts, 0))
            self._trim_recent(now_ts)
            return self._snapshot(now_ts, 0)

        if self.inode is not None and stat.st_ino != self.inode:
            self.offset = 0
            self.line_count = 0
            self.json_counters.clear()
        if stat.st_size < self.offset:
            self.offset = 0
            self.line_count = 0
            self.json_counters.clear()

        new_lines = 0
        try:
            with self.path.open("rb") as fp:
                fp.seek(self.offset)
                data = fp.read()
                self.offset = fp.tell()
        except OSError:
            data = b""

        if data:
            text = data.decode("utf-8", errors="replace")
            for line in text.splitlines():
                stripped = line.strip()
                if not stripped:
                    continue
                self.line_count += 1
                new_lines += 1
                self._parse_json_line(stripped)

        self.inode = stat.st_ino
        self.recent.append((now_ts, new_lines))
        self._trim_recent(now_ts)
        return self._snapshot(now_ts, new_lines)

    def _trim_recent(self, now_ts: float) -> None:
        while self.recent and now_ts - self.recent[0][0] > 60.0:
            self.recent.popleft()

    def _snapshot(self, now_ts: float, new_lines: int) -> Dict[str, Any]:
        window_seconds = 60.0
        recent_total = sum(item[1] for item in self.recent)
        if self.recent:
            span = max(1.0, min(window_seconds, now_ts - self.recent[0][0]))
        else:
            span = 1.0
        lines_per_minute = recent_total / span * 60.0
        return {
            "path": str(self.path),
            "exists": self.path.exists(),
            "lines_total": self.line_count,
            "lines_new": new_lines,
            "lines_per_minute": lines_per_minute,
            "json_counters": dict(self.json_counters),
        }


def parse_args() -> argparse.Namespace:
    loaded_env_path = load_env_file()

    parser = argparse.ArgumentParser(
        description="Monitor post_crop_pipeline process resource usage and chain logs.",
    )
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--pid", type=int, help="Monitor an existing process id.")
    target.add_argument(
        "--command",
        type=str,
        help="Launch a command and monitor it, example: 'python post_crop_pipeline.py --dry-run'.",
    )

    parser.add_argument("--shell", action="store_true", help="Run --command via shell.")
    parser.add_argument(
        "--interval", type=float, default=2.0, help="Polling interval seconds."
    )
    parser.add_argument(
        "--jsonl-output",
        default=get_env_str(
            "POST_CROP_MONITOR_OUTPUT", "monitor_post_crop_metrics.jsonl"
        ),
        help="JSONL output file for collected metrics.",
    )
    parser.add_argument(
        "--summary-every",
        type=int,
        default=5,
        help="Print console summary every N polls.",
    )
    parser.add_argument(
        "--success-log",
        default=get_env_str("POST_CROP_SUCCESS_LOG", "post_crop_success.jsonl"),
        help="Success JSONL log path.",
    )
    parser.add_argument(
        "--failed-log",
        default=get_env_str("POST_CROP_FAILED_LOG", "post_crop_failed.jsonl"),
        help="Failed JSONL log path.",
    )
    parser.add_argument(
        "--crop-log",
        default=get_env_str("POST_CROP_CROP_LOG", "post_crop_croplog.jsonl"),
        help="Crop JSONL log path.",
    )
    parser.add_argument(
        "--state-log",
        default=get_env_str("POST_CROP_STATE_FILE", "post_crop_uploaded_state.jsonl"),
        help="Uploaded state JSONL path.",
    )
    args = parser.parse_args()

    if args.interval <= 0:
        parser.error("--interval must be > 0")
    if args.summary_every <= 0:
        parser.error("--summary-every must be > 0")

    setattr(args, "_loaded_env_path", str(loaded_env_path) if loaded_env_path else "")
    return args


def build_host_snapshot(now_ts: float) -> HostSnapshot:
    cpu_ticks = parse_system_cpu_ticks()
    disk_read_bytes, disk_write_bytes = parse_disk_bytes()
    net_rx_bytes, net_tx_bytes = parse_net_bytes()
    return HostSnapshot(
        time_ts=now_ts,
        cpu_ticks=cpu_ticks,
        disk_read_bytes=disk_read_bytes,
        disk_write_bytes=disk_write_bytes,
        net_rx_bytes=net_rx_bytes,
        net_tx_bytes=net_tx_bytes,
    )


def build_proc_snapshot(pid: int, now_ts: float) -> ProcSnapshot:
    pstat = parse_pid_stat(pid)
    io_stat = parse_pid_io_bytes(pid)
    return ProcSnapshot(
        time_ts=now_ts,
        proc_ticks=None if pstat is None else pstat.get("proc_ticks"),
        rss_bytes=None if pstat is None else pstat.get("rss_bytes"),
        vms_bytes=None if pstat is None else pstat.get("vms_bytes"),
        threads=None if pstat is None else pstat.get("threads"),
        open_fds=parse_pid_open_fds(pid),
        io_read_bytes=io_stat.get("read_bytes"),
        io_write_bytes=io_stat.get("write_bytes"),
    )


def delta_rate(curr: Optional[int], prev: Optional[int], dt: float) -> Optional[float]:
    if curr is None or prev is None or dt <= 0:
        return None
    delta = curr - prev
    if delta < 0:
        return None
    return delta / dt


def bytes_to_mb(value: Optional[int]) -> Optional[float]:
    if value is None:
        return None
    return value / (1024.0 * 1024.0)


def format_num(value: Optional[float], suffix: str = "") -> str:
    if value is None:
        return "na"
    return f"{value:.2f}{suffix}"


def main() -> None:
    args = parse_args()

    loaded_env_path = str(getattr(args, "_loaded_env_path", "")).strip()
    if loaded_env_path:
        print(f"loaded env: {loaded_env_path}")

    child: Optional[subprocess.Popen[bytes]] = None
    monitored_pid: int
    known_exit_code: Optional[int] = None

    if args.command:
        if args.shell:
            child = subprocess.Popen(args.command, shell=True)
        else:
            child = subprocess.Popen(shlex.split(args.command))
        monitored_pid = child.pid
        print(f"started pid={monitored_pid} command={args.command}")
    else:
        monitored_pid = int(args.pid)
        if not Path(f"/proc/{monitored_pid}").exists():
            raise SystemExit(f"pid {monitored_pid} does not exist")

    trackers = {
        "success": LogTracker("success", args.success_log),
        "failed": LogTracker("failed", args.failed_log),
        "crop": LogTracker("crop", args.crop_log),
        "state": LogTracker("state", args.state_log),
    }

    output_path = Path(args.jsonl_output)
    if output_path.parent and not output_path.parent.exists():
        output_path.parent.mkdir(parents=True, exist_ok=True)

    stop_flag = {"stop": False}

    def on_signal(signum: int, _frame: Any) -> None:
        stop_flag["stop"] = True
        print(f"signal {signum} received, stopping monitor...")

    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)

    clock_ticks = os.sysconf(os.sysconf_names["SC_CLK_TCK"])
    ncpu = max(1, os.cpu_count() or 1)
    prev_host: Optional[HostSnapshot] = None
    prev_proc: Optional[ProcSnapshot] = None
    poll_count = 0
    start_ts = time.time()

    final_record: Optional[Dict[str, Any]] = None

    with output_path.open("a", encoding="utf-8") as out_fp:
        while not stop_flag["stop"]:
            poll_count += 1
            now_ts = time.time()
            alive = Path(f"/proc/{monitored_pid}").exists()

            if child is not None:
                exit_code = child.poll()
                if exit_code is not None:
                    known_exit_code = int(exit_code)
            else:
                exit_code = known_exit_code

            host = build_host_snapshot(now_ts)
            proc = (
                build_proc_snapshot(monitored_pid, now_ts)
                if alive
                else ProcSnapshot(
                    time_ts=now_ts,
                    proc_ticks=None,
                    rss_bytes=None,
                    vms_bytes=None,
                    threads=None,
                    open_fds=None,
                    io_read_bytes=None,
                    io_write_bytes=None,
                )
            )

            dt = (
                0.0 if prev_host is None else max(0.0, host.time_ts - prev_host.time_ts)
            )
            cpu_pct = None
            if (
                prev_proc is not None
                and proc.proc_ticks is not None
                and prev_proc.proc_ticks is not None
                and dt > 0
            ):
                proc_sec = (proc.proc_ticks - prev_proc.proc_ticks) / max(
                    float(clock_ticks), 1.0
                )
                if proc_sec >= 0:
                    cpu_pct = proc_sec / dt * 100.0

            host_disk_read_bps = None
            host_disk_write_bps = None
            host_net_rx_bps = None
            host_net_tx_bps = None
            proc_read_bps = None
            proc_write_bps = None
            if prev_host is not None and dt > 0:
                host_disk_read_bps = delta_rate(
                    host.disk_read_bytes, prev_host.disk_read_bytes, dt
                )
                host_disk_write_bps = delta_rate(
                    host.disk_write_bytes, prev_host.disk_write_bytes, dt
                )
                host_net_rx_bps = delta_rate(
                    host.net_rx_bytes, prev_host.net_rx_bytes, dt
                )
                host_net_tx_bps = delta_rate(
                    host.net_tx_bytes, prev_host.net_tx_bytes, dt
                )
            if prev_proc is not None and dt > 0:
                proc_read_bps = delta_rate(
                    proc.io_read_bytes, prev_proc.io_read_bytes, dt
                )
                proc_write_bps = delta_rate(
                    proc.io_write_bytes, prev_proc.io_write_bytes, dt
                )

            try:
                load1, load5, load15 = os.getloadavg()
            except OSError:
                load1, load5, load15 = (None, None, None)

            log_metrics = {
                name: tracker.poll(now_ts) for name, tracker in trackers.items()
            }
            success_total = int(log_metrics["success"]["lines_total"])
            failed_total = int(log_metrics["failed"]["lines_total"])
            skip_total = int(log_metrics["crop"]["json_counters"].get("skip", 0))
            denominator = success_total + failed_total + skip_total

            if denominator > 0:
                success_ratio = success_total / denominator
                failed_ratio = failed_total / denominator
                skip_ratio = skip_total / denominator
            else:
                success_ratio = None
                failed_ratio = None
                skip_ratio = None

            record: Dict[str, Any] = {
                "time": now_iso(),
                "pid": monitored_pid,
                "alive": alive,
                "exit_code": exit_code,
                "poll_interval_sec": args.interval,
                "proc_cpu_percent": cpu_pct,
                "proc_cpu_percent_of_host": None if cpu_pct is None else cpu_pct / ncpu,
                "proc_rss_mb": bytes_to_mb(proc.rss_bytes),
                "proc_vms_mb": bytes_to_mb(proc.vms_bytes),
                "proc_threads": proc.threads,
                "proc_open_fds": proc.open_fds,
                "proc_io_read_bps": proc_read_bps,
                "proc_io_write_bps": proc_write_bps,
                "host_loadavg_1m": load1,
                "host_loadavg_5m": load5,
                "host_loadavg_15m": load15,
                "host_disk_read_bps": host_disk_read_bps,
                "host_disk_write_bps": host_disk_write_bps,
                "host_net_rx_bps": host_net_rx_bps,
                "host_net_tx_bps": host_net_tx_bps,
                "logs": log_metrics,
                "pipeline": {
                    "success_total": success_total,
                    "failed_total": failed_total,
                    "skip_total": skip_total,
                    "success_ratio": success_ratio,
                    "failed_ratio": failed_ratio,
                    "skip_ratio": skip_ratio,
                },
            }

            out_fp.write(json.dumps(record, ensure_ascii=False) + "\n")
            out_fp.flush()
            final_record = record

            if poll_count % args.summary_every == 0:
                summary = (
                    f"[{record['time']}] pid={monitored_pid} alive={alive} exit={exit_code} "
                    f"cpu={format_num(cpu_pct, '%')} rss={format_num(record['proc_rss_mb'], 'MB')} "
                    f"thr={proc.threads if proc.threads is not None else 'na'} "
                    f"fds={proc.open_fds if proc.open_fds is not None else 'na'} "
                    f"diskR={format_num(None if host_disk_read_bps is None else host_disk_read_bps / 1048576.0, 'MB/s')} "
                    f"diskW={format_num(None if host_disk_write_bps is None else host_disk_write_bps / 1048576.0, 'MB/s')} "
                    f"netRx={format_num(None if host_net_rx_bps is None else host_net_rx_bps / 1048576.0, 'MB/s')} "
                    f"netTx={format_num(None if host_net_tx_bps is None else host_net_tx_bps / 1048576.0, 'MB/s')} "
                    f"ok={success_total} fail={failed_total} skip={skip_total}"
                )
                print(summary)

            prev_host = host
            prev_proc = proc

            if not alive and exit_code is not None:
                break

            time.sleep(args.interval)

    elapsed = time.time() - start_ts
    print(
        f"monitor finished after {elapsed:.1f}s, polls={poll_count}, output={output_path}"
    )
    if final_record is not None:
        pipeline = final_record["pipeline"]
        print(
            "final pipeline counts: "
            f"ok={pipeline['success_total']} fail={pipeline['failed_total']} skip={pipeline['skip_total']} "
            f"exit={final_record['exit_code']}"
        )


if __name__ == "__main__":
    main()
