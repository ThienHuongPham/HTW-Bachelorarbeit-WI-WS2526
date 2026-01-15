import csv
import json
import time
import threading
import psutil
from pathlib import Path

class MetricsSampler:
    def __init__(self, output_path: Path, interval: float = 1.0):
        self.output_path = output_path
        self.interval = interval
        self._stop = threading.Event()
        self._thread = None

    def start(self):
        self.output_path.mkdir(parents=True, exist_ok=True)
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._thread:
            self._thread.join()

    def _run(self):
        self.output_path.mkdir(parents=True, exist_ok=True)
        proc = psutil.Process()
        write_path = self.output_path / "metrics.csv"
        with write_path.open('w', newline='') as f:
            writer = csv.writer(f)
            writer.writerow(["ts", "cpu_percent", "mem_percent", "rss_bytes"])
            # Prime the CPU percent measurement
            psutil.cpu_percent(interval=None)
            while not self._stop.is_set():
                ts = time.time()
                cpu = proc.cpu_percent(interval=None)
                mem = psutil.virtual_memory().percent
                rss = proc.memory_info().rss
                writer.writerow([ts, cpu, mem, rss])
                f.flush()
                time.sleep(self.interval)

    def write_run_summary(self, summary: dict):
        write_path = self.output_path / "summary.json"
        write_path.parent.mkdir(parents=True, exist_ok=True)
        with open(write_path, "w") as f:
            json.dump(summary, f, indent=2)