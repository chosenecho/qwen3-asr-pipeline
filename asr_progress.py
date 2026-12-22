"""Rich terminal display with append-only output for redirected runs."""

import time
from datetime import timedelta

from rich.console import Console
from rich.progress import BarColumn, Progress, TaskProgressColumn, TextColumn

STAGES = {
    "queued": "排队",
    "decoding": "解码",
    "processing": "转录",
    "cancelling": "取消中",
}


def duration(seconds):
    return str(timedelta(seconds=round(seconds)))


class Display:
    def __init__(self, count):
        self.console = Console()
        self.live = self.console.is_terminal and not self.console.is_dumb_terminal
        self.bars = Progress(
            TextColumn("{task.description}", markup=False),
            BarColumn(bar_width=None),
            TaskProgressColumn(),
            TextColumn("{task.fields[note]}", markup=False),
            console=self.console,
            disable=not self.live,
            auto_refresh=False,
        )
        self.total = count
        self.batch = self.bars.add_task("批次", total=count, note=f"0/{count}")
        self.file = self.bars.add_task("文件", total=1, note="准备中")
        self.audio = 0
        self.resumed = False
        self.finished = 0
        self.started = time.monotonic()

    def begin(self, name):
        self.name = name
        self.previous = None
        self.last = 0
        self.baseline = 0
        self.seconds = 0
        self.bars.reset(self.file, description=name, note="准备中")
        self.bars.refresh()

    def ready(self, seconds, resume):
        self.resumed |= resume
        self.seconds = seconds or 0
        self.baseline = None if resume else 0
        self.since = time.monotonic()
        self.bars.update(self.file, note="恢复" if resume else "上传", refresh=True)

    def retry(self, delay, attempt):
        self.console.print(f"连接暂不可用，{delay:g} 秒后第 {attempt} 次重试")

    def update(self, stage, fraction):
        now = time.monotonic()
        if self.baseline is None or fraction < self.last:
            self.baseline, self.since = fraction, now
        elapsed = now - self.since
        delta = fraction - self.baseline
        note = STAGES[stage]
        if elapsed > 0 and delta > 0 and self.seconds:
            speed = self.seconds * delta / elapsed
            eta = elapsed * (1 - fraction) / delta
            note += f"  {speed:.1f}×  文件剩余约 {duration(eta)}"
        self.bars.update(self.file, completed=fraction, note=note, refresh=True)
        if not self.live and (stage, fraction) != getattr(self, "previous", None):
            self.console.print(f"{self.name} {fraction:.0%} {note}", markup=False)
        self.previous = stage, fraction
        self.last = fraction

    def end(self, success):
        if success:
            self.audio += self.seconds
        self.finished += 1
        self.bars.update(
            self.file,
            completed=1 if success else self.last,
            note="完成" if success else "未完成",
        )
        elapsed = time.monotonic() - self.started
        remaining = elapsed * (self.total - self.finished) / self.finished
        note = f"{self.finished}/{self.total}  批次剩余约 {duration(remaining)}"
        self.bars.update(self.batch, completed=self.finished, note=note, refresh=True)
        if not self.live:
            self.console.print(
                f"{self.name} {'完成' if success else '未完成'}  {note}", markup=False
            )

    def summary(self):
        elapsed = time.monotonic() - self.started
        rate = (
            f"，平均 {self.audio / elapsed:.1f}×"
            if self.audio and elapsed and not self.resumed
            else ""
        )
        print(f"本次完成音频 {duration(self.audio)}，耗时 {duration(elapsed)}{rate}")
