"""Render all completed medians and all timeouts without extrapolation."""
import json
from pathlib import Path

root = Path(__file__).parent


def read(*names):
    versions = {"before": {}, "after": {}}
    for name in names:
        for line in (root/(name+".jsonl")).read_text(encoding="utf-8-sig").splitlines():
            record = json.loads(line)
            if "version" in record:
                target = versions[record["version"]]
            else:
                target[record["case"]] = record
    return versions["before"], versions["after"]


def value(d):
    if not d:
        return "—"
    if "median" in d:
        return f'{d["median"]*1000:.2f}'
    if "timeout_s" in d:
        return f'中止 {d["timeout_s"]*1000:.0f}'
    return f'超时完成 {d["over_budget_s"]*1000:.0f}'


def stats(d):
    c = d.get("counts", d.get("partial", {}))
    return "/".join(str(c.get(field, 0)) for field in ("bulk_rows", "SELECT", "stat"))


def table(title, *names):
    before, after = read(*names)
    lines = [
        "## "+title, "",
        " · ".join(f"[{n}]({n}.jsonl)" for n in names), "",
        "| 场景 | 原版 ms | 新版 ms | 倍率 | 原版 读行/查询/stat | 新版 读行/查询/stat |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for case in dict.fromkeys([*before, *after]):
        a, b = before.get(case, {}), after.get(case, {})
        ratio = f'{a["median"]/b["median"]:.2f}×' if a.get("median") and b.get("median") else "—"
        lines.append(f"| {case} | {value(a)} | {value(b)} | {ratio} | {stats(a) if a else '—'} | {stats(b) if b else '—'} |")
    return lines+[""]


lines = ["# 测量明细", "",
         "时间列为中位数。倍率等于原版中位数除以新版中位数，低于 1 表示本轮变慢。"
         "中止表示触及时间预算时提前退出，超时完成表示该次完成但没有采集完整样本。两者均不计算倍率。"
         "读行仅指 all_items 交给 Python 的记录数，不包含 SQL 内部索引读取。查询列为 SELECT 次数。"
         "stat 统计 Path.stat 调用。计数来自最后一轮或中止时的部分工作，范围和原始秒数见各表链接。", ""]
lines += table("主场景与校准", "base", "final")
lines += table("辅助场景首轮", "before-extra", "new-extra")
lines += table("单组单项校对", "focus")
lines += table("追加样本", "recheck")
lines += table("串行复核", "isolated")
(root/"measurements.md").write_text("\n".join(lines), encoding="utf-8")
