#!/usr/bin/env python3
"""
Pipeline Progress Visualizer
Real-time dashboard for the ecom lead pipeline.
"""

import csv
import re
import sys
import time
from collections import Counter
from pathlib import Path

from rich.console import Console
from rich.layout import Layout
from rich.live import Live
from rich.panel import Panel
from rich.progress import BarColumn, Progress, SpinnerColumn, TextColumn
from rich.table import Table
from rich.text import Text

BASE = Path(__file__).parent
CSV_PATH = BASE / "leads.csv"
STATE_PATH = BASE / "pipeline_state.txt"
LOG_PATH = BASE / "pipeline_run.log"

STATUS_COLORS = {
    "VALID": "green",
    "REVIEW_NO_EMAIL": "yellow",
    "REVIEW_WEAK_SIGNALS": "yellow",
    "SKIP": "dim",
}

TOTAL_QUERIES = 29   # Phase 1 queries (kept for legacy log parsing)
TOTAL_DIRS = 9       # Phase 2 directories (updated to match pipeline.py)


def read_csv_stats():
    if not CSV_PATH.exists():
        return Counter(), []
    status_counts = Counter()
    recent = []
    try:
        with open(CSV_PATH, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                s = row.get("status", "").strip()
                if s:
                    status_counts[s] += 1
                recent.append(row)
    except Exception:
        pass
    return status_counts, recent[-8:]  # last 8 rows


def read_state_count():
    if not STATE_PATH.exists():
        return 0
    try:
        lines = [l.strip() for l in STATE_PATH.read_text().splitlines() if l.strip()]
        return len(lines)
    except Exception:
        return 0


def read_log_tail(n=20):
    if not LOG_PATH.exists():
        return []
    try:
        lines = LOG_PATH.read_text(encoding="utf-8", errors="replace").splitlines()
        return lines[-n:]
    except Exception:
        return []


def read_log_for_parsing():
    """Read a large chunk of the log to reliably find the current query header."""
    if not LOG_PATH.exists():
        return []
    try:
        lines = LOG_PATH.read_text(encoding="utf-8", errors="replace").splitlines()
        return lines[-1000:]
    except Exception:
        return []


def parse_log_state(lines):
    """Extract current query/directory progress and active domain from log lines."""
    query_num = 0
    query_total = TOTAL_QUERIES
    query_text = ""
    dir_num = 0
    dir_total = TOTAL_DIRS
    dir_text = ""
    active_domain = ""
    phase = 1
    finished = False
    dirs_only = False

    last_crawl = ""
    last_result = ""

    for line in reversed(lines):
        if not query_num and re.search(r"\[Query (\d+)/\d+\]", line):
            m = re.search(r"\[Query (\d+)/(\d+)\]\s*(.*)", line)
            if m:
                query_num = int(m.group(1))
                query_total = int(m.group(2))
                query_text = m.group(3).strip()
        if not dir_num and re.search(r"\[Directory (\d+)/\d+\]", line):
            m = re.search(r"\[Directory (\d+)/(\d+)\]\s*(.*)", line)
            if m:
                dir_num = int(m.group(1))
                dir_total = int(m.group(2))
                dir_text = m.group(3).strip()
        if not last_crawl and "Crawling:" in line:
            m = re.search(r"Crawling:\s*(\S+)", line)
            if m:
                last_crawl = m.group(1)
        if not last_result and re.search(r"\[(VALID|SKIP|REVIEW[^\]]*)\]", line):
            m = re.search(r"\[[^\]]+\]\s*(\S+)", line)
            if m:
                last_result = m.group(1)
        if "Phase 2" in line:
            phase = 2
        if "Skipped (--directories-only)" in line:
            dirs_only = True
        if "DONE." in line or "Pipeline complete" in line:
            finished = True
            break
        if (query_num or dir_num) and last_crawl:
            break

    if last_crawl and last_crawl != last_result:
        active_domain = last_crawl

    return {
        "query_num": query_num, "query_total": query_total, "query_text": query_text,
        "dir_num": dir_num, "dir_total": dir_total, "dir_text": dir_text,
        "active_domain": active_domain, "phase": phase,
        "finished": finished, "dirs_only": dirs_only,
    }


def build_dashboard():
    status_counts, recent_rows = read_csv_stats()
    seen_count = read_state_count()
    log_lines = read_log_tail(15)                        # for display only
    parse_lines = read_log_for_parsing()                 # for state extraction
    state = parse_log_state(parse_lines)
    query_num  = state["query_num"]
    query_total = state["query_total"]
    query_text = state["query_text"]
    dir_num    = state["dir_num"]
    dir_total  = state["dir_total"]
    dir_text   = state["dir_text"]
    active_domain = state["active_domain"]
    phase      = state["phase"]
    finished   = state["finished"]
    dirs_only  = state["dirs_only"]

    total_leads = sum(status_counts.values())

    # ── Header ───────────────────────────────────────────────────────────────
    if finished:
        header_text = Text("PIPELINE COMPLETE", style="bold green", justify="center")
    else:
        header_text = Text("ECOM LEAD PIPELINE  —  LIVE", style="bold cyan", justify="center")

    # ── Stats table ──────────────────────────────────────────────────────────
    stats = Table.grid(padding=(0, 3))
    stats.add_column(justify="right", style="dim")
    stats.add_column(justify="left", style="bold")

    stats.add_row("Domains seen", str(seen_count))
    stats.add_row("Total leads", str(total_leads))
    stats.add_row("", "")
    for s, color in STATUS_COLORS.items():
        count = status_counts.get(s, 0)
        bar = "█" * min(count // 10, 15)
        stats.add_row(
            s,
            Text(f"{count:>4}  {bar}", style=color),
        )

    stats_panel = Panel(stats, title="[bold]Stats[/bold]", border_style="blue")

    # ── Progress bar ─────────────────────────────────────────────────────────
    prog_text = Text()
    if finished:
        prog_text = Text("All done.", style="green")
    elif phase == 2 and dir_num:
        pct = dir_num / max(dir_total, 1)
        filled = int(pct * 20)
        bar = "█" * filled + "░" * (20 - filled)
        prog_text.append(f"Phase 2  Directory {dir_num}/{dir_total}\n")
        prog_text.append(f"[{bar}]", style="cyan")
        prog_text.append(f"  {pct*100:.0f}%")
        if dir_text:
            prog_text.append(f"\n  {dir_text}", style="dim")
        if active_domain:
            prog_text.append(f"\n  Crawling: ", style="dim")
            prog_text.append(active_domain, style="yellow")
    elif not dirs_only and query_num:
        pct = query_num / max(query_total, 1)
        filled = int(pct * 20)
        bar = "█" * filled + "░" * (20 - filled)
        prog_text.append(f"Phase 1  Query {query_num}/{query_total}\n")
        prog_text.append(f"[{bar}]", style="cyan")
        prog_text.append(f"  {pct*100:.0f}%")
        if query_text:
            prog_text.append(f"\n  {query_text}", style="dim")
        if active_domain:
            prog_text.append(f"\n  Crawling: ", style="dim")
            prog_text.append(active_domain, style="yellow")
    else:
        prog_text = Text("Waiting for pipeline to start...", style="dim")

    prog_panel = Panel(prog_text, title="[bold]Progress[/bold]", border_style="cyan")

    # ── Recent leads ─────────────────────────────────────────────────────────
    recent_table = Table(
        show_header=True,
        header_style="bold",
        box=None,
        padding=(0, 1),
        expand=True,
    )
    recent_table.add_column("Domain", style="white", no_wrap=True, max_width=22)
    recent_table.add_column("Status", no_wrap=True, max_width=16)
    recent_table.add_column("Email", no_wrap=True, max_width=24)
    recent_table.add_column("ec", justify="right", max_width=4)
    recent_table.add_column("rs", justify="right", max_width=4)

    for row in reversed(recent_rows):
        s = row.get("status", "")
        color = STATUS_COLORS.get(s, "white")
        recent_table.add_row(
            row.get("domain", ""),
            Text(s, style=color),
            row.get("email", "") or Text("—", style="dim"),
            row.get("ecom_score", ""),
            row.get("serbia_score", ""),
        )

    recent_panel = Panel(recent_table, title="[bold]Recent Leads[/bold]", border_style="magenta")

    # ── Log tail ─────────────────────────────────────────────────────────────
    log_text = Text()
    # Filter out noisy response: lines, only keep meaningful events
    keywords = ("Crawling", "Found", "Query", "Phase", "Pipeline", "State loaded",
                "VALID", "SKIP", "REVIEW", "ERROR", "WARNING")
    important = [l for l in log_lines if any(k in l for k in keywords)][-10:]
    for line in important:
        # Strip timestamp prefix for compactness: "15:13:22 | INFO     |   text" → "15:13:22  text"
        m = re.match(r"(\d{2}:\d{2}:\d{2}) \| \w+\s+\|\s*(.*)", line)
        display = f"{m.group(1)}  {m.group(2)}" if m else line
        display = display[:88]  # hard truncate so lines never wrap
        if "ERROR" in line:
            log_text.append(display + "\n", style="red")
        elif "WARNING" in line:
            log_text.append(display + "\n", style="yellow")
        elif "VALID" in line:
            log_text.append(display + "\n", style="green")
        elif "SKIP" in line or "REVIEW" in line:
            log_text.append(display + "\n", style="dim")
        else:
            log_text.append(display + "\n", style="dim white")

    log_panel = Panel(log_text, title="[bold]Log[/bold]", border_style="dim")

    # ── Compose layout ───────────────────────────────────────────────────────
    layout = Layout()
    layout.split_column(
        Layout(Panel(header_text, border_style="bold"), size=3),
        Layout(stats_panel, size=12),
        Layout(prog_panel, size=8),
        Layout(recent_panel, size=13),
        Layout(log_panel),
    )

    return layout, finished


def main():
    console = Console()
    refresh = 2  # seconds

    with Live(console=console, refresh_per_second=1, screen=True) as live:
        while True:
            try:
                layout, finished = build_dashboard()
                live.update(layout)
                if finished:
                    time.sleep(refresh)
                    # Render once more then exit
                    live.update(layout)
                    break
                time.sleep(refresh)
            except KeyboardInterrupt:
                break


if __name__ == "__main__":
    main()
