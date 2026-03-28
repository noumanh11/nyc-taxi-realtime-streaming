"""
consumer.py - NYC Taxi Real-Time Analytics
=============================================
Runs two dashboards simultaneously from one process:

  * Rich  -> live terminal dashboard (updates every second)
  * Flask -> web dashboard at http://localhost:5050
            auto-refreshes every 3 seconds via /api/stats

Analytics:
  A1  Revenue per minute          (line chart)
  A2  Top 10 pickup locations     (bar chart)
  A3  Trip demand per minute      (bar chart)
  A4  Avg fare per hour           (line chart)
  A5  Airport vs non-airport      (donut chart)
  A6  Congestion by hour          (heatmap / bar)
  A7  Top routes                  (table)
  A8  Avg trip duration per zone  (table)

Install deps:
  pip install kafka-python flask rich
"""

import json
import time
import threading
import logging
from collections import defaultdict, Counter, deque
from datetime import datetime
from dataclasses import dataclass, field

from flask import Flask, jsonify, render_template
from kafka import KafkaConsumer
from rich.console import Console
from rich.live import Live
from rich.table import Table
from rich.layout import Layout
from rich.panel import Panel
from rich.text import Text
from rich import box

# CONFIG
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_NAME              = "taxi_trips"
GROUP_ID                = "taxi_analytics_group"
FLASK_PORT              = 5050
TERMINAL_REFRESH_HZ     = 1          # Rich refresh rate
AIRPORT_NAMES           = {1: "Newark", 132: "JFK", 138: "LaGuardia"}
LOG_FILE                = "analytics_output.log"

logging.basicConfig(
    level=logging.WARNING,           # suppress kafka noise in terminal
    handlers=[logging.FileHandler("consumer.log")],
)

_analytics_log = logging.getLogger("analytics_file")
_analytics_log.setLevel(logging.INFO)
_analytics_log.propagate = False
if not _analytics_log.handlers:
    _fh = logging.FileHandler(LOG_FILE)
    _fh.setFormatter(logging.Formatter("%(asctime)s [ANALYTICS] %(message)s"))
    _analytics_log.addHandler(_fh)

# SHARED STATE (thread-safe via lock)
@dataclass
class TaxiState:
    # A1 - revenue per minute  { "YYYY-MM-DD HH:MM": float }
    minute_revenue: defaultdict[str, float] = field(default_factory=lambda: defaultdict(float))

    # A2 - pickup counter  { location_id: int }
    pickup_counter: Counter[int] = field(default_factory=Counter)

    # A3 - trips per minute  { "YYYY-MM-DD HH:MM": int }
    minute_trips: defaultdict[str, int] = field(default_factory=lambda: defaultdict(int))

    # A4 - avg fare per hour  { hour: {"sum": float, "cnt": int} }
    hour_fare: defaultdict[int, dict] = field(default_factory=lambda: defaultdict(lambda: {"sum": 0.0, "cnt": 0}))

    # A5 - airport
    airport_revenue:     float = 0.0
    non_airport_revenue: float = 0.0

    # A6 - congestion: trips per hour  { hour: int }
    hour_trips: defaultdict[int, int] = field(default_factory=lambda: defaultdict(int))

    # A7 - top routes  { (pu, do): int }
    route_counter: Counter[tuple[int, int]] = field(default_factory=Counter)

    # A8 - trip duration per zone  { zone_id: {"sum": float, "cnt": int} }
    zone_duration: defaultdict[int, dict] = field(default_factory=lambda: defaultdict(lambda: {"sum": 0.0, "cnt": 0}))

    # Live Feed - last 15 trips
    recent_trips: deque = field(default_factory=lambda: deque(maxlen=15))

    # meta
    total_messages: int = 0
    start_time: float = field(default_factory=time.time)


state = TaxiState()
_lock = threading.Lock()


# MESSAGE PROCESSOR
def _parse_dt(s):
    if not s or s in ("None", "NaT", "nan"):
        return None
    try:
        return datetime.fromisoformat(str(s))
    except Exception:
        return None


def _minute_key(dt):
    return dt.strftime("%Y-%m-%d %H:%M")


def process(record: dict):
    pickup_dt  = _parse_dt(record.get("pickup_dt"))
    dropoff_dt = _parse_dt(record.get("dropoff_dt"))
    fare       = float(record.get("fare_amount",  0) or 0)
    total      = float(record.get("total_amount", 0) or 0)
    pu_id      = int(record.get("pu_location_id", 0) or 0)
    do_id      = int(record.get("do_location_id", 0) or 0)
    is_airport = bool(record.get("is_airport_trip", False))

    with _lock:
        state.total_messages += 1
        if state.total_messages % 500 == 0:
            elapsed = time.time() - state.start_time
            tput = state.total_messages / elapsed if elapsed > 0 else 0.0
            rev = state.airport_revenue + state.non_airport_revenue
            _analytics_log.info(
                "total_messages=%s throughput=%.1f msg/s total_revenue=%.2f",
                state.total_messages,
                tput,
                rev,
            )

        if pickup_dt:
            mk = _minute_key(pickup_dt)
            h  = pickup_dt.hour

            # A1
            state.minute_revenue[mk] += total
            # A3
            state.minute_trips[mk] += 1
            # A4
            if fare > 0:
                state.hour_fare[h]["sum"] += fare
                state.hour_fare[h]["cnt"] += 1
            # A6
            state.hour_trips[h] += 1

        # A2
        if pu_id:
            state.pickup_counter[pu_id] += 1

        # A5
        if is_airport:
            state.airport_revenue += float(total)
        else:
            state.non_airport_revenue += float(total)

        # A7
        if pu_id and do_id:
            state.route_counter[(pu_id, do_id)] += 1

        # A8
        if pickup_dt and dropoff_dt and pu_id:
            dur = (dropoff_dt - pickup_dt).total_seconds()
            if 0 < dur < 7200:
                state.zone_duration[pu_id]["sum"] += float(dur)
                state.zone_duration[pu_id]["cnt"] += 1

        # Ticker update
        if pu_id and do_id:
            state.recent_trips.append({
                "ts": (pickup_dt or datetime.now()).strftime("%H:%M:%S"),
                "pu": pu_id,
                "do": do_id,
                "fare": float(total)
            })


# FLASK WEB DASHBOARD (HTML only uses CDN assets; no local /static needed)
app = Flask(__name__, template_folder="templates", static_folder=None)

@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/health")
def api_health():
    return jsonify({"status": "ok", "service": "nyc-taxi-consumer"})


@app.route("/api/stats")
def api_stats():
    with _lock:
        msgs      = int(state.total_messages)
        elapsed   = float(time.time() - state.start_time)
        tput      = round(float(msgs / elapsed), 1) if elapsed > 0 else 0.0

        total_rev   = state.airport_revenue + state.non_airport_revenue
        airport_rev = state.airport_revenue
        non_ap_rev  = state.non_airport_revenue

        # avg fare per hour 0-23
        avg_fare_per_hour = []
        for h in range(24):
            d = state.hour_fare[h]
            val = float(d["sum"] / d["cnt"]) if d["cnt"] > 0 else 0.0
            avg_fare_per_hour.append(round(val, 2))

        # trips per hour 0-23
        hour_trips = [int(state.hour_trips[h]) for h in range(24)]

        # full pickup counter for map
        pickup_data = {int(k): int(v) for k, v in state.pickup_counter.items()}
        
        # top 10 pickups for tables
        top_pickups = [(int(k), int(v)) for k, v in state.pickup_counter.most_common(10)]

        # top 10 routes
        top_routes = [
            [int(k[0]), int(k[1]), int(v)]
            for k, v in state.route_counter.most_common(10)
        ]

        # top 10 zones by duration (by volume)
        dur_data = [
            (int(zone), float(d["sum"] / d["cnt"] / 60), int(d["cnt"]))
            for zone, d in state.zone_duration.items()
            if d["cnt"] > 0
        ]
        top_d_sorted = sorted(dur_data, key=lambda x: -x[2])[:10]
        top_durations = [(int(z), round(float(m), 2), int(c)) for z, m, c in top_d_sorted]

        # minute revenue / trips (keep all for sorting on client)
        minute_revenue = dict(state.minute_revenue)
        minute_trips   = dict(state.minute_trips)
        
        # Recent trips for ticker
        recent = list(state.recent_trips)

    return jsonify({
        "total_messages":    int(msgs),
        "throughput":        float(tput),
        "total_revenue":     round(float(total_rev), 2),
        "pickup_data":       pickup_data,
        "airport_revenue":   round(float(airport_rev), 2),
        "non_airport_revenue": round(float(non_ap_rev), 2),
        "avg_fare_per_hour": avg_fare_per_hour,
        "hour_trips":        hour_trips,
        "top_pickups":       top_pickups,
        "top_routes":        top_routes,
        "top_durations":     top_durations,
        "minute_revenue":    minute_revenue,
        "minute_trips":      minute_trips,
        "recent_trips":      recent
    })


# RICH TERMINAL DASHBOARD
console = Console()


def make_terminal_layout() -> Layout:
    """Build the Rich layout from current state snapshot."""
    with _lock:
        msgs    = state.total_messages
        elapsed = time.time() - state.start_time
        tput    = msgs / elapsed if elapsed > 0 else 0

        total_rev   = state.airport_revenue + state.non_airport_revenue
        airport_rev = state.airport_revenue
        airport_pct = (airport_rev / total_rev * 100) if total_rev > 0 else 0

        top_pickups  = state.pickup_counter.most_common(10)
        top_routes   = state.route_counter.most_common(10)

        minute_rev  = dict(state.minute_revenue)
        minute_trip = dict(state.minute_trips)

        avg_fare = {}
        for h in range(24):
            d = state.hour_fare[h]
            if d["cnt"] > 0:
                avg_fare[h] = d["sum"] / d["cnt"]

        hour_trips = {h: state.hour_trips[h] for h in range(24)}
        max_trips  = max(hour_trips.values(), default=1)

        dur_data = [
            (zone, d["sum"] / d["cnt"] / 60, d["cnt"])
            for zone, d in state.zone_duration.items()
            if d["cnt"] > 0
        ]
        top_durations = sorted(dur_data, key=lambda x: -x[2])[:8]

    now = datetime.now().strftime("%H:%M:%S")

    # Header panel
    header = Panel(
        Text.assemble(
            ("NYC TAXI [REAL-TIME STREAMING ANALYTICS] ", "bold cyan"),
            (f"| {now} | ", "dim"),
            (f"{msgs:,} msgs ", "bold white"),
            (f"| {tput:.0f} msg/s ", "green"),
            (f"| Revenue: ${total_rev:,.0f} ", "bold yellow"),
            (f"| Web: ", "dim"),
            (f"http://localhost:{FLASK_PORT}", "blue underline"),
        ),
        style="on #161b22",
        border_style="cyan",
        box=box.HORIZONTALS
    )

    # A1 Revenue per minute
    rev_table = Table(box=box.SIMPLE_HEAD, show_header=True, header_style="dim", expand=True)
    rev_table.add_column("Minute",  style="dim")
    rev_table.add_column("Revenue", style="green", justify="right")
    rev_table.add_column("Value Bar")
    if minute_rev:
        all_keys = sorted(list(minute_rev.keys()))
        recent_keys = all_keys[-8:]
        max_rev_val = max((minute_rev[k] for k in recent_keys), default=1.0)
        for k in recent_keys:
            v   = float(minute_rev[k])
            # Limit bar length and handle small values
            bar_len = min(15, int(v / max_rev_val * 15)) if max_rev_val > 0 and v > 0 else 0
            bar = "█" * bar_len
            rev_table.add_row(k[11:], f"${v:,.0f}", f"[green]{bar}[/]")

    rev_panel = Panel(rev_table, title="[bold green]REVENUE / MIN[/]",
                      border_style="green", padding=(0, 1))

    # A3 Trip demand per minute
    dem_table = Table(box=box.SIMPLE_HEAD, show_header=True, header_style="dim", expand=True)
    dem_table.add_column("Minute", style="dim")
    dem_table.add_column("Trips",  style="cyan", justify="right")
    dem_table.add_column("Value Bar")
    if minute_trip:
        all_keys = sorted(list(minute_trip.keys()))
        recent_keys = all_keys[-8:]
        max_d = max((minute_trip[k] for k in recent_keys), default=1.0)
        for k in recent_keys:
            v   = float(minute_trip[k])
            bar_len = min(15, int(v / max_d * 15)) if max_d > 0 and v > 0 else 0
            bar = "█" * bar_len
            dem_table.add_row(k[11:], f"{v:,}", f"[cyan]{bar}[/]")

    dem_panel = Panel(dem_table, title="[bold cyan]DEMAND / MIN[/]",
                      border_style="cyan", padding=(0, 1))

    # A2 Top 10 pickup zones
    pu_table = Table(box=box.SIMPLE_HEAD, show_header=True, header_style="dim", expand=True)
    pu_table.add_column("#",    style="dim",  width=3)
    pu_table.add_column("Zone", style="blue")
    pu_table.add_column("Trips", justify="right")
    pu_table.add_column("Bar")
    if top_pickups:
        max_p = float(top_pickups[0][1] or 1.0)
        for rank, (zone, cnt) in enumerate(top_pickups, 1):
            bar_len = min(12, int(cnt / max_p * 12)) if max_p > 0 else 0
            bar = "█" * bar_len
            pu_table.add_row(str(rank), str(zone), f"{cnt:,}", f"[blue]{bar}[/]")

    pu_panel = Panel(pu_table, title="[bold blue]TOP 10 PICKUP ZONES[/]",
                     border_style="blue", padding=(0, 1))

    # A6 Congestion by hour
    cong_table = Table(box=box.MINIMAL, show_header=True, header_style="dim", expand=True)
    cong_table.add_column("Hr",    style="dim", width=3)
    cong_table.add_column("Trips", justify="right")
    cong_table.add_column("Intensity")
    peak_hours = sorted(hour_trips, key=lambda h: -hour_trips[h])[:3]
    for h in range(24):
        cnt = int(hour_trips[h])
        bar_len = min(15, int(cnt / max_trips * 15)) if max_trips > 0 else 0
        color = "red" if h in peak_hours else "yellow" if cnt > max_trips * 0.6 else "dim white"
        marker = " <" if peak_hours and h == peak_hours[0] else ""
        cong_table.add_row(
            f"{h:02d}",
            f"{cnt:,}",
            f"[{color}]{'█' * bar_len}[/]{marker}"
        )

    cong_panel = Panel(cong_table, title="[bold yellow]CONGESTION BY HOUR[/]",
                       border_style="yellow", padding=(0, 1))

    # A5 Airport
    airport_panel = Panel(
        Text.assemble(
            ("\n  Total Rev   $ ", "dim"),
            (f"{total_rev:>12,.2f}\n", "bold white"),
            ("  Airport Rev $ ", "dim"),
            (f"{airport_rev:>12,.2f}\n", "bold yellow"),
            ("  Share %     ", "dim"),
            (f"  {airport_pct:>10.2f}%\n", "bold orange1"),
            (f"\n  {' | '.join(AIRPORT_NAMES.values())}\n", "dim"),
        ),
        title="[bold]AIRPORT SHARE[/]",
        border_style="orange1", padding=(0, 1)
    )

    # A7 Top routes
    route_table = Table(box=box.SIMPLE_HEAD, show_header=True, header_style="dim", expand=True)
    route_table.add_column("#",     style="dim", width=3)
    route_table.add_column("PU",    style="blue")
    route_table.add_column("DO",  style="green")
    route_table.add_column("Trips", justify="right")
    for rank, ((pu, do), cnt) in enumerate(top_routes, 1):
        route_table.add_row(str(rank), str(pu), str(do), f"{cnt:,}")

    route_panel = Panel(route_table, title="[bold]TOP ROUTES[/]",
                        border_style="magenta", padding=(0, 1))

    # A8 Duration
    dur_table = Table(box=box.SIMPLE_HEAD, show_header=True, header_style="dim", expand=True)
    dur_table.add_column("#",     style="dim", width=3)
    dur_table.add_column("Zone",  style="blue")
    dur_table.add_column("Avg",   style="cyan", justify="right")
    dur_table.add_column("Trips", justify="right")
    for rank, (zone, mins, cnt) in enumerate(top_durations, 1):
        dur_table.add_row(str(rank), str(int(zone)), f"{mins:.1f}m", f"{cnt:,}")

    dur_panel = Panel(dur_table, title="[bold]AVG TRIP DURATION[/]",
                      border_style="purple", padding=(0, 1))

    # A4 Avg fare per hour
    fare_table = Table(box=box.MINIMAL, show_header=True, header_style="dim", expand=True)
    fare_table.add_column("Hr",     style="dim", width=3)
    fare_table.add_column("Avg", style="magenta", justify="right")
    fare_table.add_column("Bar")
    if avg_fare:
        max_f = float(max(avg_fare.values(), default=1.0))
        for h in range(24):
            if h in avg_fare:
                v   = float(avg_fare[h])
                bar_len = min(12, int(v / max_f * 12)) if max_f > 0 else 0
                bar = "█" * bar_len
                fare_table.add_row(f"{h:02d}", f"${v:.1f}", f"[magenta]{bar}[/]")

    fare_panel = Panel(fare_table, title="[bold magenta]AVG FARE / HOUR[/]",
                       border_style="magenta", padding=(0, 1))

    # Assemble layout with flexible ratios
    layout = Layout()
    layout.split_column(
        Layout(header,   size=3, name="header"),
        Layout(name="main"),
    )
    layout["main"].split_row(
        Layout(name="left", ratio=3),
        Layout(name="right", ratio=2),
    )
    
    # Left column: High-density charts
    layout["left"].split_column(
        Layout(name="ltop", ratio=2),
        Layout(name="lmid", ratio=2),
        Layout(name="lbot", ratio=3),
    )
    layout["ltop"].split_row(Layout(rev_panel), Layout(dem_panel))
    layout["lmid"].split_row(Layout(pu_panel), Layout(route_panel))
    layout["lbot"].split_row(Layout(cong_panel), Layout(dur_panel))
    
    # Right column: Vertical fare and airport info
    layout["right"].split_column(
        Layout(fare_panel, ratio=2),
        Layout(airport_panel, ratio=1),
    )

    return layout


# KAFKA CONSUMER
def run_consumer():
    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        auto_commit_interval_ms=5000,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        max_poll_records=500,
        consumer_timeout_ms=1000,
    )

    with Live(make_terminal_layout(), refresh_per_second=TERMINAL_REFRESH_HZ,
              console=console, screen=True) as live:
        try:
            while True:
                records = consumer.poll(timeout_ms=500)
                for _, messages in records.items():
                    for message in messages:
                        try:
                            process(message.value)
                        except Exception:
                            pass
                live.update(make_terminal_layout())
        except KeyboardInterrupt:
            pass
        finally:
            consumer.close()


# ENTRY POINT
def main():
    # Flask in background daemon thread
    flask_thread = threading.Thread(
        target=lambda: app.run(host="0.0.0.0", port=FLASK_PORT, debug=False, use_reloader=False),
        daemon=True,
    )
    flask_thread.start()
    console.print(f"[bold green]✓[/] Web dashboard → [blue underline]http://localhost:{FLASK_PORT}[/]")
    console.print("[dim]Starting Kafka consumer... (Ctrl+C to stop)[/]\n")
    time.sleep(1)

    run_consumer()


if __name__ == "__main__":
    main()
