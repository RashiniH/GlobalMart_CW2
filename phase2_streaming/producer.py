"""Phase 2.1 - asynchronous Event Hubs producer (Track EVEN: Warehouse IoT).

WHAT THIS SCRIPT EMITS
    It REPLAYS rows of the Kaggle file data/raw/warehouse_iot_dataset.csv, in native
    Timestamp order, as streaming events. These are replayed, source-derived events -
    NOT live IoT telemetry. Every event carries data_origin so this is visible downstream.

EVENT CONTRACT (7 required fields + 4 provenance labels)
    event_id         deterministic: evt-<row number in the raw file>
    product_id       Product_ID
    category         Warehouse_ID (operational grouping, not a merchandise category)
    event_type       alert | rfid_scan | pick | pack   (rule below)
    metric_value     stock-risk ratio = 1 - Current_Stock_Level / Stock_Capacity,
                     clipped to [0, 1]; Stock_Capacity <= 0 is treated as 1.0 (no usable
                     capacity = maximum risk)
    latency_ms       Transport_Delay_sec * 1000
    event_timestamp  CURRENT UTC time at emission (the replay time used by Stream Analytics)
    data_origin      label: replayed_from_kaggle_warehouse_iot
    source_timestamp the ORIGINAL native Timestamp, preserved unchanged
    replay_start_utc when this replay run started (documents the timestamp adjustment)
    replay_mode      chronological | stress (see REPLAY MODES)

EVENT TYPE RULE (documented, deterministic from --seed)
    risk ratio > 0.75  -> alert
    otherwise          -> seeded weighted choice: rfid_scan 50%, pick 30%, pack 20%

REPLAY MODES
    chronological (default)  rows in native Timestamp order, as the dataset records them
    stress                   TEST SCENARIO ONLY: the same native rows ordered by risk ratio,
                             highest first, to exercise the Phase 2.3 alert path. Labelled
                             replay_mode=stress on every event; not a chronological replay.

ROBUSTNESS
    * 5-20 events/sec (coursework limit), paced with asyncio, no drift build-up
    * events are sent in small batches (default every 1.0 s)
    * failed sends: exponential backoff, up to MAX_RETRIES, then dead-lettered to
      failed_events.jsonl so nothing is silently lost
    * graceful shutdown on Ctrl+C / SIGTERM: stop emitting, flush pending events, close client
    * credentials come from environment variables only (never hard-coded)

USAGE
    python phase2_streaming/producer.py --dry-run --max-events 60 --rate 20
    python phase2_streaming/producer.py --dry-run --chaos 0.3          # shows retries
    python phase2_streaming/producer.py --dry-run --mode stress --max-events 600 --rate 20
    python phase2_streaming/producer.py --rate 10                      # real Event Hubs
"""
import argparse
import asyncio
import csv
import json
import logging
import os
import random
import signal
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from azure.eventhub import EventData
from azure.eventhub.aio import EventHubProducerClient
from azure.eventhub.exceptions import EventHubError

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:  # python-dotenv is optional
    pass

REPO = Path(__file__).resolve().parents[1]
RAW = REPO / "data" / "raw" / "warehouse_iot_dataset.csv"
DEAD_LETTER = Path(__file__).resolve().parent / "failed_events.jsonl"

ALERT_RISK = 0.75
EVENT_WEIGHTS = (("rfid_scan", 0.5), ("pick", 0.3), ("pack", 0.2))
ORIGIN = "replayed_from_kaggle_warehouse_iot"
MAX_RETRIES = 5

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)-7s %(message)s", datefmt="%H:%M:%S")
logging.getLogger("azure").setLevel(logging.WARNING)
log = logging.getLogger("producer")


def utc_iso(dt):
    return dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def risk_ratio(stock, capacity):
    """Stock-risk ratio in [0, 1]; zero or negative capacity counts as maximum risk."""
    if capacity <= 0:
        return 1.0
    return min(1.0, max(0.0, 1.0 - stock / capacity))


def pick_event_type(risk, rng):
    if risk > ALERT_RISK:
        return "alert"
    names, weights = zip(*EVENT_WEIGHTS)
    return rng.choices(names, weights=weights)[0]


def load_rows(mode="chronological"):
    """Raw rows. chronological: native Timestamp order (ties keep file order).
    stress: the same rows ordered by risk ratio, highest first (test scenario only)."""
    with open(RAW, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    for i, row in enumerate(rows, start=1):
        row["_row"] = i
    if mode == "stress":
        rows.sort(key=lambda r: (-risk_ratio(float(r["Current_Stock_Level"]),
                                             float(r["Stock_Capacity"])), r["_row"]))
    else:
        rows.sort(key=lambda r: (r["Timestamp"], r["_row"]))
    return rows


def build_event(row, rng, replay_start, mode):
    risk = risk_ratio(float(row["Current_Stock_Level"]), float(row["Stock_Capacity"]))
    return {
        "event_id": f"evt-{row['_row']:06d}",
        "product_id": row["Product_ID"].strip(),
        "category": row["Warehouse_ID"].strip(),
        "event_type": pick_event_type(risk, rng),
        "metric_value": round(risk, 4),
        "latency_ms": int(round(float(row["Transport_Delay_sec"]) * 1000)),
        "event_timestamp": utc_iso(datetime.now(timezone.utc)),
        "data_origin": ORIGIN,
        "source_timestamp": row["Timestamp"],
        "replay_start_utc": replay_start,
        "replay_mode": mode,
    }


async def flush(producer, pending, args, chaos_rng, stats):
    """Send pending events as one batch with retry/backoff; dead-letter on final failure."""
    if not pending:
        return
    n = len(pending)
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            if args.chaos and chaos_rng.random() < args.chaos:
                raise ConnectionError("simulated transient network failure")
            if producer is not None:
                batch = await producer.create_batch()
                for ev in pending:          # <= 20 events/sec, far below the batch size limit
                    batch.add(EventData(json.dumps(ev)))
                await producer.send_batch(batch)
            stats["sent"] += n
            return
        except (EventHubError, ConnectionError, OSError, asyncio.TimeoutError) as exc:
            stats["retries"] += 1
            wait = min(10.0, 0.5 * 2 ** attempt)
            log.warning("send of %d events failed (attempt %d/%d): %s - retry in %.1fs",
                        n, attempt, MAX_RETRIES, exc, wait)
            await asyncio.sleep(wait)
    stats["failed"] += n
    log.error("giving up on %d events after %d attempts; dead-lettering to %s",
              n, MAX_RETRIES, DEAD_LETTER.name)
    with open(DEAD_LETTER, "a", encoding="utf-8") as f:
        for ev in pending:
            f.write(json.dumps(ev) + "\n")


async def sleep_or_stop(stop, seconds):
    """Sleep, but wake immediately when a shutdown is requested."""
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except asyncio.TimeoutError:
        pass


def install_signal_handlers(stop):
    loop = asyncio.get_running_loop()

    def request_stop(*_):
        loop.call_soon_threadsafe(stop.set)

    for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
        sig = getattr(signal, name, None)
        if sig is None:
            continue
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError, ValueError):   # Windows
            signal.signal(sig, request_stop)


async def run(args):
    rng = random.Random(args.seed)
    chaos_rng = random.Random(args.seed + 1)
    rows = load_rows(args.mode)
    if args.max_events:
        rows = rows[: args.max_events]
    replay_start = utc_iso(datetime.now(timezone.utc))
    stats = {"sent": 0, "failed": 0, "retries": 0, "emitted": 0, "high_risk": 0,
             "types": Counter(), "categories": Counter(), "windows": {}}

    producer = None
    if not args.dry_run:
        conn = os.environ.get("EVENTHUB_CONNECTION_STRING")
        if not conn:
            raise SystemExit("Set EVENTHUB_CONNECTION_STRING (and EVENTHUB_NAME) in the "
                             "environment or .env, or use --dry-run.")
        producer = EventHubProducerClient.from_connection_string(
            conn, eventhub_name=os.environ.get("EVENTHUB_NAME"))

    stop = asyncio.Event()
    install_signal_handlers(stop)

    mode = "DRY-RUN (no Azure calls)" if args.dry_run else "LIVE to Event Hubs"
    log.info("Starting %s | %d source rows | %.0f events/sec | seed %d | replay_start %s",
             mode, len(rows), args.rate, args.seed, replay_start)
    log.info("Origin label: %s (replayed, source-derived; not live IoT telemetry)", ORIGIN)
    log.info("Replay mode: %s", args.mode)

    interval = 1.0 / args.rate
    pending = []
    t0 = time.monotonic()
    next_due = t0
    last_flush = t0
    last_report = t0
    try:
        for row in rows:
            if stop.is_set():
                log.info("Shutdown requested - stopping emission")
                break
            event = build_event(row, rng, replay_start, args.mode)
            pending.append(event)
            stats["emitted"] += 1
            stats["types"][event["event_type"]] += 1
            stats["categories"][event["category"]] += 1
            if event["metric_value"] > ALERT_RISK:
                stats["high_risk"] += 1
            # preview of the Stream Analytics 10 s tumbling windows (per warehouse)
            epoch = datetime.fromisoformat(
                event["event_timestamp"].replace("Z", "+00:00")).timestamp()
            wkey = (int(epoch // 10), event["category"])
            wsum, wcount = stats["windows"].get(wkey, (0.0, 0))
            stats["windows"][wkey] = (wsum + event["metric_value"], wcount + 1)
            if args.show and stats["emitted"] <= args.show:
                log.info("sample event: %s", json.dumps(event))

            now = time.monotonic()
            if now - last_flush >= args.flush_seconds:
                await flush(producer, pending, args, chaos_rng, stats)
                pending = []
                last_flush = time.monotonic()
            if now - last_report >= 5:
                elapsed = now - t0
                log.info("emitted %d | sent %d | retries %d | failed %d | %.1f events/sec",
                         stats["emitted"], stats["sent"], stats["retries"],
                         stats["failed"], stats["emitted"] / elapsed)
                last_report = now

            next_due += interval
            delay = next_due - time.monotonic()
            if delay < -1.0:                 # fell behind (slow send): do not burst
                next_due = time.monotonic()
                delay = 0
            await sleep_or_stop(stop, max(0.0, delay))
    finally:
        if pending:
            log.info("Flushing %d pending events before exit", len(pending))
            await flush(producer, pending, args, chaos_rng, stats)
        if producer is not None:
            await producer.close()
        elapsed = max(time.monotonic() - t0, 1e-9)
        log.info("---- SUMMARY ----")
        log.info("emitted=%d sent=%d failed=%d retries=%d elapsed=%.1fs rate=%.1f events/sec",
                 stats["emitted"], stats["sent"], stats["failed"], stats["retries"],
                 elapsed, stats["emitted"] / elapsed)
        log.info("event types: %s", dict(stats["types"]))
        log.info("per category (warehouse): %s", dict(stats["categories"]))
        if stats["emitted"]:
            log.info("share of events with metric_value > %.2f: %.1f%%", ALERT_RISK,
                     100.0 * stats["high_risk"] / stats["emitted"])
            over = [k for k, (ws, wc) in stats["windows"].items() if ws / wc > ALERT_RISK]
            log.info("window preview (10 s tumbling, per warehouse): %d windows, "
                     "%d with AvgMetricValue > %.2f (first/last windows may be partial)",
                     len(stats["windows"]), len(over), ALERT_RISK)
        log.info("Graceful shutdown complete")


def rate_type(value):
    rate = float(value)
    if not 5 <= rate <= 20:
        raise argparse.ArgumentTypeError("rate must be between 5 and 20 events/sec")
    return rate


def parse_args():
    p = argparse.ArgumentParser(description="Replay warehouse IoT rows to Azure Event Hubs")
    p.add_argument("--rate", type=rate_type, default=10, help="events/sec (5-20)")
    p.add_argument("--dry-run", action="store_true", help="do not call Azure")
    p.add_argument("--max-events", type=int, default=0, help="stop after N events (0 = all)")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--flush-seconds", type=float, default=1.0)
    p.add_argument("--chaos", type=float, default=0.0,
                   help="probability of a simulated send failure (to demonstrate retries)")
    p.add_argument("--show", type=int, default=3, help="log the first N events in full")
    p.add_argument("--mode", choices=("chronological", "stress"), default="chronological",
                   help="chronological = native Timestamp order; stress = highest risk first "
                        "(test scenario for the alert path)")
    return p.parse_args()


if __name__ == "__main__":
    try:
        asyncio.run(run(parse_args()))
    except KeyboardInterrupt:
        pass
