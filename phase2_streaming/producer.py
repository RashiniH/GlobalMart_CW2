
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

# Import argparse to define and validate command-line options.
import argparse

# Import asyncio for asynchronous event sending, pacing and shutdown handling.
import asyncio

# Import csv to read the original warehouse IoT dataset.
import csv

# Import json to serialize events and write structured dead-letter records.
import json

# Import logging to report producer activity, errors and execution summaries.
import logging

# Import os to retrieve Event Hubs credentials and configuration from environment variables.
import os

# Import random to make event-type selection and simulated failures reproducible.
import random

# Import signal to handle operating-system shutdown requests.
import signal

# Import time for measuring elapsed time and controlling the event emission rate.
import time

# Import Counter to count event types and warehouse categories.
from collections import Counter

# Import datetime and timezone to generate UTC timestamps for emitted events.
from datetime import datetime, timezone

# Import Path to construct file paths relative to the project and script directories.
from pathlib import Path

# Import EventData to create messages for Azure Event Hubs.
from azure.eventhub import EventData

# Import the asynchronous Event Hubs producer client for non-blocking message delivery.
from azure.eventhub.aio import EventHubProducerClient

# Import EventHubError to handle errors raised during Event Hubs communication.
from azure.eventhub.exceptions import EventHubError

# Load environment variables from a .env file when python-dotenv is installed.
# This dependency is optional, so the script can still run without it.
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:  # python-dotenv is optional
    pass

# Identify the repository root and locate the original Kaggle dataset.
# Define the file used to store events that fail after all retry attempts.
REPO = Path(__file__).resolve().parents[1]
RAW = REPO / "data" / "raw" / "warehouse_iot_dataset.csv"
DEAD_LETTER = Path(__file__).resolve().parent / "failed_events.jsonl"

# Define the risk threshold used to classify high-risk events as alerts.
ALERT_RISK = 0.75

# Define the weighted probabilities for the non-alert event types.
EVENT_WEIGHTS = (("rfid_scan", 0.5), ("pick", 0.3), ("pack", 0.2))

# Label all events to make clear that they originate from a replay of the Kaggle dataset.
ORIGIN = "replayed_from_kaggle_warehouse_iot"

# Set the maximum number of attempts for sending a batch before dead-lettering it.
MAX_RETRIES = 5

# Configure the logging format and the minimum level of messages to display.
logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)-7s %(message)s", datefmt="%H:%M:%S")

# Reduce the amount of informational output from the Azure SDK.
logging.getLogger("azure").setLevel(logging.WARNING)

# Create a logger specifically for this producer script.
log = logging.getLogger("producer")


# Convert a datetime value into an ISO 8601 UTC timestamp.
# Millisecond precision is used, and Z indicates the UTC timezone.
def utc_iso(dt):
    return dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")


# ---------------- Risk calculation ----------------
# Calculate the stock-risk ratio from current stock and stock capacity.
def risk_ratio(stock, capacity):
    """Stock-risk ratio in [0, 1]; zero or negative capacity counts as maximum risk."""

    # Treat zero or negative capacity as maximum risk because no usable capacity remains.
    if capacity <= 0:
        return 1.0

    # Calculate the proportion of capacity that is no longer available as stock.
    # Restrict the result to the range from 0 to 1.
    return min(1.0, max(0.0, 1.0 - stock / capacity))


# ---------------- Event type selection ----------------
# Select an event type using the calculated risk and a seeded random generator.
def pick_event_type(risk, rng):

    # Classify high-risk records as alerts when the risk exceeds the configured threshold.
    if risk > ALERT_RISK:
        return "alert"

    # Separate the event names and their corresponding selection weights.
    names, weights = zip(*EVENT_WEIGHTS)

    # Select a non-alert event type using the configured weighted probabilities.
    return rng.choices(names, weights=weights)[0]


# ---------------- Dataset loading and replay ordering ----------------
# Load the original dataset and arrange its records according to the selected replay mode.
def load_rows(mode="chronological"):
    """Raw rows. chronological: native Timestamp order (ties keep file order).
    stress: the same rows ordered by risk ratio, highest first (test scenario only)."""

    # Read all source records from the original CSV file as dictionaries.
    with open(RAW, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))

    # Assign each row its original position in the source file.
    # This provides a stable reference and helps preserve ordering when values are tied.
    for i, row in enumerate(rows, start=1):
        row["_row"] = i

    # In stress mode, sort records by descending risk ratio.
    # The original row number is used as a secondary key to keep ties deterministic.
    if mode == "stress":
        rows.sort(key=lambda r: (-risk_ratio(float(r["Current_Stock_Level"]),
                                             float(r["Stock_Capacity"])), r["_row"]))

    # In chronological mode, sort records by their original dataset timestamp.
    # The original row number provides a stable ordering for records with matching timestamps.
    else:
        rows.sort(key=lambda r: (r["Timestamp"], r["_row"]))

    # Return the records in the selected replay order.
    return rows


# ---------------- Event construction ----------------
# Convert a source dataset row into the event structure used by the streaming pipeline.
def build_event(row, rng, replay_start, mode):

    # Calculate the stock-risk ratio using the source stock and capacity values.
    risk = risk_ratio(float(row["Current_Stock_Level"]), float(row["Stock_Capacity"]))

    # Build the event using source values, derived metrics and replay provenance details.
    return {
        # Create a deterministic event ID using the original CSV row number.
        "event_id": f"evt-{row['_row']:06d}",

        # Copy the product identifier from the source dataset.
        "product_id": row["Product_ID"].strip(),

        # Use the warehouse identifier as the operational category.
        "category": row["Warehouse_ID"].strip(),

        # Assign an alert or a weighted non-alert event type.
        "event_type": pick_event_type(risk, rng),

        # Store the calculated risk ratio rounded to four decimal places.
        "metric_value": round(risk, 4),

        # Convert the source transport delay from seconds into milliseconds.
        "latency_ms": int(round(float(row["Transport_Delay_sec"]) * 1000)),

        # Record the current UTC time when the replay event is generated.
        "event_timestamp": utc_iso(datetime.now(timezone.utc)),

        # Identify the event as replayed source data rather than live IoT telemetry.
        "data_origin": ORIGIN,

        # Preserve the original timestamp from the source dataset.
        "source_timestamp": row["Timestamp"],

        # Record the UTC start time of this replay execution.
        "replay_start_utc": replay_start,

        # Record whether the event belongs to chronological or stress replay mode.
        "replay_mode": mode,
    }


# ---------------- Batch sending and retry handling ----------------
# Send pending events to Event Hubs, retry temporary failures and save final failures.
async def flush(producer, pending, args, chaos_rng, stats):
    """Send pending events as one batch with retry/backoff; dead-letter on final failure."""

    # Skip batch processing when there are no events waiting to be sent.
    if not pending:
        return

    # Record the number of events in the current batch.
    n = len(pending)

    # Attempt to send the batch up to the configured maximum number of retries.
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            # Optionally simulate a temporary network failure for retry testing.
            if args.chaos and chaos_rng.random() < args.chaos:
                raise ConnectionError("simulated transient network failure")

            # Create and send an Event Hubs batch when a live producer is configured.
            # In dry-run mode, producer is None, so no Azure calls are made.
            if producer is not None:
                batch = await producer.create_batch()

                # Add each pending event to the batch as a JSON message.
                # The configured emission rate is within the coursework limit.
                for ev in pending:          # <= 20 events/sec, far below the batch size limit
                    batch.add(EventData(json.dumps(ev)))

                # Send the completed batch to Azure Event Hubs asynchronously.
                await producer.send_batch(batch)

            # Update the successful send count after the batch has been processed.
            stats["sent"] += n
            return

        # Handle temporary Event Hubs, connection, operating-system or timeout failures.
        except (EventHubError, ConnectionError, OSError, asyncio.TimeoutError) as exc:

            # Increase the retry counter and calculate an exponential backoff delay.
            stats["retries"] += 1
            wait = min(10.0, 0.5 * 2 ** attempt)

            # Log the failed attempt and the delay before the next retry.
            log.warning("send of %d events failed (attempt %d/%d): %s - retry in %.1fs",
                        n, attempt, MAX_RETRIES, exc, wait)

            # Pause asynchronously before attempting to send the batch again.
            await asyncio.sleep(wait)

    # Record the events as failed after all retry attempts have been exhausted.
    stats["failed"] += n

    # Log the final failure and identify the dead-letter file.
    log.error("giving up on %d events after %d attempts; dead-lettering to %s",
              n, MAX_RETRIES, DEAD_LETTER.name)

    # Append each failed event to the dead-letter JSONL file.
    # This preserves the failed messages for later inspection or recovery.
    with open(DEAD_LETTER, "a", encoding="utf-8") as f:
        for ev in pending:
            f.write(json.dumps(ev) + "\n")


# ---------------- Rate control and shutdown ----------------
# Wait for a specified duration but allow an immediate wake-up when shutdown is requested.
async def sleep_or_stop(stop, seconds):
    """Sleep, but wake immediately when a shutdown is requested."""
    try:
        # Wait for the shutdown event, with a timeout controlling the emission interval.
        await asyncio.wait_for(stop.wait(), timeout=seconds)

    # Continue normally when the waiting period ends without a shutdown request.
    except asyncio.TimeoutError:
        pass


# Register signal handlers so the producer can stop cleanly when interrupted.
def install_signal_handlers(stop):

    # Retrieve the active asyncio event loop.
    loop = asyncio.get_running_loop()

    # Define a callback that requests shutdown safely from a signal handler.
    def request_stop(*_):
        loop.call_soon_threadsafe(stop.set)

    # Register handlers for common interrupt and termination signals.
    for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
        sig = getattr(signal, name, None)

        # Skip signals that are not available on the current operating system.
        if sig is None:
            continue

        try:
            # Use the event loop's signal handling where the platform supports it.
            loop.add_signal_handler(sig, stop.set)

        # Use the standard signal handler as a fallback on platforms such as Windows.
        except (NotImplementedError, RuntimeError, ValueError):   # Windows
            signal.signal(sig, request_stop)


# ---------------- Main asynchronous producer ----------------
# Coordinate dataset replay, event creation, pacing, sending and final reporting.
async def run(args):

    # Create separate seeded random generators for event selection and simulated failures.
    # Using a seed makes the replay behaviour repeatable.
    rng = random.Random(args.seed)
    chaos_rng = random.Random(args.seed + 1)

    # Load the dataset using the selected chronological or stress replay mode.
    rows = load_rows(args.mode)

    # Restrict the number of source records when a maximum event count is specified.
    if args.max_events:
        rows = rows[: args.max_events]

    # Record the UTC start time for this replay run.
    replay_start = utc_iso(datetime.now(timezone.utc))

    # Initialise counters and collections used to track producer activity.
    # These include delivery results, event types, warehouse categories and window previews.
    stats = {"sent": 0, "failed": 0, "retries": 0, "emitted": 0, "high_risk": 0,
             "types": Counter(), "categories": Counter(), "windows": {}}

    # Keep the producer unset until a live Event Hubs connection is required.
    producer = None

    # Create an Azure Event Hubs producer only when dry-run mode is disabled.
    if not args.dry_run:

        # Retrieve the Event Hubs connection string from the environment.
        conn = os.environ.get("EVENTHUB_CONNECTION_STRING")

        # Stop execution when the required connection string has not been configured.
        if not conn:
            raise SystemExit("Set EVENTHUB_CONNECTION_STRING (and EVENTHUB_NAME) in the "
                             "environment or .env, or use --dry-run.")

        # Create the asynchronous producer client using the configured connection details.
        producer = EventHubProducerClient.from_connection_string(
            conn, eventhub_name=os.environ.get("EVENTHUB_NAME"))

    # Create an asyncio event to coordinate graceful shutdown.
    stop = asyncio.Event()

    # Install the operating-system signal handlers for shutdown requests.
    install_signal_handlers(stop)

    # Identify whether the current execution is a dry run or a live Event Hubs run.
    mode = "DRY-RUN (no Azure calls)" if args.dry_run else "LIVE to Event Hubs"

    # Log the replay configuration, source row count, event rate, seed and start time.
    log.info("Starting %s | %d source rows | %.0f events/sec | seed %d | replay_start %s",
             mode, len(rows), args.rate, args.seed, replay_start)

    # Explicitly identify the source of the events to distinguish replay data from live telemetry.
    log.info("Origin label: %s (replayed, source-derived; not live IoT telemetry)", ORIGIN)

    # Record the selected replay mode.
    log.info("Replay mode: %s", args.mode)

    # Calculate the time interval between events based on the requested events-per-second rate.
    interval = 1.0 / args.rate

    # Hold events temporarily until they are ready to be sent as a batch.
    pending = []

    # Record timing references used for pacing, batch flushing and periodic reporting.
    t0 = time.monotonic()
    next_due = t0
    last_flush = t0
    last_report = t0

    try:
        # Process each source row in the selected replay order.
        for row in rows:

            # Stop generating new events if a shutdown request has been received.
            if stop.is_set():
                log.info("Shutdown requested - stopping emission")
                break

            # Transform the source row into a streaming event.
            event = build_event(row, rng, replay_start, args.mode)

            # Add the event to the pending batch and update the emitted count.
            pending.append(event)
            stats["emitted"] += 1

            # Track the distribution of event types and warehouse categories.
            stats["types"][event["event_type"]] += 1
            stats["categories"][event["category"]] += 1

            # Count events whose individual risk metric exceeds the alert threshold.
            if event["metric_value"] > ALERT_RISK:
                stats["high_risk"] += 1

            # preview of the Stream Analytics 10 s tumbling windows (per warehouse)
            # Convert the event timestamp into a Unix timestamp for window grouping.
            epoch = datetime.fromisoformat(
                event["event_timestamp"].replace("Z", "+00:00")).timestamp()

            # Use the 10-second window number and warehouse category as the grouping key.
            wkey = (int(epoch // 10), event["category"])

            # Retrieve the existing metric sum and event count for this window.
            # If the window has not been encountered before, start with zero values.
            wsum, wcount = stats["windows"].get(wkey, (0.0, 0))

            # Update the window's running metric total and event count.
            stats["windows"][wkey] = (wsum + event["metric_value"], wcount + 1)

            # Display the first requested number of events when sample logging is enabled.
            if args.show and stats["emitted"] <= args.show:
                log.info("sample event: %s", json.dumps(event))

            # Check whether the configured batch-flush interval has elapsed.
            now = time.monotonic()
            if now - last_flush >= args.flush_seconds:

                # Send the pending events and clear the batch after the flush operation.
                await flush(producer, pending, args, chaos_rng, stats)
                pending = []
                last_flush = time.monotonic()

            # Write a progress report approximately every five seconds.
            if now - last_report >= 5:

                # Calculate elapsed time and report emission, delivery, retry and failure counts.
                elapsed = now - t0
                log.info("emitted %d | sent %d | retries %d | failed %d | %.1f events/sec",
                         stats["emitted"], stats["sent"], stats["retries"],
                         stats["failed"], stats["emitted"] / elapsed)
                last_report = now

            # Advance the target time for the next event to maintain the requested rate.
            next_due += interval

            # Calculate how long the producer should wait before emitting the next event.
            delay = next_due - time.monotonic()

            # If processing has fallen more than one second behind, reset the schedule.
            # This prevents a burst of events from being emitted to catch up.
            if delay < -1.0:                 # fell behind (slow send): do not burst
                next_due = time.monotonic()
                delay = 0

            # Wait for the next emission interval, unless shutdown is requested first.
            await sleep_or_stop(stop, max(0.0, delay))

    finally:
        # Flush any events still waiting in the pending batch before exiting.
        if pending:
            log.info("Flushing %d pending events before exit", len(pending))
            await flush(producer, pending, args, chaos_rng, stats)

        # Close the Event Hubs client when a live producer was created.
        if producer is not None:
            await producer.close()

        # Calculate the total elapsed time, avoiding division by zero.
        elapsed = max(time.monotonic() - t0, 1e-9)

        # Print a summary of the producer execution.
        log.info("---- SUMMARY ----")

        # Report emitted, sent and failed events, retries, elapsed time and average rate.
        log.info("emitted=%d sent=%d failed=%d retries=%d elapsed=%.1fs rate=%.1f events/sec",
                 stats["emitted"], stats["sent"], stats["failed"], stats["retries"],
                 elapsed, stats["emitted"] / elapsed)

        # Report the distribution of generated event types.
        log.info("event types: %s", dict(stats["types"]))

        # Report the number of events generated for each warehouse.
        log.info("per category (warehouse): %s", dict(stats["categories"]))

        # Provide additional risk and window statistics when at least one event was emitted.
        if stats["emitted"]:

            # Calculate the percentage of emitted events whose individual risk exceeded the threshold.
            log.info("share of events with metric_value > %.2f: %.1f%%", ALERT_RISK,
                     100.0 * stats["high_risk"] / stats["emitted"])

            # Identify preview windows whose average metric value exceeds the alert threshold.
            over = [k for k, (ws, wc) in stats["windows"].items() if ws / wc > ALERT_RISK]

            # Report the total number of preview windows and how many exceed the threshold.
            # The first and last windows may contain only part of the replay.
            log.info("window preview (10 s tumbling, per warehouse): %d windows, "
                     "%d with AvgMetricValue > %.2f (first/last windows may be partial)",
                     len(stats["windows"]), len(over), ALERT_RISK)

        # Confirm that the shutdown and resource-cleanup process has completed.
        log.info("Graceful shutdown complete")


# ---------------- Command-line argument validation ----------------
# Validate the requested event emission rate before starting the producer.
def rate_type(value):

    # Convert the supplied command-line value to a floating-point number.
    rate = float(value)

    # Enforce the coursework limit of 5 to 20 events per second.
    if not 5 <= rate <= 20:
        raise argparse.ArgumentTypeError("rate must be between 5 and 20 events/sec")

    # Return the validated event rate.
    return rate


# Define the command-line arguments that control the producer execution.
def parse_args():

    # Create the argument parser and provide a short description of the script.
    p = argparse.ArgumentParser(description="Replay warehouse IoT rows to Azure Event Hubs")

    # Set the event emission rate, defaulting to 10 events per second.
    p.add_argument("--rate", type=rate_type, default=10, help="events/sec (5-20)")

    # Enable dry-run mode to test event generation without calling Azure services.
    p.add_argument("--dry-run", action="store_true", help="do not call Azure")

    # Limit the number of events generated; zero means that all source rows are processed.
    p.add_argument("--max-events", type=int, default=0, help="stop after N events (0 = all)")

    # Set the random seed to make event-type selection reproducible.
    p.add_argument("--seed", type=int, default=42)

    # Configure how frequently pending events are sent as a batch.
    p.add_argument("--flush-seconds", type=float, default=1.0)

    # Set the probability of simulating a send failure for retry testing.
    p.add_argument("--chaos", type=float, default=0.0,
                   help="probability of a simulated send failure (to demonstrate retries)")

    # Set the number of initial events to display in full in the logs.
    p.add_argument("--show", type=int, default=3, help="log the first N events in full")

    # Select chronological replay or the stress-test ordering.
    p.add_argument("--mode", choices=("chronological", "stress"), default="chronological",
                   help="chronological = native Timestamp order; stress = highest risk first "
                        "(test scenario for the alert path)")

    # Parse and return the command-line arguments.
    return p.parse_args()


# Run the asynchronous producer only when this script is executed directly.
# This allows its functions to be imported by other modules without starting a replay.
if __name__ == "__main__":
    try:
        # Parse the supplied options and start the asynchronous producer.
        asyncio.run(run(parse_args()))

    # Handle a keyboard interrupt without displaying an unnecessary traceback.
    except KeyboardInterrupt:
        pass
