"""Rating and total throughput of one postpaid load run, from the worker log and two poll timestamps.

Both clocks start when the first RATING_TIMING batch began (its log time minus
kafka.batchTotal): the first poll of the resumed worker.

RATING THROUGHPUT stops when the last batch returned. A batch returns after the
Redis debit finished and the journal entries and balance updates were published,
and the Kafka offsets are committed with it. The rating consumer group reaching
lag 0 is the signal that this is over; its observation time is printed as a
cross-check.

TOTAL THROUGHPUT stops when the charge journal of the rated events was drained,
which is when the last rated event was saved to ClickHouse or Postgres. It is
printed only when that timestamp is given.

usage: first-poll-summary.py <worker-log> <resume-utc> [<rating-lag-zero-utc> [<journal-drained-utc>]]
An empty argument counts as not given.
"""

import re
import sys
from datetime import datetime, timedelta, timezone

if len(sys.argv) < 3:
    print(__doc__.strip().splitlines()[-2], file=sys.stderr)
    sys.exit(2)

log_path, resume_text = sys.argv[1], sys.argv[2]
lag_zero_text = sys.argv[3] if len(sys.argv) > 3 else ""
drained_text = sys.argv[4] if len(sys.argv) > 4 else ""

line_re = re.compile(
    r"(?P<ts>\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d+)(?P<off>Z|[+-]\d\d:\d\d)?"
    r".*RATING_TIMING thread=(?P<thread>\S+) events=(?P<events>\d+) rated=(?P<rated>\d+) "
    r"duplicates=(?P<dups>\d+) errors=(?P<errs>\d+).*kafka\.batchTotal=(?P<total>[0-9.]+)ms"
)


def step_ms(line, step_name):
    """Milliseconds of one RatingTimingProbe step; the log prints it as name=<ms>ms/<calls>."""
    match = re.search(re.escape(step_name) + r"=([0-9.]+)ms", line)
    return float(match.group(1)) if match else 0.0


def parse_time(text):
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def optional_time(text):
    return parse_time(text) if text else None


resume_at = parse_time(resume_text)
lag_zero_at = optional_time(lag_zero_text)
drained_at = optional_time(drained_text)

batches = []
for line in open(log_path, errors="replace"):
    match = line_re.search(line)
    if not match:
        continue
    offset = match.group("off") or "Z"
    end = parse_time(match.group("ts") + offset)
    total_ms = float(match.group("total"))
    if end < resume_at or total_ms > 30000:
        continue
    batches.append({
        "end": end,
        "start": end - timedelta(milliseconds=total_ms),
        "events": int(match.group("events")),
        "rated": int(match.group("rated")),
        "errors": int(match.group("errs")),
        "duplicates": int(match.group("dups")),
        "thread": match.group("thread"),
        "total_ms": total_ms,
        "loop_ms": step_ms(line, "rate.ratingLoop(all events)"),
        "redis_ms": step_ms(line, "redis.awaitDebitChunks"),
        "publish_ms": step_ms(line, "tx.kafkaPublish(total)"),
    })

if not batches:
    print("no RATING_TIMING batches after resume; is APP_RATING_LOAD_TEST_TIMING=true?", file=sys.stderr)
    sys.exit(1)

first_start = min(batch["start"] for batch in batches)
last_end = max(batch["end"] for batch in batches)
events = sum(batch["events"] for batch in batches)
rated = sum(batch["rated"] for batch in batches)


def stamp(moment):
    return moment.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def throughput(label, end):
    elapsed = (end - first_start).total_seconds()
    print(f"{label} elapsed {elapsed:.2f}s")
    print(f"{label} THROUGHPUT {events / elapsed:,.0f} events/s" if elapsed > 0 else f"{label} THROUGHPUT n/a")


print(f"batches {len(batches)} threads {len({b['thread'] for b in batches})} events {events} rated {rated} "
      f"errors {sum(b['errors'] for b in batches)} duplicates {sum(b['duplicates'] for b in batches)}")
print(f"first poll start  {stamp(first_start)}")
print(f"last poll end     {stamp(last_end)}  (Redis debit and journal enqueue done, poll returned)")
throughput("RATING", last_end)
if lag_zero_at is not None:
    print(f"rating lag 0 seen {stamp(lag_zero_at)}  ({(lag_zero_at - last_end).total_seconds():+.2f}s from the last poll end)")

if drained_at is not None:
    print(f"journal drained   {stamp(drained_at)}  (last rated event saved)")
    print(f"drain tail after the last poll {(drained_at - last_end).total_seconds():.2f}s")
    throughput("TOTAL", drained_at)
else:
    print("TOTAL THROUGHPUT n/a (journal drain was not polled)")

busy = sum(batch["total_ms"] for batch in batches)
print(f"busy time summed over threads {busy / 1000:.1f}s; "
      f"rating loop {100 * sum(batch['loop_ms'] for batch in batches) / busy:.1f}%  "
      f"redis debit wait {100 * sum(batch['redis_ms'] for batch in batches) / busy:.1f}%  "
      f"journal enqueue and balance publish {100 * sum(batch['publish_ms'] for batch in batches) / busy:.1f}%")
