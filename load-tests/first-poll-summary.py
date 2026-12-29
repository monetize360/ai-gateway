"""Throughput from the first rating batch after a resume until the last batch.

The clock starts when the first RATING_TIMING batch began (its log time minus
kafka.batchTotal) and stops at the last batch's log time. That is the first
poll of the resumed worker through the publish of the last rated transaction.
"""

import re
import sys
from datetime import datetime, timedelta, timezone

if len(sys.argv) < 3:
    print("usage: first-poll-summary.py <worker-log> <resume-utc-timestamp>", file=sys.stderr)
    sys.exit(2)

log_path, resume_text = sys.argv[1], sys.argv[2]
line_re = re.compile(
    r"(?P<ts>\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d+)(?P<off>Z|[+-]\d\d:\d\d)?"
    r".*RATING_TIMING thread=(?P<thread>\S+) events=(?P<events>\d+) rated=(?P<rated>\d+) "
    r"duplicates=(?P<dups>\d+) errors=(?P<errs>\d+).*kafka\.batchTotal=(?P<total>[0-9.]+)ms"
)
rate_loop_re = re.compile(r"rate\.ratingLoop\(all events\)=([0-9.]+)ms")
ack_re = re.compile(r"publish\.waitForAcks=([0-9.]+)ms")


def parse_time(text):
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


resume_at = parse_time(resume_text)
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
    loop = rate_loop_re.search(line)
    ack = ack_re.search(line)
    batches.append({
        "end": end,
        "start": end - timedelta(milliseconds=total_ms),
        "events": int(match.group("events")),
        "errors": int(match.group("errs")),
        "duplicates": int(match.group("dups")),
        "thread": match.group("thread"),
        "total_ms": total_ms,
        "loop_ms": float(loop.group(1)) if loop else 0.0,
        "ack_ms": float(ack.group(1)) if ack else 0.0,
    })

if not batches:
    print("no RATING_TIMING batches after resume; is APP_RATING_LOAD_TEST_TIMING=true?", file=sys.stderr)
    sys.exit(1)

first_start = min(batch["start"] for batch in batches)
last_end = max(batch["end"] for batch in batches)
events = sum(batch["events"] for batch in batches)
elapsed = (last_end - first_start).total_seconds()
print(f"batches {len(batches)} threads {len({b['thread'] for b in batches})} events {events} "
      f"errors {sum(b['errors'] for b in batches)} duplicates {sum(b['duplicates'] for b in batches)}")
print(f"first batch start {first_start.isoformat(timespec='milliseconds')}")
print(f"last batch end    {last_end.isoformat(timespec='milliseconds')}")
print(f"elapsed {elapsed:.2f}s")
print(f"THROUGHPUT {events / elapsed:,.0f} events/s" if elapsed > 0 else "THROUGHPUT n/a")

total = sum(batch["total_ms"] for batch in batches)
print(f"busy time summed over threads {total / 1000:.1f}s; "
      f"rating loop {100 * sum(batch['loop_ms'] for batch in batches) / total:.1f}%  "
      f"kafka ack wait {100 * sum(batch['ack_ms'] for batch in batches) / total:.1f}%")
