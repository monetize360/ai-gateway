"""Rating and total throughput of one first-poll usage rating run, from the worker logs.

The run is: warm up the worker, freeze it, load the usage topic, resume it. Nothing is rated while the
worker is frozen, so the whole backlog is waiting when the worker resumes.

Both clocks start at the FIRST POLL after the resume: the earliest RATING_TIMING batch start (its log
time minus kafka.batchTotal) among batches that ended after the resume. The resume signal, the consumer
rejoining the group and the Kafka fetch before that poll are not counted; the gap is printed for information.

RATING THROUGHPUT stops when the last batch returned. A batch returns after the Redis debit finished and
the journal entries and balance updates were published, and the Kafka offsets are committed with it, so the
rating consumer group reaching lag 0 is the signal that this is over. Its observation time is printed as a
cross-check; it can only be later than the last batch end, by up to the lag poll interval.

TOTAL THROUGHPUT stops when the charge journal of the rated events was drained, which is when the last rated
event was saved. It is printed only when that timestamp is given.

Batches that ended before the resume are the warm-up and are not counted. Throughput uses worker log
times only, so clock differences between this machine and the cluster do not change it.

The log may hold several workers. A "===== logs <pod> =====" header before each pod's log names the pod.
The worker writes JSON log lines; plain text lines with a leading ISO timestamp also work.

usage: first-poll-rating-summary.py <worker-log> <resume-utc> [<lag-zero-utc> [<journal-drained-utc> [<expected-events>]]]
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
expected_text = sys.argv[5] if len(sys.argv) > 5 else ""

pod_header_re = re.compile(r"^===== logs (?P<pod>\S+) =====")
line_re = re.compile(
    r"(?P<ts>\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?)(?P<off>Z|[+-]\d\d:\d\d)?"
    r".*RATING_TIMING thread=(?P<thread>\S+) events=(?P<events>\d+) rated=(?P<rated>\d+) "
    r"duplicates=(?P<dups>\d+) errors=(?P<errs>\d+).*kafka\.batchTotal=(?P<total>[0-9.]+)ms"
)
fraction_re = re.compile(r"\.(\d+)")


def step_ms(line, step_name):
    """Milliseconds of one RatingTimingProbe step; the log prints it as name=<ms>ms/<calls>."""
    match = re.search(re.escape(step_name) + r"=([0-9.]+)ms", line)
    return float(match.group(1)) if match else 0.0


def parse_time(text):
    """ISO time to an aware datetime. The worker logs nanoseconds; datetime keeps microseconds."""
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    text = fraction_re.sub(lambda m: "." + m.group(1)[:6].ljust(6, "0"), text, count=1)
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def optional_time(text):
    return parse_time(text) if text else None


def stamp(moment):
    return moment.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


resume_at = parse_time(resume_text)
lag_zero_at = optional_time(lag_zero_text)
drained_at = optional_time(drained_text)
expected_events = int(expected_text) if expected_text else None

batches = []
warmup_batches = 0
current_pod = "worker"
for line in open(log_path, errors="replace"):
    header = pod_header_re.match(line)
    if header:
        current_pod = header.group("pod")
        continue
    match = line_re.search(line)
    if not match:
        continue
    offset = match.group("off") or "Z"
    end = parse_time(match.group("ts") + offset)
    total_ms = float(match.group("total"))
    if end < resume_at:
        warmup_batches += 1
        continue
    batches.append({
        "end": end,
        "start": end - timedelta(milliseconds=total_ms),
        "events": int(match.group("events")),
        "rated": int(match.group("rated")),
        "errors": int(match.group("errs")),
        "duplicates": int(match.group("dups")),
        "pod": current_pod,
        "thread": match.group("thread"),
        "total_ms": total_ms,
        "loop_ms": step_ms(line, "rate.ratingLoop(all events)"),
        "redis_ms": step_ms(line, "redis.awaitDebitChunks"),
        "publish_ms": step_ms(line, "tx.kafkaPublish(total)"),
    })

if not batches:
    print("no RATING_TIMING batches after the resume; is APP_RATING_LOAD_TEST_TIMING=true on the worker, "
          "and was the log read after the run?", file=sys.stderr)
    sys.exit(1)

first_poll_start = min(batch["start"] for batch in batches)
last_end = max(batch["end"] for batch in batches)
events = sum(batch["events"] for batch in batches)
rated = sum(batch["rated"] for batch in batches)
errors = sum(batch["errors"] for batch in batches)
duplicates = sum(batch["duplicates"] for batch in batches)


def throughput(label, end):
    elapsed = (end - first_poll_start).total_seconds()
    print(f"{label} elapsed {elapsed:.2f}s")
    print(f"{label} THROUGHPUT {events / elapsed:,.0f} events/s" if elapsed > 0 else f"{label} THROUGHPUT n/a")


print(f"warm-up batches excluded (ended before the resume) {warmup_batches}")
print(f"batches {len(batches)} pods {len({b['pod'] for b in batches})} "
      f"threads {len({(b['pod'], b['thread']) for b in batches})} events {events} rated {rated} "
      f"errors {errors} duplicates {duplicates}")
if expected_events is not None:
    verdict = "matches" if events == expected_events else "DOES NOT MATCH"
    print(f"events produced {expected_events:,}; events in the timed batches {events:,}  ({verdict})")
print(f"resume            {stamp(resume_at)}")
print(f"first poll start  {stamp(first_poll_start)}  ({(first_poll_start - resume_at).total_seconds():+.2f}s from the resume)")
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
