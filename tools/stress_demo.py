# Chay lap kich ban P5 dung cho Bully va Ring, ghi ket qua vao output/stress.json.
# Dem thong diep bau cu nhan duoc qua TCP sau khi P5 dung, khong tinh heartbeat.
# Moi cum dung nam cong rieng nen nhieu luot co the chay cung luc.
# Cach chay tai thu muc goc: py -3.12 tools/stress_demo.py --runs 20 --jobs 4

import argparse
import json
import queue
import statistics
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from leader_election.runner import ALGORITHMS, run_demo, select_addresses  # noqa: E402
from leader_election.trace import Trace, election_counts  # noqa: E402


def free_blocks(count):
    """Tim cac dai nam cong khong chong nhau, moi dai cho mot cum."""
    blocks = queue.Queue()
    for base in range(49152, 1024, -5):
        try:
            blocks.put(select_addresses(base))
        except ValueError:
            continue
        if blocks.qsize() == count:
            return blocks
    raise ValueError("Not enough free localhost ports")


def run_once(algorithm, blocks):
    addresses = blocks.get()
    trace = Trace(console=False)
    try:
        result = run_demo(addresses, trace, node_class=ALGORITHMS[algorithm])
    finally:
        blocks.put(addresses)
    records = trace.snapshot()
    crash = next((i for i, r in enumerate(records) if r["event"] == "CRASH"), 0)
    after = records[crash:]
    counts = {kind: 0 for kind in ("ELECTION", "OK", "COORDINATOR")}
    for record in after:
        if record["event"] == "RECV" and record["message_type"] in counts:
            counts[record["message_type"]] += 1
    return {
        "passed": result.passed,
        "failover_seconds": round(result.failover_seconds, 3),
        "leaders": result.leaders,
        "initiators": sorted(
            r["election_id"][0] for r in after if r["event"] == "ELECTION_START"
        ),
        "rounds": len(election_counts(after)),
        "received": counts,
        "received_total": sum(counts.values()),
        "reason": result.reason,
    }


def main():
    parser = argparse.ArgumentParser(description="Repeat the P5 crash scenario")
    parser.add_argument("--runs", type=int, default=20)
    parser.add_argument("--jobs", type=int, default=4, help="Clusters run together")
    parser.add_argument("--output", default=str(ROOT / "output" / "stress.json"))
    args = parser.parse_args()
    if args.runs < 1 or args.jobs < 1:
        parser.error("--runs and --jobs must be positive")
    blocks = free_blocks(args.jobs)
    with ThreadPoolExecutor(max_workers=args.jobs) as pool:
        futures = {
            algorithm: [
                pool.submit(run_once, algorithm, blocks) for _ in range(args.runs)
            ]
            for algorithm in ALGORITHMS
        }
        measured = {
            algorithm: [future.result() for future in items]
            for algorithm, items in futures.items()
        }
    summary = {}
    for algorithm, items in measured.items():
        results = []
        for number, item in enumerate(items, 1):
            results.append({"run": number, **item})
            last = results[-1]
            print(
                f"{algorithm} {number:2}/{args.runs}: passed={last['passed']} "
                f"failover={last['failover_seconds']:.3f}s "
                f"messages={last['received_total']} {last['received']}",
                flush=True,
            )
        seconds = [item["failover_seconds"] for item in results]
        messages = [item["received_total"] for item in results]
        summary[algorithm] = {
            "runs": args.runs,
            "clusters_run_together": args.jobs,
            "passed": sum(item["passed"] for item in results),
            "failover_seconds": {
                "min": min(seconds),
                "mean": round(statistics.mean(seconds), 3),
                "max": max(seconds),
            },
            "received_messages": {
                "min": min(messages),
                "mean": round(statistics.mean(messages), 2),
                "max": max(messages),
            },
            "results": results,
        }
    Path(args.output).write_text(
        json.dumps(summary, indent=2) + "\n", encoding="utf-8", newline="\n"
    )
    return 0 if all(s["passed"] == args.runs for s in summary.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
