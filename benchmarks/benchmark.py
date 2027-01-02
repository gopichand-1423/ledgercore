#!/usr/bin/env python3
"""Concurrency and throughput benchmark for a running LedgerCore. Standard library only."""

import argparse
import concurrent.futures
import json
import os
import platform
import statistics
import sys
import time
import urllib.error
import urllib.request
import uuid

AMOUNT = 100
TIMEOUT = 60
INSUFFICIENT = "urn:ledgercore:problem:insufficient-funds"


def call(base, method, path, body=None, key=None):
    """Returns (status, json). Status 0 means no usable HTTP response."""
    headers = {"Accept": "application/json"}
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    if key:
        headers["Idempotency-Key"] = key
    request = urllib.request.Request(base + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=TIMEOUT) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        try:
            return error.code, json.load(error)
        except (ValueError, OSError):
            return error.code, {}
    except (OSError, ValueError) as error:
        return 0, {"detail": str(error)}


def expect(status, result, wanted, what):
    if result[0] != status:
        sys.exit(f"FAIL: {what}: expected HTTP {status} ({wanted}), got {result[0]} {result[1]}")
    return result[1]


def create_account(base, account_type):
    body = {"name": "benchmark", "type": account_type, "currency": "INR"}
    result = call(base, "POST", "/api/v1/accounts", body)
    return expect(201, result, "created", "create account")["id"]


def transfer(base, debit, credit, amount=AMOUNT):
    body = {
        "currency": "INR",
        "description": "benchmark transfer",
        "lines": [
            {"accountId": debit, "direction": "DEBIT", "amount": amount},
            {"accountId": credit, "direction": "CREDIT", "amount": amount},
        ],
    }
    return call(base, "POST", "/api/v1/journal-entries", body, str(uuid.uuid4()))


def funded_asset(base, amount):
    asset = create_account(base, "ASSET")
    equity = create_account(base, "EQUITY")
    expect(201, transfer(base, asset, equity, amount), "created", "fund account")
    return asset


def run(concurrency, count, operation):
    """Each worker runs its share sequentially, so a worker's accounts are never used by two requests at once."""

    def worker(index):
        samples = []
        for _ in range(index, count, concurrency):
            started = time.perf_counter()
            status, body = operation(index)
            samples.append((status, body, (time.perf_counter() - started) * 1000))
        return samples

    started = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as pool:
        samples = [s for part in pool.map(worker, range(concurrency)) for s in part]
    return samples, time.perf_counter() - started


def check(name, samples, expected_accepted, expected_rejected):
    accepted = [body["id"] for status, body, _ in samples if status == 201]
    rejected = sum(1 for status, body, _ in samples
                   if status == 422 and body.get("type") == INSUFFICIENT)
    failures = []
    unexpected = [(s, b) for s, b, _ in samples
                  if s != 201 and not (s == 422 and b.get("type") == INSUFFICIENT)]
    if unexpected:
        failures.append(f"{name}: {len(unexpected)} unexpected responses, first: {unexpected[0]}")
    if (len(accepted), rejected) != (expected_accepted, expected_rejected):
        failures.append(f"{name}: expected {expected_accepted} accepted / {expected_rejected} rejected, "
                        f"got {len(accepted)} / {rejected}")
    print(f"{name}: {len(accepted)} posted, {rejected} rejected for insufficient funds", flush=True)
    return accepted, failures


def wait_for_settlement(base, entry_ids, timeout):
    """Drains the outbox, so one workload does not slow the next and delivery is verified."""
    pending = list(entry_ids)
    deadline = time.monotonic() + timeout
    while pending:
        pending = [i for i in pending
                   if call(base, "GET", f"/api/v1/journal-entries/{i}/settlement")[1].get("status") != "SETTLED"]
        if not pending:
            break
        if time.monotonic() > deadline:
            return [f"{len(pending)} entries still unsettled after {timeout}s"]
        time.sleep(0.5)
    return []


def row(name, samples, elapsed, concurrency, drift):
    latencies = [ms for _, _, ms in samples]
    if len(latencies) > 1:
        cuts = statistics.quantiles(latencies, n=100, method="inclusive")
    else:
        cuts = latencies * 99
    posted = sum(1 for status, _, _ in samples if status == 201)
    return (f"| {name} | {len(samples)} | {concurrency} | {elapsed:.2f} | {posted / elapsed:.1f} "
            f"| {cuts[49]:.1f} | {cuts[94]:.1f} | {cuts[98]:.1f} | {drift} |")


def positive(text):
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return value


def non_negative(text):
    value = int(text)
    if value < 0:
        raise argparse.ArgumentTypeError("must not be negative")
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--entries", type=positive, default=200)
    parser.add_argument("--warmup", type=non_negative, default=20)
    parser.add_argument("--concurrency", type=positive, default=8)
    parser.add_argument("--hot-entries", type=positive, default=100)
    parser.add_argument("--drain-timeout", type=positive, default=120,
                        help="seconds to wait for settlement after each workload")
    args = parser.parse_args()
    base = args.base_url.rstrip("/")

    health = call(base, "GET", "/actuator/health")
    if health[0] != 200 or health[1].get("status") != "UP":
        sys.exit(f"FAIL: {base}/actuator/health is not UP: {health}")

    print(f"LedgerCore benchmark, {time.strftime('%Y-%m-%d %H:%M:%S %Z')}")
    print(f"Client: Python {platform.python_version()}, {platform.platform()}, {os.cpu_count()} logical CPUs")
    print(f"Config: base-url={base} entries={args.entries} warmup={args.warmup} "
          f"concurrency={args.concurrency} hot-entries={args.hot_entries}", flush=True)

    # One independent (source, destination) pair per worker.
    funds = AMOUNT * (args.entries + args.warmup)
    pairs = [(funded_asset(base, funds), create_account(base, "ASSET")) for _ in range(args.concurrency)]

    def distinct(index):
        source, destination = pairs[index]
        return transfer(base, destination, source)

    failures = []
    if args.warmup:
        samples, _ = run(args.concurrency, args.warmup, distinct)
        ids, errors = check("Warmup", samples, args.warmup, 0)
        failures += errors + wait_for_settlement(base, ids, args.drain_timeout)

    distinct_samples, distinct_elapsed = run(args.concurrency, args.entries, distinct)
    ids, errors = check("Distinct accounts", distinct_samples, args.entries, 0)
    failures += errors + wait_for_settlement(base, ids, args.drain_timeout)

    # The shared account can pay for only 80% of the attempts, so overdraft protection must reject the rest.
    affordable = max(1, args.hot_entries * 4 // 5)
    hot = funded_asset(base, AMOUNT * affordable)
    sinks = [create_account(base, "ASSET") for _ in range(args.concurrency)]
    hot_samples, hot_elapsed = run(args.concurrency, args.hot_entries,
                                   lambda index: transfer(base, sinks[index], hot))
    ids, errors = check("Hot account", hot_samples, affordable, args.hot_entries - affordable)
    failures += errors + wait_for_settlement(base, ids, args.drain_timeout)

    balance = expect(200, call(base, "GET", f"/api/v1/accounts/{hot}"), "ok", "read hot account")["balance"]
    if balance != 0:
        failures.append(f"Hot account balance is {balance}, expected 0")

    report = expect(201, call(base, "POST", "/api/v1/reconciliation/runs"), "created", "reconciliation")
    drift = len(report["findings"])
    if drift:
        failures.append(f"Reconciliation found drift: {report['summary']} (run {report['id']})")

    print()
    print("| Scenario | Entries | Concurrency | Elapsed (s) | Entries/sec | p50 (ms) | p95 (ms) | p99 (ms) | Drift |")
    print("|---|---|---|---|---|---|---|---|---|")
    print(row("Distinct accounts", distinct_samples, distinct_elapsed, args.concurrency, drift))
    print(row("Hot account", hot_samples, hot_elapsed, args.concurrency, drift))

    if failures:
        print("\nFAIL:\n- " + "\n- ".join(failures), file=sys.stderr)
        return 1
    print("\nPASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
