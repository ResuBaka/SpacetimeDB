"""Verify callback parity before measuring interleaved Region 14 replays."""
import argparse
from pathlib import Path
from statistics import median
import subprocess


def measure(out, wire, cpu, pairs, candidate_wire=None, gzip_sizes=False):
    def run(arm, mode, group, listener):
        source = candidate_wire if arm == "candidate" and candidate_wire else wire
        result = subprocess.run(
            ["taskset", "-c", str(cpu), out / arm, source, mode, group, listener],
            capture_output=True, text=True,
        )
        # A decode error might contain private data. Never forward the driver's stderr.
        if result.returncode:
            raise RuntimeError(f"{arm} {mode} {group} {listener} failed ({result.returncode})")
        return dict(field.split("=", 1) for field in result.stdout.split())

    arms = ["base", "candidate"]
    checks = [run(arm, "check", "mixed", listener) for arm in arms for listener in ("borrow", "slice")]
    if any(check != checks[0] for check in checks):
        raise ValueError("ordered message or callback mismatch")
    if (checks[0]["frames"], checks[0]["calls"]) != ("124644", "384303"):
        raise ValueError("unexpected Region 14 frame or callback count")
    print("Both builds and snapshot APIs agree:", checks[0], flush=True)

    cases = [("mixed", "borrow"), ("mixed", "slice"), ("snap", "borrow"),
             ("snap", "slice"), ("tx", "borrow"), ("raw-tx", "borrow"), ("compressed-tx", "borrow")]
    if gzip_sizes:
        cases.extend([("small-gzip-tx", "borrow"), ("large-gzip-tx", "borrow")])
    results = {case: [] for case in cases}
    for pair in range(pairs):
        for i, case in enumerate(cases):
            order = arms if (pair + i) % 2 == 0 else arms[::-1]
            times = {arm: float(run(arm, "cpu", *case)["cpu_ms"]) for arm in order}
            results[case].append((times["base"], times["candidate"]))
    print("group         listener  base ms  after ms  paired CPU saving  wins")
    for (group, listener), samples in results.items():
        base, candidate = zip(*samples)
        saving = median(1 - b / a for a, b in samples)
        wins = sum(b < a for a, b in samples)
        print(f"{group:13} {listener:8} {median(base):8.3f} {median(candidate):9.3f} "
              f"{saving:17.2%}  {wins}/{pairs}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path, help="directory produced by build.py")
    parser.add_argument("wire", type=Path, help="private region14.wire fixture")
    parser.add_argument("--candidate-wire", type=Path, help="same messages reframed with another codec")
    parser.add_argument("--gzip-sizes", action="store_true", help="split gzip transactions at 8 KiB decoded size")
    parser.add_argument("--cpu", type=int, default=6)
    parser.add_argument("--pairs", type=int, default=7)
    args = parser.parse_args()
    if args.pairs < 1:
        parser.error("--pairs must be positive")
    if args.gzip_sizes and args.candidate_wire:
        parser.error("--gzip-sizes requires the same gzip fixture in both builds")
    measure(args.out, args.wire, args.cpu, args.pairs, args.candidate_wire, args.gzip_sizes)
