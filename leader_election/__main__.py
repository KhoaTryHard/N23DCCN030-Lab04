# Doc tham so dong lenh va khoi chay kich ban lab gom nam node.
# Goi select_addresses va run_demo trong runner.py de tao dia chi va chay mo phong.
# Dung Trace trong trace.py de ghi console, trace.log va trace.jsonl.
# Tra ma thoat de bao PASS, FAIL hoac nguoi dung nhan Ctrl+C.

import argparse
import sys

from .runner import ALGORITHMS, run_demo, select_addresses
from .trace import Trace


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Five-thread TCP leader election: P5 crash -> P4"
    )
    parser.add_argument(
        "--algorithm", choices=tuple(ALGORITHMS), default="bully", help="Default: bully"
    )
    parser.add_argument("--base-port", type=int, default=None)
    parser.add_argument("--log-dir", default="logs")
    parser.add_argument(
        "--quiet", action="store_true", help="Write log files without console trace"
    )
    args = parser.parse_args(argv)
    try:
        addresses = select_addresses(args.base_port)
    except ValueError as exc:
        parser.error(str(exc))
    trace = Trace(args.log_dir, console=not args.quiet)
    try:
        result = run_demo(addresses, trace, node_class=ALGORITHMS[args.algorithm])
        return 0 if result.passed else 1
    except KeyboardInterrupt:
        trace.emit(
            None, "INTERRUPTED", "Ctrl+C; all node threads and sockets cleaned up"
        )
        return 130
    finally:
        trace.close()


if __name__ == "__main__":
    sys.exit(main())
