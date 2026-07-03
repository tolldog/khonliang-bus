"""Entry point: python -m bus.log_distill [--id log-distill] [--bus <url>] [--log-dir <dir>]

Accepts the bus's spawn CLI contract (``--id --bus --config``); ``--config``
is accepted for that contract but unused in Phase 1.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys

from bus.discovery import discover_bus
from bus.log_distill.agent import LogDistillAgent


def main() -> None:
    parser = argparse.ArgumentParser(description="khonliang log distill agent (L2, best-effort)")
    parser.add_argument("--id", default="log-distill")
    parser.add_argument("--bus", default=None, help="Bus address; auto-discovered when omitted.")
    parser.add_argument(
        "--log-dir",
        default=os.environ.get("KHONLIANG_BUS_LOG_DIR", "logs/agents"),
        help=(
            "The L0 log dir holding substrate.db (must match the bus's "
            "--log-dir). Bus-spawned instances inherit KHONLIANG_BUS_LOG_DIR "
            "automatically."
        ),
    )
    parser.add_argument("--config", default=None, help="Accepted for the bus spawn contract; unused.")
    args = parser.parse_args()

    if not args.log_dir:
        # An empty --log-dir / env is the bus's explicit "L0 file logging
        # disabled" sentinel — with no L0 there is no substrate to read.
        # Fail closed rather than register healthy over an empty default dir
        # and serve convincing empty summaries (same rule as the log agent).
        raise SystemExit(
            "log-distill: the bus has L0 file logging disabled (empty log "
            "dir); no substrate to distill — enable --log-dir on the bus first"
        )

    # WARNING+: this agent's own stdout lands inside the glob the L1 tailer
    # sweeps — chatty logging would self-amplify through the substrate it
    # reads (design D1).
    logging.basicConfig(
        level=logging.WARNING,
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
        stream=sys.stderr,
    )

    agent = LogDistillAgent(
        agent_id=args.id,
        bus_url=discover_bus(args.bus),
        log_dir=args.log_dir,
    )
    asyncio.run(agent.run())


if __name__ == "__main__":
    main()
