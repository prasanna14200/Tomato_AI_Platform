"""Run the authenticated, in-process synthetic refund demonstration."""

from __future__ import annotations

import asyncio
import json

from agents.refund.demo import run_synthetic_refund_demo
from services.gateway.auth.models import Team


async def main() -> None:
    result = await run_synthetic_refund_demo(Team("tenant-a", "Synthetic Refund Demo"))
    print(
        json.dumps(
            {
                "first": result.first_status,
                "replay": result.replay_status,
                "prompt": f"{result.prompt_id}:{result.prompt_version}",
                "request_id": result.request_id,
                "trace_id": result.trace_id,
                "trace_prompt_verified": result.trace_prompt_verified,
            },
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    asyncio.run(main())
