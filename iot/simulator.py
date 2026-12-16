"""One asynchronous stream per device. Retry with the same UUID."""
import asyncio
import math
import os
import random
from uuid import uuid4

import httpx
from prometheus_client import Counter, start_http_server

from .rules import TARGET
from .shared import API, logger

sent = Counter("iot_sent", "Simulator packets accepted, including successful retries")
retries = Counter("iot_retries", "Simulator transport retries")
log = logger("simulator")


def sample(device, index, mode):
    if mode == "demo" and device == TARGET:
        return 5 if index % 12 == 0 else 8
    return round(random.uniform(0, 10), 2)


async def stream(client, device, count, rate, limit, mode):
    loop = asyncio.get_running_loop()
    period = 1 / rate
    deadline = loop.time() + (device - 1) * period / count
    index = 0
    while limit == 0 or index < limit:
        await asyncio.sleep(max(0, deadline - loop.time()))
        packet = {"message_id": str(uuid4()), "device_id": device, "A": sample(device, index, mode)}
        delay = 0.25
        while True:
            try:
                result = await client.post("/packets", json=packet)
                if result.status_code < 500:
                    result.raise_for_status()
                    break
            except httpx.TransportError:
                pass
            retries.inc()
            log("retry", message_id=packet["message_id"], device_id=device)
            await asyncio.sleep(delay)
            delay = min(5, delay * 2)
        sent.inc()
        index += 1
        deadline = max(deadline + period, loop.time())


async def main():
    count = int(os.getenv("DEVICE_COUNT", "100"))
    rate = float(os.getenv("MESSAGES_PER_SECOND", "1"))
    limit = int(os.getenv("PACKETS_PER_DEVICE", "0"))
    mode = os.getenv("SIM_MODE", "demo")
    if not (1 <= count <= 10000 and math.isfinite(rate) and rate > 0 and limit >= 0):
        raise ValueError("Expected 1..10000 devices, a positive finite rate and a nonnegative limit")
    if mode not in ("demo", "random"):
        raise ValueError("SIM_MODE must be demo or random")
    start_http_server(8002)
    log("started", devices=count, rate=rate, limit=limit, mode=mode)
    async with httpx.AsyncClient(base_url=API, timeout=10) as client:
        await asyncio.gather(*(stream(client, i, count, rate, limit, mode)
                               for i in range(1, count + 1)))
    log("completed", sent=count * limit)


if __name__ == "__main__":
    asyncio.run(main())
