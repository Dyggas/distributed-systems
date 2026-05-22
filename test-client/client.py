import asyncio
import sys
import time

import httpx

FACADE_URL = "http://localhost:8000"

# Shared counter for progress tracking
counter = 0
counter_lock = asyncio.Lock()
REPORT_EVERY = 1000


async def scenario1():
    """10 clients, each makes 10K transactions of +1 to their OWN account."""
    num_clients = 10
    txns = 10000
    total = num_clients * txns
    global counter
    counter = 0

    print("\n" + "=" * 60)
    print(f"SCENARIO 1: {num_clients} clients x {txns} txns to own accounts")
    print(f"Total requests: {total}")
    print("=" * 60)

    async with httpx.AsyncClient() as client:
        await client.post(f"{FACADE_URL}/timing/reset")

        start = time.time()

        async def client_worker(client_id):
            global counter
            user_id = f"user_{client_id}"
            for i in range(txns):
                await client.post(
                    f"{FACADE_URL}/", json={"user_id": user_id, "amount": 1}
                )
                async with counter_lock:
                    counter += 1
                    if counter % REPORT_EVERY == 0:
                        elapsed = time.time() - start
                        rps = counter / elapsed
                        print(
                            f"  {counter}/{total} done | {elapsed:.1f}s elapsed | {rps:.0f} req/s"
                        )

        tasks = [client_worker(i) for i in range(num_clients)]
        await asyncio.gather(*tasks)

        elapsed = time.time() - start
        rps = total / elapsed

        timing = (await client.get(f"{FACADE_URL}/timing")).json()
        accounts = (await client.get(f"{FACADE_URL}/accounts")).json()

        print(f"\n--- Results ---")
        print(f"Total time:       {elapsed:.2f}s")
        print(f"Total requests:   {total}")
        print(f"Requests/sec:     {rps:.2f}")
        print(f"Logging time:     {timing['logging_time']:.2f}s")
        print(f"Counter time:     {timing['counter_time']:.2f}s")
        print(f"Final balances:   {accounts}")

        for i in range(num_clients):
            uid = f"user_{i}"
            assert accounts[uid] == txns, f"{uid}: expected {txns}, got {accounts[uid]}"
        print(f"✓ All balances correct ({txns} each)")


async def scenario2():
    """10 clients, each makes 10K transactions of +1 to the SAME account."""
    num_clients = 10
    txns = 10000
    total = num_clients * txns
    global counter
    counter = 0

    print("\n" + "=" * 60)
    print(f"SCENARIO 2: {num_clients} clients x {txns} txns to shared account")
    print(f"Total requests: {total}")
    print("=" * 60)

    async with httpx.AsyncClient() as client:
        await client.post(f"{FACADE_URL}/timing/reset")

        start = time.time()

        async def client_worker(client_id):
            global counter
            for i in range(txns):
                await client.post(
                    f"{FACADE_URL}/", json={"user_id": "shared", "amount": 1}
                )
                async with counter_lock:
                    counter += 1
                    if counter % REPORT_EVERY == 0:
                        elapsed = time.time() - start
                        rps = counter / elapsed
                        print(
                            f"  {counter}/{total} done | {elapsed:.1f}s elapsed | {rps:.0f} req/s"
                        )

        tasks = [client_worker(i) for i in range(num_clients)]
        await asyncio.gather(*tasks)

        elapsed = time.time() - start
        rps = total / elapsed

        timing = (await client.get(f"{FACADE_URL}/timing")).json()
        accounts = (await client.get(f"{FACADE_URL}/accounts")).json()

        print(f"\n--- Results ---")
        print(f"Total time:       {elapsed:.2f}s")
        print(f"Total requests:   {total}")
        print(f"Requests/sec:     {rps:.2f}")
        print(f"Logging time:     {timing['logging_time']:.2f}s")
        print(f"Counter time:     {timing['counter_time']:.2f}s")
        print(f"Final balances:   {accounts}")

        assert accounts["shared"] == total, (
            f"Expected {total}, got {accounts['shared']}"
        )
        print(f"✓ Shared account balance correct ({total})")


if __name__ == "__main__":
    if len(sys.argv) > 1:
        if sys.argv[1] == "1":
            asyncio.run(scenario1())
        elif sys.argv[1] == "2":
            asyncio.run(scenario2())
        else:
            print("Usage: python client.py [1|2]")
    else:
        asyncio.run(scenario1())
        asyncio.run(scenario2())
