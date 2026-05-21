"""Part II - Distributed Lock Counter
Run 3 instances. Only one increments at a time via FencedLock.
If the active process is killed, the next one resumes from the saved iteration.

Usage:
    python3 part2_lock.py --reset          # reset counter and iteration to 0
    python3 part2_lock.py worker-1         # run as worker-1
    python3 part2_lock.py worker-2         # run as worker-2
    python3 part2_lock.py worker-3         # run as worker-3
"""

import sys
import time

import hazelcast

TARGET = 100_000
CLUSTER_NAME = "lab-cluster"
MEMBERS = ["localhost:5701", "localhost:5702", "localhost:5703"]


def reset():
    client = hazelcast.HazelcastClient(
        cluster_name=CLUSTER_NAME, cluster_members=MEMBERS
    )
    cp = client.cp_subsystem
    iteration = cp.get_atomic_long("iteration").blocking()
    counter_map = client.get_map("counter-map").blocking()

    iteration.set(0)
    counter_map.put("count", 0)
    print("Reset done (counter=0, iteration=0)")
    client.shutdown()


def run(worker_id):
    print(f"[{worker_id}] Connecting...")
    client = hazelcast.HazelcastClient(
        cluster_name=CLUSTER_NAME, cluster_members=MEMBERS
    )

    cp = client.cp_subsystem
    lock = cp.get_lock("counter-lock").blocking()
    iteration = cp.get_atomic_long("iteration").blocking()
    counter_map = client.get_map("counter-map").blocking()

    print(f"[{worker_id}] Waiting for lock...")
    lock.lock()
    print(f"[{worker_id}] Lock acquired!")

    current = 0
    try:
        current = iteration.get()
        print(f"[{worker_id}] Resuming from iteration {current}")

        while current < TARGET:
            current = iteration.add_and_get(1)
            counter_map.put("count", current)

            if current % 10_000 == 0:
                print(f"[{worker_id}] progress: {current}/{TARGET}")

            # time.sleep(0.001)  # comment out for faster run

        print(f"[{worker_id}] Done! Final counter={counter_map.get('count')}")

    except KeyboardInterrupt:
        print(f"[{worker_id}] Interrupted at iteration {current}")
    finally:
        if current >= TARGET:
            lock.unlock()
            print(f"[{worker_id}] Lock released")
        client.shutdown()


if __name__ == "__main__":
    if "--reset" in sys.argv:
        reset()
    else:
        worker_id = (
            sys.argv[1] if len(sys.argv) > 1 else f"worker-{id(object()) % 1000}"
        )
        run(worker_id)
