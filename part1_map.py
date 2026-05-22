"""Part I - Distributed Map
Writes 10_000 key-value pairs into a Hazelcast Distributed Map.
"""

import hazelcast

client = hazelcast.HazelcastClient(
    cluster_name="lab-cluster",
    cluster_members=["localhost:5701", "localhost:5702", "localhost:5703"],
)

dist_map = client.get_map("distributed-map").blocking()

print("Writing 10_000 entries...")
batch = {i: f"value-{i}" for i in range(10_000)}
dist_map.put_all(batch)
print("10_000/10_000 written")

print(f"Map size: {dist_map.size()}")

# Verify
for k in [0, 5000, 9999]:
    print(f"  key={k} -> {dist_map.get(k)}")

try:
    input("\nPress Enter to check entries after node failures...")
    recovered = dist_map.size()
    print(f"Entries accessible: {recovered}/10_000")
    if recovered < 10_000:
        print(f"{10_000 - recovered} entries lost")
    else:
        print("No data loss")
except KeyboardInterrupt:
    pass

client.shutdown()
