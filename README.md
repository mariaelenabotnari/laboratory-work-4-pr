

# **Lab 4: Replicated Key-Value Store**

---

## **1. System Architecture (Docker Compose & Dockerfile)**

The system uses **1 leader** and **5 follower** containers.
The **leader** accepts all writes, increases the version number, stores the key locally, and sends updates to the followers.
The **followers** only receive updates via `/replicate` and apply them if the version is newer.

`docker-compose.yml` sets:

* `ROLE` (leader/follower)
* `WRITE_QUORUM`
* `MIN_DELAY_MS` / `MAX_DELAY_MS` (0–1000 ms)
* `FOLLOWER_URLS`
* Shared network between containers

![Docker build output](D:\lab4-pr\images\1.png)
![Docker build output](D:\lab4-pr\images\2.png)

---

# **2. Integration Tests**

The integration tests confirm that the system handles basic operations correctly (create, read, update, delete), manages versions properly, and stores multiple keys without errors. They also show that concurrent writes are serialized by the leader and that both updates and deletes are replicated to the followers. All tests passed successfully, with **no missing keys** and **no mismatches**.

````
--- TEST 1: Key CRUD (Create, Read, Delete) ---
 Write OK
 Read OK
 Delete OK
 Read after Delete OK

--- TEST 2: Version Overwrite & Tracking ---
 Write 1 (Version 3) OK
 Overwrite 2 (Version 4) OK
 Version Tracking OK

--- TEST 3: Many Unique Keys ---
 Readback of 25 unique keys OK

--- TEST 4: Single Key Race Condition ---
 Successful writes reported by Leader: 20/20
 Final value: V_20 (Version: 49)
 Race condition handled (Writes were serialized) OK

--- TEST 5: Replication Lag Check ---
 Waiting 2 seconds for initial replication...
 leader: Synced
 f1: Synced
 f2: Synced
 f3: Synced
 f4: Synced
 f5: Synced
 Consistency check passed: 6/6 nodes are synced.

--- TEST 6: Delete Replication Check ---
 Key written and full sync expected.
 Key deleted from Leader.
 leader: Successfully Deleted (404)
 f1: Successfully Deleted (404)
 f2: Successfully Deleted (404)
 f3: Successfully Deleted (404)
 f4: Successfully Deleted (404)
 f5: Successfully Deleted (404)
 Delete replicated to 6/6 nodes.

ALL TESTS PASSED
````

---

## **3. Performance Test**

The performance script sends **70 writes** using **4 client threads**.
The leader measures how long a write takes depending on the **write quorum** (1–5).
For every write, the leader must wait for a certain number of followers to acknowledge the update.

**Results (avg latency):**

* Q=1 → **733 ms**
* Q=2 → **1431 ms**
* Q=3 → **1888 ms**
* Q=4 → **2623 ms**
* Q=5 → **3291 ms**

All runs: **0 failures**, **0 missing keys**, **0 mismatches**.

---

## **4. Explaining the Performance Results**

Latency increases when the quorum increases because the leader must wait for **more followers** to reply.
Since each follower has a random delay between **0–1000 ms**, the more followers you need, the higher the chance you encounter a **slow follower**.

This is expected in semi-synchronous replication.

### **Why the delay matters**

The artificial delay (0–1000 ms) simulates unstable network conditions.
Larger quorums must wait for more of these delays → higher latency and higher p95/p99.

![Docker build output](D:\lab4-pr\images\latency_graph.png)

---
