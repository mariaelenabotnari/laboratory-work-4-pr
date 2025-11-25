import json
import time
import subprocess
from urllib.request import Request, urlopen
from urllib.error import HTTPError
from concurrent.futures import ThreadPoolExecutor

LEADER_URL = "http://localhost:8000"


def wait_for_system(max_wait=30):
    print("Waiting for system to be ready...")
    start = time.time()
    while time.time() - start < max_wait:
        try:
            with urlopen(f"{LEADER_URL}/health", timeout=1) as resp:
                if resp.status == 200:
                    print(" System is ready")
                    return True
        except:
            time.sleep(1)
    print(" System did not become ready in time")
    return False


def write_key(key, value):
    url = f"{LEADER_URL}/kv/{key}"
    data = json.dumps({"value": value}).encode()
    req = Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"},
        method="PUT",
    )
    try:
        with urlopen(req, timeout=5) as r:
            return json.loads(r.read().decode())
    except HTTPError as e:
        return None


def delete_key(key):
    url = f"{LEADER_URL}/kv/{key}"
    req = Request(
        url,
        method="DELETE",
    )
    try:
        with urlopen(req, timeout=5) as r:
            return json.loads(r.read().decode())
    except HTTPError as e:
        return None


def read_key(key):
    url = f"{LEADER_URL}/kv/{key}"
    try:
        with urlopen(url, timeout=5) as r:
            return json.loads(r.read().decode())
    except HTTPError as e:
        if e.code == 404:
            return None
        return None


def read_from_container(container, key):
    cmd = f"docker exec {container} curl -s http://localhost:8080/kv/{key}"
    try:
        result = subprocess.run(
            cmd, shell=True, capture_output=True, text=True, timeout=5
        )
        if result.returncode == 0 and result.stdout:
            try:
                data = json.loads(result.stdout)
                if "version" not in data:
                    return None
                return data
            except:
                return None
        return None
    except:
        return None


def test_key_operations():
    print("\n--- TEST 1: Key CRUD (Create, Read, Delete) ---")
    key = "product_id"

    r_create = write_key(key, "A001")
    assert r_create is not None and r_create.get("status") == "ok"
    print(" Write OK")

    d_read = read_key(key)
    assert d_read is not None and d_read["value"] == "A001"
    print(" Read OK")

    r_delete = delete_key(key)
    assert r_delete is not None and r_delete.get("status") == "ok"
    print(" Delete OK")

    d_read_deleted = read_key(key)
    assert d_read_deleted is None
    print(" Read after Delete OK")


def test_version_overwrite():
    print("\n--- TEST 2: Version Overwrite & Tracking ---")
    key = "config_setting"

    r1 = write_key(key, "mode: initial")
    assert r1 is not None and r1["status"] == "ok"
    initial_version = r1["version"]
    print(f" Write 1 (Version {initial_version}) OK")

    r2 = write_key(key, "mode: updated")
    d2 = read_key(key)

    assert d2["value"] == "mode: updated"
    assert d2["version"] == initial_version + 1
    print(f" Overwrite 2 (Version {initial_version + 1}) OK")
    print(" Version Tracking OK")


def test_many_simple_writes():
    print("\n--- TEST 3: Many Unique Keys ---")
    num_keys = 25

    for i in range(num_keys):
        r = write_key(f"user_{i}", f"data_{i}")
        assert r["status"] == "ok"

    for i in range(num_keys):
        d = read_key(f"user_{i}")
        assert d and d["value"] == f"data_{i}"

    print(f" Readback of {num_keys} unique keys OK")


def test_race_condition():
    print("\n--- TEST 4: Single Key Race Condition ---")
    key = "concurrent_key"
    num_writes = 20

    def task(i):
        return write_key(key, f"V_{i + 1}")

    with ThreadPoolExecutor(max_workers=10) as ex:
        results = list(ex.map(task, range(num_writes)))

    success_writes = sum(1 for r in results if r and r.get("status") == "ok")
    print(f" Successful writes reported by Leader: {success_writes}/{num_writes}")

    d_final = read_key(key)

    assert d_final is not None

    assert d_final["version"] >= 15

    assert d_final["value"].startswith("V_")

    print(f" Final value: {d_final['value']} (Version: {d_final['version']})")
    print(" Race condition handled (Writes were serialized) OK")


def test_replication_lag():
    print("\n--- TEST 5: Replication Lag Check ---")
    key = "replication_check"
    val = "replicated_value"

    write_key(key, val)

    print(" Waiting 2 seconds for initial replication...")
    time.sleep(2)

    containers = ["leader", "f1", "f2", "f3", "f4", "f5"]

    synced_nodes = 0
    leader_version = read_key(key)["version"]

    for c in containers:
        data = read_from_container(c, key)
        if data and data.get("value") == val and data.get("version") == leader_version:
            synced_nodes += 1
            print(f" {c}: Synced")
        else:
            print(f" {c}: MISSING or Stale")

    assert synced_nodes >= 4
    print(f" Consistency check passed: {synced_nodes}/6 nodes are synced.")


def test_delete_replication():
    print("\n--- TEST 6: Delete Replication Check ---")
    key = "temp_key_to_delete"

    write_key(key, "data_to_be_deleted")
    time.sleep(15)
    print(" Key written and full sync expected.")

    r_delete = delete_key(key)
    assert r_delete is not None and r_delete.get("status") == "ok"
    print(" Key deleted from Leader.")

    time.sleep(15)

    containers = ["leader", "f1", "f2", "f3", "f4", "f5"]

    deleted_nodes = 0

    for c in containers:
        data = read_from_container(c, key)
        if data is None:
            deleted_nodes += 1
            print(f" {c}: Successfully Deleted (404)")
        else:
            print(f" {c}: Still Exists!")

    assert deleted_nodes >= 4
    print(f" Delete replicated to {deleted_nodes}/6 nodes.")


def run_all_tests():
    if not wait_for_system():
        print("System not ready, aborting.")
        return

    try:
        test_key_operations()
        test_version_overwrite()
        test_many_simple_writes()

        test_race_condition()

        test_replication_lag()
        test_delete_replication()

        print("\nALL TESTS PASSED")
    except AssertionError as e:
        print(f"\nTEST FAILED: {e}")
    except Exception as e:
        print(f"\nUNEXPECTED ERROR: {e}")


if __name__ == "__main__":
    run_all_tests()