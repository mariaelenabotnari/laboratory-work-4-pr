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
        print(f"WRITE ERROR ({key}):", e.read().decode())
        return None


def read_key(key):
    url = f"{LEADER_URL}/kv/{key}"
    try:
        with urlopen(url, timeout=5) as r:
            return json.loads(r.read().decode())
    except HTTPError as e:
        if e.code == 404:
            return None
        print(f"READ ERROR ({key}):", e.read().decode())
        return None


def read_from_container(container, key):
    cmd = f"docker exec {container} curl -s http://localhost:8080/kv/{key}"
    try:
        result = subprocess.run(
            cmd, shell=True, capture_output=True, text=True, timeout=5
        )
        if result.returncode == 0 and result.stdout:
            try:
                return json.loads(result.stdout)
            except:
                return None
        return None
    except:
        return None


def test_basic_write_read():
    print("\n--- TEST 1: Write + Read ---")
    r = write_key("abc", "123")

    assert r is not None
    assert r["status"] == "ok"
    print(" Write OK")

    d = read_key("abc")
    assert d is not None
    assert d["value"] == "123"
    print(" Read OK")


def test_overwrite():
    print("\n--- TEST 2: Overwrite ---")
    write_key("x", "v1")

    write_key("x", "v2")
    d = read_key("x")

    assert d["value"] == "v2"
    print(" Overwrite OK")


def test_multiple_keys():
    print("\n--- TEST 3: Multiple Keys ---")
    for i in range(10):
        r = write_key(f"k{i}", f"v{i}")
        assert r["status"] == "ok"

    for i in range(10):
        d = read_key(f"k{i}")
        assert d and d["value"] == f"v{i}"

    print(" Multiple keys OK")


def test_replication():
    print("\n--- TEST 4: Replication ---")
    key = "test"
    val = "hello"

    write_key(key, val)
    time.sleep(2)

    containers = ["leader", "f1", "f2", "f3", "f4", "f5"]

    ok = 0
    for c in containers:
        data = read_from_container(c, key)
        if data and data.get("value") == val:
            ok += 1
            print(f" {c}: OK")
        else:
            print(f" {c}: MISSING or Old Version")

    assert ok >= 4
    print(f" Replicated to {ok}/6 nodes")


def test_concurrent_writes():
    print("\n--- TEST 5: Concurrent Writes ---")

    def task(i):
        return write_key("test", f"v{i}")

    with ThreadPoolExecutor(max_workers=10) as ex:
        results = list(ex.map(task, range(20)))

    success = sum(1 for r in results if r and r["status"] == "ok")
    assert success >= 15

    d = read_key("test")
    assert d and d["value"].startswith("v")
    print(f" Concurrent writes OK (Success count: {success})")


def run_all_tests():

    if not wait_for_system():
        print("System not ready, aborting.")
        return

    try:
        test_basic_write_read()
        test_overwrite()
        test_multiple_keys()
        test_replication()
        test_concurrent_writes()
        print("\nALL TESTS PASSED")
    except AssertionError as e:
        print(f"\n  TEST FAILED: {e}")
    except Exception as e:
        print(f"\n  UNEXPECTED ERROR: {e}")


if __name__ == "__main__":
    run_all_tests()