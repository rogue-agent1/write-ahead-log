#!/usr/bin/env python3
"""Write-ahead log — crash recovery for databases."""
import json, os, sys, time

class WAL:
    def __init__(self, path="/tmp/wal_demo.log"):
        self.path = path
        self.lsn = 0
        self.entries = []
    def append(self, txn_id, op, key, value=None):
        self.lsn += 1
        entry = {"lsn": self.lsn, "txn": txn_id, "op": op, "key": key, "value": value, "ts": time.time()}
        self.entries.append(entry)
        with open(self.path, "a") as f:
            f.write(json.dumps(entry) + "\n")
        return self.lsn
    def checkpoint(self):
        self.append("SYSTEM", "CHECKPOINT", "", None)
    def recover(self):
        if not os.path.exists(self.path): return []
        committed = set(); ops = []
        with open(self.path) as f:
            for line in f:
                entry = json.loads(line.strip())
                if entry["op"] == "COMMIT":
                    committed.add(entry["txn"])
                ops.append(entry)
        redo = [e for e in ops if e["txn"] in committed and e["op"] not in ("COMMIT", "CHECKPOINT")]
        return redo

class SimpleDB:
    def __init__(self):
        self.data = {}
        self.wal = WAL()
    def put(self, txn, key, value):
        self.wal.append(txn, "PUT", key, value)
        self.data[key] = value
    def delete(self, txn, key):
        self.wal.append(txn, "DELETE", key)
        self.data.pop(key, None)
    def commit(self, txn):
        self.wal.append(txn, "COMMIT", "")
    def recover(self):
        self.data.clear()
        for entry in self.wal.recover():
            if entry["op"] == "PUT": self.data[entry["key"]] = entry["value"]
            elif entry["op"] == "DELETE": self.data.pop(entry["key"], None)
        return self.data

if __name__ == "__main__":
    # Clean up
    try: os.unlink("/tmp/wal_demo.log")
    except: pass
    db = SimpleDB()
    db.put("T1", "name", "Alice"); db.put("T1", "age", "30"); db.commit("T1")
    db.put("T2", "name", "Bob")  # uncommitted
    db.put("T3", "city", "SF"); db.commit("T3")
    print(f"Before crash: {db.data}")
    # Simulate crash recovery
    db2 = SimpleDB()
    db2.wal.path = db.wal.path
    recovered = db2.recover()
    print(f"After recovery: {recovered}")
    print(f"T2 (uncommitted) lost: {'name' in recovered and recovered['name'] == 'Bob'}")
    os.unlink("/tmp/wal_demo.log")
