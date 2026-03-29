#!/usr/bin/env python3
"""Write-ahead log for crash recovery and durability."""
import sys, os, struct, time, json, hashlib

class WALEntry:
    def __init__(self, seq, op, key, value=None, ts=None):
        self.seq = seq; self.op = op; self.key = key; self.value = value
        self.ts = ts or time.time()

    def serialize(self):
        data = json.dumps({"seq": self.seq, "op": self.op, "key": self.key, "value": self.value, "ts": self.ts}).encode()
        checksum = hashlib.crc32(data)
        return struct.pack(">I", len(data)) + struct.pack(">I", checksum) + data + b"\n"

    @staticmethod
    def deserialize(raw):
        d = json.loads(raw)
        return WALEntry(d["seq"], d["op"], d["key"], d.get("value"), d.get("ts"))

class WAL:
    def __init__(self, path="wal.log"):
        self.path = path; self.seq = 0; self.entries = []
        if os.path.exists(path): self._recover()

    def _recover(self):
        with open(self.path, "rb") as f:
            while True:
                header = f.read(8)
                if len(header) < 8: break
                length, checksum = struct.unpack(">II", header)
                data = f.read(length)
                if len(data) < length: break
                if hashlib.crc32(data) != checksum:
                    print(f"Corrupt entry at seq {self.seq}"); break
                f.read(1)  # newline
                entry = WALEntry.deserialize(data)
                self.entries.append(entry); self.seq = entry.seq + 1
        print(f"Recovered {len(self.entries)} entries from WAL")

    def append(self, op, key, value=None):
        entry = WALEntry(self.seq, op, key, value); self.seq += 1
        with open(self.path, "ab") as f: f.write(entry.serialize()); f.flush(); os.fsync(f.fileno())
        self.entries.append(entry); return entry

    def replay(self):
        state = {}
        for e in self.entries:
            if e.op == "SET": state[e.key] = e.value
            elif e.op == "DEL": state.pop(e.key, None)
        return state

    def checkpoint(self, state, checkpoint_path="checkpoint.json"):
        with open(checkpoint_path, "w") as f: json.dumps(state, f)
        with open(self.path, "wb") as f: pass
        self.entries = []; print(f"Checkpoint saved, WAL truncated")

    def stats(self):
        size = os.path.getsize(self.path) if os.path.exists(self.path) else 0
        return f"Entries: {len(self.entries)}, Size: {size} bytes, Seq: {self.seq}"

def main():
    print("=== Write-Ahead Log ===\n")
    wal = WAL("/tmp/test_wal.log")
    ops = [("SET","user:1","Alice"),("SET","user:2","Bob"),("SET","user:3","Charlie"),
           ("DEL","user:2",None),("SET","user:1","Alice Updated")]
    for op, key, val in ops:
        wal.append(op, key, val)
        print(f"  {op} {key} {val or ''}")
    state = wal.replay()
    print(f"\nState after replay: {state}")
    print(f"WAL stats: {wal.stats()}")
    os.unlink("/tmp/test_wal.log")

if __name__ == "__main__": main()
