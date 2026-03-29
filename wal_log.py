#!/usr/bin/env python3
"""wal_log - Write-ahead log for crash recovery."""
import os, sys, json, struct, hashlib, time, argparse

HEADER_FMT = ">IQI"  # checksum, timestamp_ns, data_len
HEADER_SIZE = struct.calcsize(HEADER_FMT)

class WAL:
    def __init__(self, path):
        self.path = path
        self.f = open(path, "ab+")
        self.seq = self._count_entries()

    def _count_entries(self):
        count = 0
        try:
            with open(self.path, "rb") as f:
                while True:
                    hdr = f.read(HEADER_SIZE)
                    if len(hdr) < HEADER_SIZE: break
                    _, _, dlen = struct.unpack(HEADER_FMT, hdr)
                    f.read(dlen)
                    count += 1
        except FileNotFoundError:
            pass
        return count

    def append(self, operation, key, value=None):
        entry = json.dumps({"seq": self.seq, "op": operation, "key": key, "value": value}).encode()
        checksum = int(hashlib.crc32(entry)) & 0xffffffff
        ts = time.time_ns()
        header = struct.pack(HEADER_FMT, checksum, ts, len(entry))
        self.f.write(header + entry)
        self.f.flush()
        os.fsync(self.f.fileno())
        self.seq += 1
        return self.seq - 1

    def replay(self):
        entries = []
        with open(self.path, "rb") as f:
            while True:
                hdr = f.read(HEADER_SIZE)
                if len(hdr) < HEADER_SIZE: break
                checksum, ts, dlen = struct.unpack(HEADER_FMT, hdr)
                data = f.read(dlen)
                if len(data) < dlen:
                    print(f"Truncated entry at seq ~{len(entries)}", file=sys.stderr)
                    break
                actual = int(hashlib.crc32(data)) & 0xffffffff
                if actual != checksum:
                    print(f"Checksum mismatch at seq ~{len(entries)}", file=sys.stderr)
                    break
                entry = json.loads(data)
                entry["_ts"] = ts
                entries.append(entry)
        return entries

    def truncate(self):
        self.f.close()
        self.f = open(self.path, "wb+")
        self.seq = 0

    def close(self):
        self.f.close()

    def stats(self):
        size = os.path.getsize(self.path) if os.path.exists(self.path) else 0
        return {"entries": self.seq, "size_bytes": size, "path": self.path}

class RecoverableStore:
    def __init__(self, wal_path):
        self.wal = WAL(wal_path)
        self.data = {}
        self._recover()

    def _recover(self):
        entries = self.wal.replay()
        for e in entries:
            if e["op"] == "put":
                self.data[e["key"]] = e["value"]
            elif e["op"] == "delete":
                self.data.pop(e["key"], None)
        if entries:
            print(f"Recovered {len(entries)} entries, {len(self.data)} keys")

    def put(self, key, value):
        self.wal.append("put", key, value)
        self.data[key] = value

    def get(self, key):
        return self.data.get(key)

    def delete(self, key):
        self.wal.append("delete", key)
        self.data.pop(key, None)

    def checkpoint(self):
        snapshot = dict(self.data)
        self.wal.truncate()
        for k, v in snapshot.items():
            self.wal.append("put", k, v)

def main():
    p = argparse.ArgumentParser(description="Write-ahead log")
    p.add_argument("-f", "--file", default="/tmp/wal_test.wal")
    p.add_argument("--demo", action="store_true")
    args = p.parse_args()
    store = RecoverableStore(args.file)
    if args.demo:
        for i in range(100):
            store.put(f"k{i}", f"v{i}")
        store.delete("k50")
        print(f"WAL stats: {store.wal.stats()}")
        print(f"Get k42: {store.get('k42')}")
        print(f"Get k50: {store.get('k50')}")
        store.checkpoint()
        print(f"After checkpoint: {store.wal.stats()}")
    else:
        print("WAL REPL (put K V | get K | del K | checkpoint | stats | quit)")
        while True:
            try:
                line = input("> ").strip().split(maxsplit=2)
            except EOFError:
                break
            if not line: continue
            cmd = line[0]
            if cmd == "quit": break
            elif cmd == "put" and len(line) >= 3: store.put(line[1], line[2])
            elif cmd == "get" and len(line) >= 2: print(store.get(line[1]))
            elif cmd == "del" and len(line) >= 2: store.delete(line[1])
            elif cmd == "checkpoint": store.checkpoint(); print("Checkpointed")
            elif cmd == "stats": print(store.wal.stats())

if __name__ == "__main__":
    main()
