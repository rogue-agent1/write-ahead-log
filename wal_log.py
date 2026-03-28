#!/usr/bin/env python3
"""wal_log - Write-Ahead Log for crash recovery."""
import sys,os,json,time,struct
class WAL:
    def __init__(s,path="wal.log"):s.path=path;s.seq=0
    def append(s,op,key,value=None):
        s.seq+=1;entry={"seq":s.seq,"ts":time.time(),"op":op,"key":key,"value":value}
        with open(s.path,"a") as f:f.write(json.dumps(entry)+"\n")
        return s.seq
    def replay(s):
        entries=[]
        if os.path.exists(s.path):
            with open(s.path) as f:
                for line in f:
                    if line.strip():entries.append(json.loads(line))
        return entries
    def checkpoint(s,state):
        cp_path=s.path+".checkpoint"
        with open(cp_path,"w") as f:json.dump({"state":state,"seq":s.seq},f)
        open(s.path,"w").close()
    def recover(s):
        cp_path=s.path+".checkpoint";state={}
        if os.path.exists(cp_path):
            with open(cp_path) as f:data=json.load(f);state=data["state"];s.seq=data["seq"]
        for entry in s.replay():
            if entry["op"]=="set":state[entry["key"]]=entry["value"]
            elif entry["op"]=="del":state.pop(entry["key"],None)
            s.seq=max(s.seq,entry["seq"])
        return state
if __name__=="__main__":
    import tempfile;path=os.path.join(tempfile.mkdtemp(),"test.wal")
    wal=WAL(path);wal.append("set","name","Alice");wal.append("set","age","30");wal.append("del","age",None)
    state=wal.recover();print(f"Recovered state: {state}")
    wal.checkpoint(state);wal.append("set","city","NYC");state=wal.recover();print(f"After checkpoint + new op: {state}")
