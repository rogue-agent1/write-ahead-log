#!/usr/bin/env python3
"""Write-Ahead Log (WAL) implementation."""
import sys,json,os,time
class WAL:
    def __init__(self,path="/tmp/wal.log"):
        self.path=path;self.seq=0
        if os.path.exists(path):
            with open(path) as f:
                for line in f:
                    entry=json.loads(line)
                    self.seq=max(self.seq,entry['seq'])
    def append(self,op,key,value=None):
        self.seq+=1
        entry={'seq':self.seq,'ts':time.time(),'op':op,'key':key,'value':value}
        with open(self.path,'a') as f: f.write(json.dumps(entry)+'\n')
        return self.seq
    def replay(self):
        if not os.path.exists(self.path): return {}
        state={}
        with open(self.path) as f:
            for line in f:
                e=json.loads(line)
                if e['op']=='put': state[e['key']]=e['value']
                elif e['op']=='delete': state.pop(e['key'],None)
        return state
    def truncate(self,before_seq):
        if not os.path.exists(self.path): return
        kept=[]
        with open(self.path) as f:
            for line in f:
                e=json.loads(line)
                if e['seq']>=before_seq: kept.append(line)
        with open(self.path,'w') as f: f.writelines(kept)
def main():
    import tempfile
    p=os.path.join(tempfile.mkdtemp(),"test.wal")
    wal=WAL(p)
    wal.append('put','name','Alice')
    wal.append('put','age','30')
    wal.append('put','name','Bob')
    wal.append('delete','age')
    print(f"WAL entries: {wal.seq}")
    state=wal.replay()
    print(f"Replayed state: {state}")
    wal.truncate(3)
    state2=wal.replay()
    print(f"After truncate(3): {state2}")
    os.unlink(p)
if __name__=="__main__": main()
