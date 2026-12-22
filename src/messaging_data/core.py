"""Messaging + data patterns. By Aventure Cloud. Offline simulation."""
import heapq, itertools, time

class Queue:
    """Load leveling + competing consumers: each message to exactly one worker."""
    def __init__(self): self.items=[]; self.done=set()
    def put(self,msg): self.items.append(msg)
    def take(self):
        return self.items.pop(0) if self.items else None
    def ack(self,msg_id): self.done.add(msg_id)

class PubSub:
    """One published event, one copy per subscriber."""
    def __init__(self): self.subs={}
    def subscribe(self,name): self.subs[name]=[]
    def publish(self,event):
        for inbox in self.subs.values(): inbox.append(event)
        return len(self.subs)

class PriorityQueue:
    """Urgent first, with aging so low priority cannot starve forever."""
    def __init__(self, aging_after=3):
        self.heap=[]; self.seq=itertools.count(); self.waited=0; self.aging_after=aging_after
    def put(self,priority,msg): heapq.heappush(self.heap,(priority,next(self.seq),msg))
    def get(self):
        if not self.heap: return None
        # aging: after enough urgent jobs, serve the oldest low-priority item
        lows=[x for x in self.heap if x[0]>0]
        if lows and self.waited>=self.aging_after:
            item=min(lows,key=lambda x:x[1]); self.heap.remove(item); heapq.heapify(self.heap)
            self.waited=0; return item[2]
        prio,_,msg=heapq.heappop(self.heap)
        self.waited=self.waited+1 if prio==0 else 0
        return msg

class SequentialConvoy:
    """Strict order per key (account), parallel across keys."""
    def __init__(self): self.next_seq={}; self.held={}
    def offer(self,key,seq,msg):
        expected=self.next_seq.get(key,1)
        if seq!=expected:
            self.held.setdefault(key,{})[seq]=msg; return []
        out=[msg]; self.next_seq[key]=expected+1
        while self.next_seq[key] in self.held.get(key,{}):
            out.append(self.held[key].pop(self.next_seq[key])); self.next_seq[key]+=1
        return out

class ClaimCheck:
    """Big payload goes to object storage; the queue carries only a reference."""
    MAX_INLINE=1024
    def __init__(self): self.blobs={}; self._n=0
    def send(self,payload:bytes,ttl_seconds=300,now=None):
        now=time.time() if now is None else now
        if len(payload)<=self.MAX_INLINE:
            return {"inline":payload}
        self._n+=1; ref=f"blob-{self._n}"
        self.blobs[ref]=(payload,now+ttl_seconds)
        return {"claim_check":ref,"bytes":len(payload)}
    def redeem(self,ref,now=None):
        now=time.time() if now is None else now
        if ref not in self.blobs: return None
        payload,expiry=self.blobs[ref]
        return payload if now<=expiry else None

class AsyncJobs:
    """202 Accepted + status address; result when ready."""
    def __init__(self): self.jobs={}; self._n=0
    def submit(self,name):
        self._n+=1; jid=f"job-{self._n}"; self.jobs[jid]={"name":name,"status":"running","result":None}
        return 202,{"job":jid,"status_url":f"/jobs/{jid}"}
    def complete(self,jid,result):
        self.jobs[jid].update(status="done",result=result)
    def status(self,jid):
        return self.jobs.get(jid,{"status":"unknown"})

class EventSourcedAccount:
    """Append-only events; balance is a fold; snapshots speed replay. CQRS read view."""
    def __init__(self): self.events=[]; self.snapshot=(0,0)  # (event_count, balance)
    def append(self,kind,amount):
        self.events.append((kind,amount))
        if len(self.events)%3==0:
            self.snapshot=(len(self.events),self.balance())
    def balance(self):
        count,bal=self.snapshot
        for kind,amount in self.events[count:]:
            bal+=amount if kind=="deposit" else -amount
        return bal
    def balance_at(self,n):
        bal=0
        for kind,amount in self.events[:n]:
            bal+=amount if kind=="deposit" else -amount
        return bal

def materialized_view(orders):
    """Precomputed aggregate: pay once in background, read instantly."""
    view={}
    for region,amount in orders: view[region]=view.get(region,0)+amount
    return view

def inverted_index(docs):
    idx={}
    for doc_id,text in docs.items():
        for word in set(text.lower().split()):
            idx.setdefault(word,[]).append(doc_id)
    return idx

def search(idx,word): return sorted(idx.get(word.lower(),[]))

class IdempotentConsumer:
    def __init__(self): self.seen=set(); self.applied=[]
    def consume(self,msg_id,payload):
        if msg_id in self.seen: return "duplicate-ignored"
        self.seen.add(msg_id); self.applied.append(payload); return "applied"
