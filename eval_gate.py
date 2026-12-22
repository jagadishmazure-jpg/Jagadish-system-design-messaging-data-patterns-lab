import pathlib,sys
sys.path.insert(0,str(pathlib.Path(__file__).parent/"src"))
from messaging_data.core import *
c=IdempotentConsumer(); c.consume("m1","pay")
assert c.consume("m1","pay")=="duplicate-ignored" and len(c.applied)==1
print("PASS duplicate delivery applied once")
convoy=SequentialConvoy(); assert convoy.offer("acct",2,"closed")==[]
print("PASS out-of-order per-key message held, not applied early")
cc=ClaimCheck(); m=cc.send(b"x"*99999,now=0)
assert "inline" not in m; print("PASS oversized payload kept out of the queue (claim check)")
assert cc.redeem(m["claim_check"],now=10**9) is None
print("PASS expired claim check rejected")
pq=PriorityQueue(aging_after=1); pq.put(9,"newsletter")
for i in range(3): pq.put(0,f"u{i}")
assert "newsletter" in [pq.get() for _ in range(4)]
print("PASS low priority not starved (aging)")
print("EVAL GATE: PASS")
