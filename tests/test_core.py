from messaging_data.core import *
def test_competing_consumers_unique():
    q=Queue(); [q.put(i) for i in range(4)]
    assert len({q.take() for _ in range(4)})==4
def test_queue_empty():
    assert Queue().take() is None
def test_pubsub_every_subscriber():
    ps=PubSub(); ps.subscribe("a"); ps.subscribe("b"); assert ps.publish("e")==2
    assert ps.subs["a"]==["e"] and ps.subs["b"]==["e"]
def test_priority_urgent_first():
    pq=PriorityQueue(); pq.put(5,"low"); pq.put(0,"urgent"); assert pq.get()=="urgent"
def test_priority_aging_prevents_starvation():
    pq=PriorityQueue(aging_after=2); pq.put(5,"newsletter")
    for i in range(3): pq.put(0,f"u{i}")
    assert "newsletter" in [pq.get() for _ in range(4)]
def test_convoy_holds_out_of_order():
    c=SequentialConvoy(); assert c.offer("a",2,"second")==[]
    assert c.offer("a",1,"first")==["first","second"]
def test_convoy_parallel_keys():
    c=SequentialConvoy(); assert c.offer("a",1,"a1")==["a1"] and c.offer("b",1,"b1")==["b1"]
def test_claim_check_large():
    cc=ClaimCheck(); m=cc.send(b"x"*5000,now=0); assert "claim_check" in m and cc.redeem(m["claim_check"],now=10)==b"x"*5000
def test_claim_check_small_inline():
    assert ClaimCheck().send(b"hi",now=0)=={"inline":b"hi"}
def test_claim_check_expired():
    cc=ClaimCheck(); m=cc.send(b"x"*5000,ttl_seconds=10,now=0)
    assert cc.redeem(m["claim_check"],now=100) is None
def test_async_202_and_status():
    j=AsyncJobs(); s,b=j.submit("export"); assert s==202 and j.status(b["job"])["status"]=="running"
    j.complete(b["job"],"ok"); assert j.status(b["job"])["result"]=="ok"
def test_event_sourcing_balance_and_history():
    a=EventSourcedAccount(); a.append("deposit",1000); a.append("withdraw",300)
    assert a.balance()==700 and a.balance_at(1)==1000
def test_snapshot_taken():
    a=EventSourcedAccount()
    for _ in range(3): a.append("deposit",10)
    assert a.snapshot==(3,30) and a.balance()==30
def test_materialized_view():
    assert materialized_view([("n",1),("n",2),("s",5)])=={"n":3,"s":5}
def test_inverted_index_search():
    idx=inverted_index({"d1":"red apples","d2":"green pears"})
    assert search(idx,"apples")==["d1"] and search(idx,"missing")==[]
def test_idempotent_consumer():
    c=IdempotentConsumer(); assert c.consume("m1","x")=="applied"
    assert c.consume("m1","x")=="duplicate-ignored" and c.applied==["x"]
