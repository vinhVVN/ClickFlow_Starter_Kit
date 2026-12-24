"""ETL13: send replay events with Kafka delivery ACKs."""
import argparse,json,sys,time
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from common.config_loader import load_config
from common.bronze import require
from replay_common import scope,descriptors,dev_messages,key,chunk_rows,RESERVED

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--config",required=True)
    p.add_argument("--batch-id",required=True)
    p.add_argument("--phase",required=True,choices=["first","second","all"])
    a=p.parse_args();cfg=load_config(a.config);s=scope(cfg,a.batch_id)
    require((s["dev"] and a.phase in ("first","second")) or
        (not s["dev"] and a.phase=="all"),"Wrong phase")
    from confluent_kafka import Producer
    from confluent_kafka.admin import AdminClient,NewTopic
    broker=cfg["kafka"]["bootstrap_servers"];topic=s["topic"]
    admin=AdminClient({"bootstrap.servers":broker})
    if topic not in admin.list_topics(timeout=15).topics:
        admin.create_topics([NewTopic(topic,num_partitions=int(cfg["kafka"]["partitions"]),
           replication_factor=1,config={"retention.ms":"604800000"})])[topic].result(30)
    producer=Producer({"bootstrap.servers":broker,"acks":"all","enable.idempotence":True,
                       "delivery.timeout.ms":120000,"linger.ms":10})
    ack=0;errors=[];offsets={}
    def delivery(err,msg):
        nonlocal ack
        if err:errors.append(str(err));return
        ack+=1
        k=str(msg.partition());o=msg.offset();r=offsets.setdefault(k,[o,o])
        r[0]=min(r[0],o);r[1]=max(r[1],o)
    rows=dev_messages(a.batch_id,a.phase) if s["dev"] else (
        row for d in descriptors(cfg) for row in chunk_rows(d))
    sent=0;t=time.monotonic()
    for row in rows:
        payload=json.dumps(row,ensure_ascii=False,separators=(",",":")).encode()
        while True:
            try:
                producer.produce(topic,key=key(row).encode(),value=payload,on_delivery=delivery)
                break
            except BufferError:producer.poll(.2)
        producer.poll(0);sent+=1
        require(not errors,"Delivery failed: "+str(errors[:1]))
        if not s["dev"] and sent%100==0:time.sleep(max(0,sent/1000-(time.monotonic()-t)))
    require(producer.flush(120)==0 and not errors and ack==sent and
        sent==(5 if a.phase=="first" else 3 if a.phase=="second" else RESERVED),"ACK/count mismatch")
    print("ETL13_ACK "+json.dumps(dict(scope=a.batch_id,phase=a.phase,topic=topic,
                    sent=sent,acked=ack,offset_ranges_inclusive=offsets)),flush=True)

if __name__=="__main__":main()
