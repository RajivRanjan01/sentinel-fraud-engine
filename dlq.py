"""Inspect one exact Kafka offset. Requires kafka-python."""
import argparse
import json
import urllib.request
from kafka import KafkaConsumer, TopicPartition

parser = argparse.ArgumentParser()
parser.add_argument("partition", type=int)
parser.add_argument("offset", type=int)
parser.add_argument("--replay-id")
args = parser.parse_args()
consumer = KafkaConsumer(bootstrap_servers="localhost:9092", enable_auto_commit=False,
                         auto_offset_reset="none", consumer_timeout_ms=5000)
tp = TopicPartition("transactions.dlq", args.partition)
consumer.assign([tp])
consumer.seek(tp, args.offset)
record = next(consumer, None)
consumer.close()
if not record or record.offset != args.offset:
    raise SystemExit("Offset unavailable")
event = json.loads(record.value)
print(event["transactionId"], "****" + event["cardId"][-4:], event["eventTimestamp"])
if args.replay_id:
    if args.replay_id != event["transactionId"]:
        raise SystemExit("Transaction mismatch")
    request = urllib.request.Request("http://localhost:8082/api/v1/transactions", record.value,
        {"Content-Type": "application/json", "Idempotency-Key": args.replay_id})
    with urllib.request.urlopen(request, timeout=15) as response:
        print(response.status)
