import time
from confluent_kafka import Producer
from common.config import load


def make_producer() -> Producer:
    k = load()["kafka"]
    p = k["producer"]
    return Producer({
        "bootstrap.servers": k["bootstrap"],
        "acks": p["acks"],
        "enable.idempotence": p["enable_idempotence"],
        "compression.type": p["compression"],        # TODO(tune)
        "linger.ms": p["linger_ms"],                  # TODO(tune)
        "batch.size": p["batch_size"],                # TODO(tune)
        "max.in.flight.requests.per.connection": p["max_in_flight"],
        "queue.buffering.max messages": 1_000_000,
    })


def send_line(producer: Producer, topic: str, line: str, source_file: str, on_err=None):
    """key = GLOBALEVENTID (same event -> same partition; enables dedup downstream)."""
    key = line.split("\t", 1)[0]
    headers = [("produced_at_ms", str(int(time.time() * 1000)).encode()), ("source_file", source_file.encode())]
    while True:
        try:
            producer.produce(topic, key=key, value=line, headers=headers, on_delivery=on_err)
            return
        except BufferError:        # local queue full -> backpressure
            producer.poll(0.1)
