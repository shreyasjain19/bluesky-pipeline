import asyncio
import os
import time

import websockets
from aiokafka import AIOKafkaProducer
from events import parse_event

URL = os.getenv(
    "JETSTREAM_URL",
    "wss://jetstream.us-east.bsky.network/xrpc/network.bsky.jetstream.subscribeEvents",
)
KAFKA_SERVERS = os.getenv("KAFKA_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "raw_events")
CURSOR_FILE = os.getenv("CURSOR_FILE", "data/cursor.txt")

def load_cursor():
    try:
        with open(CURSOR_FILE) as f:
            return int(f.read())
    except (FileNotFoundError, ValueError):
        return None

def save_cursor(seq):
    with open(CURSOR_FILE + ".tmp", "w") as f:
        f.write(str(seq))
    os.replace(CURSOR_FILE + ".tmp", CURSOR_FILE)

async def main():
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_SERVERS, linger_ms=100)
    await producer.start()
    last_seq = load_cursor()
    pending = []
    count = 0
    delay = 1
    last_time = time.monotonic()

    async def checkpoint():
        await asyncio.gather(*pending)  # wait until Kafka confirms
        pending.clear()
        if last_seq is not None:
            save_cursor(last_seq)

    try:
        while True:
            url = URL if last_seq is None else f"{URL}?cursor={last_seq}"
            try:
                async with websockets.connect(url) as ws:
                    print(f"Connected, resuming from {last_seq}")
                    async for msg in ws:
                        delay = 1
                        did, seq = parse_event(msg)
                        pending.append(await producer.send(TOPIC, key=did.encode(), value=msg.encode()))
                        if seq is not None:
                            last_seq = seq
                        count += 1
                        if count % 1000 == 0:
                            await checkpoint()
                            now = time.monotonic()
                            rate = 1000 / (now - last_time)
                            last_time = now
                            print(f"Sent {count} events ({rate:.0f} per second)")
            except (OSError, websockets.WebSocketException) as e:
                print(f"Connection problem: {e}")

            print(f"Retrying in {delay} seconds")
            await asyncio.sleep(delay)
            delay = min(delay * 2, 60)
    finally:
        await checkpoint()
        await producer.stop()

try:
    asyncio.run(main())
except KeyboardInterrupt:
    print("Stopped")