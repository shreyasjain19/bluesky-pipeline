import asyncio
import json
import os
import websockets
from aiokafka import AIOKafkaProducer

URL = ("wss://jetstream.us-east.bsky.network"
       "/xrpc/network.bsky.jetstream.subscribeEvents")
CURSOR_FILE = "data/cursor.txt"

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
    producer = AIOKafkaProducer(bootstrap_servers="localhost:9092", linger_ms=100)
    await producer.start()
    last_seq = load_cursor()
    pending = []
    count = 0
    delay = 1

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
                        payload = json.loads(msg).get("payload", {})
                        did = payload.get("did", "")
                        pending.append(await producer.send(
                            "raw_events", key=did.encode(), value=msg.encode()))
                        last_seq = payload.get("seq", last_seq)
                        count += 1
                        if count % 1000 == 0:
                            await checkpoint()
                            print(f"Sent {count} events")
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