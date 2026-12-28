import asyncio
import json
import websockets
from aiokafka import AIOKafkaProducer

URL = ("wss://jetstream.us-east.bsky.network"
       "/xrpc/network.bsky.jetstream.subscribeEvents")

async def main():
    producer = AIOKafkaProducer(bootstrap_servers="localhost:9092", linger_ms=100)
    await producer.start()
    count = 0
    delay = 1
    try:
        while True:
            try:
                async with websockets.connect(URL) as ws:
                    print("Connected")
                    async for msg in ws:
                        delay = 1
                        event = json.loads(msg)
                        did = event.get("payload", {}).get("did", "")
                        await producer.send("raw_events", key=did.encode(), value=msg.encode())
                        count += 1
                        if count % 1000 == 0:
                            print(f"Sent {count} events")
            except (OSError, websockets.WebSocketException) as e:
                print(f"Connection problem: {e}")

            print(f"Retrying in {delay} seconds")
            await asyncio.sleep(delay)
            delay = min(delay * 2, 60)
    finally:
        await producer.stop()

try:
    asyncio.run(main())
except KeyboardInterrupt:
    print("Stopped")