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
    try:
        async with websockets.connect(URL) as ws:
            async for msg in ws:
                event = json.loads(msg)
                did = event.get("payload", {}).get("did", "")
                await producer.send("raw_events", key=did.encode(), value=msg.encode())
                count += 1
                if count % 1000 == 0:
                    print(f"Sent {count} events")
    finally:
        await producer.stop()

try:
    asyncio.run(main())
except KeyboardInterrupt:
    print("Stopped")