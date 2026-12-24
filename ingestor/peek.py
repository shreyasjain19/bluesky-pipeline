import asyncio
import websockets

URL = ("wss://jetstream.us-east.bsky.network"
       "/xrpc/network.bsky.jetstream.subscribeEvents")

async def main():
    async with websockets.connect(URL) as ws:
        with open("data/sample.jsonl", "w", encoding="utf-8") as f:
            for i in range(5000):
                msg = await ws.recv()
                f.write(msg + "\n")
                if i < 5:
                    print(msg)
    print("Done, saved 5000 events")

asyncio.run(main())