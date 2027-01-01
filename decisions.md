Using Jetstream v2 to send the Bluesky events. Seq is the bookmark number where if program crashes thats where to resume from. The parser has to handle events that have no record.
If the connection drops, the ingestor retries and waits longer after each failure, up to 60 seconds. Events sent while it's disconnected are still lost until I add resume.
Using Seaweed instead of MiniIO as they stopped publishing free docker images.
Spark keeps a checkpoint of what it has read, so after a restart it continues from there without losing or double saving rows.
The stream includes events from other apps and not just Bluesky. Silver keeps them all, and the gold tables will filter by collection.
Events that can't be read or are missing key fields go to a dead letter topic with a reason, so nothing will dissapear silently.
Silver removes repeats using seq with a 10 minute watermark. This keeps memory use low, but very late events or repeats could slip past it.
The posts table is built from the silver events table, so it starts from data with repeats already removed. Hashtags are lowercased so the same tag isn't counted twice.
The live counts don't remove any repeats, so they're close estimates. The silver tables are the exact version. Trending tags should count unique accounts, so one account can't dominate.
## Idempotent upserts for the hot path
Spark can rerun a batch after a failure, so the Postgres writes use ON CONFLICT DO UPDATE and overwrite each window's total instead of adding to it. I tested this by replaying all of Kafka twice and the totals matched. The limit is that the hot path doesn't dedupe by seq, so if the same event is in Kafka twice it gets counted twice. Silver is the deduplicated source of truth.