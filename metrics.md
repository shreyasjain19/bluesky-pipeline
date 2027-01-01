2026-12-28: The live ingest averaged around 515 events/sec (range 478 to 604), 29,000 events over about 1 minute. One laptop, Kafka in Docker, all event types. First batch left out.
2026-12-29: restarted Spark during live ingest. 613,994 rows in bronze, 0 duplicates and 0 missing offsets between Kafka and storage.
2026-12-30: silver dedupe. 613,994 bronze rows, 613,984 unique events in silver, 10 repeats removed (about 0.002%), 0 lost.
2026-12-30: 57,772 posts in the silver posts table, out of 613,984 events (about 9%).
2027-01-01: found one account sending 62,922 posts in one minute. Confirmed they were creates, not duplicates.
## 2027-01-01: Hot path replay test
- Setup: local Docker Compose (Kafka, Spark, Postgres), ingestor stopped, two replays from earliest Kafka offset with new checkpoints
- Result after both runs (identical): 1,753 metric rows, 1,058,894 events, 24,021 hashtag rows, 29,835 tag uses, 27,107 summed accounts