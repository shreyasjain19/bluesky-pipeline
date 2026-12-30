2026-12-28: The live ingest averaged around 515 events/sec (range 478 to 604), 29,000 events over about 1 minute. One laptop, Kafka in Docker, all event types. First batch left out.
2026-12-29: restarted Spark during live ingest. 613,994 rows in bronze, 0 duplicates and 0 missing offsets between Kafka and storage.
2026-12-30: sent 1 broken test message, and it reached the dead letter topic with its reason.
2026-12-30: silver dedupe. 613,994 bronze rows, 613,984 unique events in silver, 10 repeats removed (about 0.002%), 0 lost.