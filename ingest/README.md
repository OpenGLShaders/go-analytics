# Ingest Service

This is an analytics ingestion service. The main point of this service is to ingest analytics events at a very high rate, drop them onto a kafka bus, and then batch insert from kafka -> clickhouse for later analysis. 

The specification is such that we need to be able to ingest 8-10k events per second and upsert to a analytical database in realtime (~15s maximum delay), and then be able to query that data in realtime. This all needs to work on the lowest tier M5 Macbook Pro...because that's what I have, and I set the rules here : ) 



## Running: 

In project root:
```bash
docker compose up
```

In `ingest/`
```bash
go run .
```


