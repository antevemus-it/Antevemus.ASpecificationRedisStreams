# Roadmap

## Shipped

- **1.0.0:** `RedisStreamsTransport` (the hook out: one stream per message name, the global order of the writes, the approximate cap, a refused message failing alone and a lost connection failing the batch) and `RedisStreamsSource` (the hook in: one consumer group per consumer, the merge of the streams in the order written, a delivery given back before the later ones of its key, the dead letter stream, the recovery of a dead process, invalid deliveries never dropped), with `RedisStreamsTopology`, for the messaging hook of ASpecification 2.14.0.
- **1.0.1:** the contract of the hook is tested by the public battery of ASpecification 2.15.0 (`MessagingContractTestCase`, see [Writing a satellite](https://github.com/antevemus-it/Antevemus.ASpecification/blob/main/docs/en/messaging/writing-a-satellite.md)) run against Redis, instead of a private copy of it; the API is unchanged and the core is required at `^2.15`.
- **1.0.2:** requires predis 3.8.1, since every predis 2 release is affected by security advisories and Composer refuses them; the reason of a connection that could not open names `StreamInitException`, as predis 3 reports it.
- **1.0.3:** the CI also runs PHP 8.5 and 8.6; the suite passes on both with no change.

## On demand

Not planned; each one comes when a consumer needs it:

- [ ] Redis Cluster tested in the CI (today the keys of a hash-tagged prefix live in one slot, untested).
- [ ] A command-line tool for the dead letters: list, publish again, delete.
- [ ] A new consumer group created at a given entry id, besides the end and the start of the streams.
- [ ] A ready-made trimming of the dead letter stream by age.

The milestone view is in [ROADMAP.md](https://github.com/antevemus-it/Antevemus.ASpecificationRedisStreams/blob/main/ROADMAP.md).
