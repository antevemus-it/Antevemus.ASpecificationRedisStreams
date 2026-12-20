# Changelog

All notable changes to this package are recorded here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the package follows [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [1.0.3] - 2026-12-20

A PATCH release for the CI only. No change in `src/` nor in the tests.

### Changed

- **CI**: the test matrix runs PHP 8.2, 8.3, 8.4, 8.5 and 8.6 (8.5 and 8.6 added; the suite passes on PHP 8.5.14 and 8.6.1 with no change). The Quality workflow (mutation testing) runs on every push to `main` (each release is one) and by hand, instead of only by hand.

### Notes

- Suite: 144 tests with a Redis 7.4 server, none skipped, the same as in 1.0.2, on PHP 8.2.37, 8.3.37, 8.4.28, 8.5.14 and 8.6.1 (4 548 to 4 550 assertions from one run to another).

## [1.0.2] - 2026-12-15

predis 2 can no longer be installed: every 2.x release is affected by security advisories of predis, one of them critical (Redis command injection on cluster and replication connections, `PKSA-f9j7-4qg7-xnh7`), and Composer refuses them. This package now requires predis 3.8.1, the first release free of all the advisories published so far.

### Changed

- **Requires `predis/predis` `^3.8.1`** (was `^2.0`). Nothing of the public API changes.
- **The Quality workflow (mutation testing) no longer runs on a schedule**, only by hand before each release: the code does not change between releases.
- **The reason of a connection that could not open names `StreamInitException`.** predis 3 reports it as `Predis\Connection\Resource\Exception\StreamInitException`, outside `ConnectionException`, and the reason kept only the name of the class. It keeps the message again, which holds only the error of the socket and `scheme://host:port`, never a password: `Redis Streams did not confirm the batch of 1 message(s): StreamInitException: Connection refused [tcp://127.0.0.1:1].` (was `ConnectionException: ...` with predis 2).

### Tests

- `RedisCommandsTest::testAConnectionThatCouldNotOpenIsDescribedByItsClassAndItsMessage`.
- `RedisStreamsSourceTest::testADeadLetterOfAnotherGroupHidesNoneOfTheGroupAfterIt`: a dead letter of another group between two of the group, in the last page of the dead letter stream, hides neither. No test failed when `continue` turned into `break` there.
- Suite: 144 tests, 4 550 assertions with a Redis 7.4 server, on PHP 8.4.28 and on PHP 8.2 (95 tests are skipped without a server). Mutation testing with one thread: 383 mutants, 374 killed, 6 time-outs, 3 escaped (the two equivalent ones listed in `infection.json5` and the minimum idle time of the XCLAIM turned into 1 ms, which only a machine at rest kills); MSI 99.22%.

## [1.0.1] - 2026-11-18

The contract tests move to the public battery of the core: `antevemus/aspecification` 2.15.0 ships `Antevemus\ASpecification\Messaging\Testing\MessagingContractTestCase`, the contract battery of `IMessageTransport` and `IMessageSource` for every broker satellite (the union of the private batteries of the Redis Streams and RabbitMQ satellites), and this package now runs it against Redis instead of a copy of its own. The public API (`src/`) is unchanged, and so is its behaviour; the floor of the core rises to `^2.15`.

### Changed

- **Requires `antevemus/aspecification` `^2.15`** (was `^2.14`): the first version that ships the battery, so the suite of this package is tested against the contract of the core it installs. Nothing of `src/` uses an API added in 2.15.
- **Tests: the battery of the core.** `RedisStreamsContractTest` extends `MessagingContractTestCase` and answers `createBench()` with `RedisStreamsBench` (new, `tests/Support/`), an `IMessagingBench` over this package and the test server: a prefix of keys of its own per bench, deleted by `close()`; `successor()` waits past an idle time of 40 ms and returns another member of the group, which recovers by `XAUTOCLAIM` what the dead one held; `restarted()` opens the same member again, which claims its pending deliveries at once; `transportWithLostConnection()` is a transport over a port where nothing listens; `storeRaw()` writes an entry of another producer; `deadLetters()` reads the dead letter stream of the group. It runs the 22 scenarios of the battery against Redis (27 tests: the property sequence once per each of its 6 seeds, 150 steps each). How the battery works: [Writing a satellite](https://github.com/antevemus-it/Antevemus.ASpecification/blob/main/docs/en/messaging/writing-a-satellite.md).
- **Tests removed:** the private battery (`tests/Contract/MessagingContractTestCase.php`, 16 scenarios) and its run against the in-memory reference (`InMemoryContractTest`), since the core runs its battery against that reference; the property test (`tests/Property/MessagingPropertyTest.php`, 3 seeds × 150 steps), since the property sequence of the battery keeps its three seeds among six and adds lost connections, successors and handlers that fail twice; and their support (`BrokerFixture`, `RedisStreamsBroker`, `InMemoryBroker`, `Harness`, `CrashingOutbox`, `DyingSource`, `EffectLog`, `LostConnectionTransport`). The `Property` suite leaves `phpunit.xml.dist`. The battery of the core compares the order within an ordering key and the multiset of the rest; the order between keys, which the private battery also compared and the contract does not promise, is no longer asserted on deliveries. The global order of the writes across streams, a promise of this package, stays in the integration tests.
- **Tests added:** `RedisStreamsSourceTest::testTheDeliveriesGivenBackAreListedPastWhatIsKnownInTheirStream`: a delivery given back is listed (`XPENDING`) past the entries read and not handed out in its stream, and claimed again first; until now only a parallel mutation run (by a race between processes) caught the mutant that drops that count.

### Notes

- No change of `src/`, of the documentation of the API, nor of the behaviour against Redis: the battery of the core passed against Redis 7.4 at the first run.
- Suite: 142 tests, 4 548 assertions with a Redis 7.4 server, on PHP 8.4.27 and on PHP 8.2.34 (94 tests are skipped without a server): the battery of the core (27 tests), the integration tests of the transport (9) and of the source (46), the pure rules and the documentation. 1.0.0 had 152 tests and 3 947 assertions.
- Mutation testing over the whole `src/`, with one thread: 378 mutants, 370 killed, 6 time-outs, 2 escaped, both equivalent (listed in `infection.json5`); MSI 99.47% (1.0.0: 99.21%). The minimum scores stay at 98. The scheduled Quality workflow now runs Infection with one thread (`--threads=1`): with parallel threads the documentation blocks that talk to Redis share the keys of the default prefix, and a race between two processes killed mutants, so the score read higher than it is (99.74% for 1.0.1).

## [1.0.0] - 2026-11-15

The first release: the Redis Streams satellite of the messaging hook of `antevemus/aspecification` 2.14.0 (namespace `Antevemus\ASpecification\Messaging`). It requires the core `^2.14`, the release that added the hook, and `predis/predis` `^2`; no PHP extension is required.

### Added

- **`RedisStreamsTransport`** (final, implements `IMessageTransport`): `new RedisStreamsTransport(Predis\ClientInterface $redis, RedisStreamsTopology $topology = new RedisStreamsTopology())`, `getTopology()`. `send()` appends every message of the batch to the stream of its name, `<prefix>.<name>`, in one round trip, by one Lua script per message that increments the counter `<prefix>.seq` and appends the entry atomically (`XADD`, with `MAXLEN ~` when the topology caps the streams). Confirmed = Redis answered the id of the new entry, which is the broker id of the result. The entry holds `seq` (the global order of the writes), `message_id`, `name`, `ordering_key` and `tenant` (when the message has them) and `body`, the wire form of the core (`Message::toJson()`, with the tenant and the headers). A message Redis refused fails alone, with a reason that names the message, the stream and the error code of Redis; a connection that fails fails the whole batch with one reason.
- **`RedisStreamsSource`** (final, implements `IMessageSource`): `new RedisStreamsSource(Predis\ClientInterface $redis, string $group, array $messageNames, ?string $consumerName = null, RedisStreamsTopology $topology = new RedisStreamsTopology())`, `getGroup()`, `getConsumerName()` (default `<host>-<pid>`), `getStreams()`, `getTopology()`, `inFlightCount()`.
  - `declare(bool $fromStart = false)`: the consumer group on every stream (`XGROUP CREATE ... $|0 MKSTREAM`, a group that exists is kept), called by the first `receive()`.
  - `receive($max, $waitMs)`: the deliveries of a dead member idle longer than `recoverIdleMs` (`XAUTOCLAIM`, walking the pending entries of the group), the deliveries this member gave back or left unanswered (listed by `XPENDING`, claimed again by `XCLAIM`), the entries read and not yet handed out, and new entries (`XREADGROUP ... >`, blocking for at most `min($waitMs, maxBlockMs)` when there is nothing else), merged by the global order of the writes, the first `$max` handed out. Every stream is read far enough that no entry left behind can come before one handed out: the deliveries of an ordering key come in the order written, across the streams of several names, and a delivery given back comes again before any later delivery of its key.
  - The delivery count is the counter of Redis for the entry in the group (`XPENDING`); the broker id is `<stream>#<entry id>`.
  - `ack()` = `XACK`; `reject($requeue = true)` keeps the delivery pending in this member, to be claimed again first; `reject($requeue = false)` appends a dead letter to `<prefix>.dead` (the stream, the entry id, the group, the member, the delivery count, the reason cut at 2 000 characters, the message id, name, ordering key and tenant, the original body) and acknowledges the original, in one atomic Lua script. Answering a delivery that is not in flight here is a `MessagingException`.
  - `deadLetters(int $limit = 100)`: the dead letters of the group, oldest first.
  - What cannot be read back as a message is an invalid delivery, never dropped: a body that is not the wire form of format 1, an entry without `body`, an entry deleted while pending.
- **`RedisStreamsTopology`** (final): the `prefix` (default `aspec`, 1 to 64 characters of `[A-Za-z0-9_.:{}-]`, not ending with a dot), `maxLen` (default none), `recoverIdleMs` (default 60 000; `null` = no recovery) and `maxBlockMs` (default 5 000); `streamOf()`, `deadLetterStream()`, `sequenceKey()`.
- **`RedisStreamsException`** (final, a `MessagingException` of the core): the connection failed (the class of the exception of the client, and the message of a failed connection) or Redis refused (its error code only); never a value of a message.
- **Documentation** in `docs/en` and `docs/pt-BR` (Docs Kit format): Getting started, Delivery, order and failures, the three classes, Tests, Roadmap; the README of each language is an index whose only code is the Quick Start. Every one of the 7 PHP blocks per language is run by `DocumentationBlocksTest`, the five that talk to Redis against the test server.
- **CI**: `tests.yml` (PHP 8.2, 8.3 and 8.4 with a `redis:7.4-alpine` service, `composer validate --strict`, PHPUnit) and `quality.yml` (Infection over the whole `src/`, with the Redis service and a minimum MSI).

### Notes

- Uses only the public API of the core 2.14.0 (`IMessageTransport`, `TransportSendResult`, `IMessageSource`, `ReceivedMessage::of()/invalid()/decode()`, `Message`, `ProcessedMessage::assertConsumer()`, `MessagingException`); the core is not changed.
- Needs Redis 7.0 or later (`XAUTOCLAIM` reporting the deleted entries); tested on Redis 7.4. A Redis Cluster is not tested.
- Suite: 152 tests, 3 947 assertions with a Redis 7.4 server, on PHP 8.4.27 and on PHP 8.2.34 (85 tests are skipped without a server): the contract battery (16 scenarios) run against the in-memory broker of the core and against Redis with the same transcripts, the integration tests of the transport (9) and of the source (45), a property of 3 seeds × 150 steps against both brokers, the pure rules and the documentation.
- Mutation testing over the whole `src/`: 378 mutants, 374 killed, 1 time-out, 3 escaped, all equivalent (listed in `infection.json5`); MSI 99.21%.
