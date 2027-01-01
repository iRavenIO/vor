# Vör

The ledger of Odin: it will keep the records of devices and of agent runs, sealed so that later changes can be found.

**It is being built. It takes no records yet.** The program starts, makes its tables and its receipt keys, begins the ledger, shows the public keys, and enrols, approves and retires senders. The rest of this page says what it is going to do.

## What it will do

- Take records from devices and runs, and check the chain and the seals of each one.
- Keep the bytes unchanged, and note what is missing as a record of its own.
- Give records out in a file that anybody can check without Odin.
- Make reports from the records for an audit.

[Saga](https://github.com/iRavenIO/saga) stays the place for daily work with traces. Vör is the evidence.

## What you need

- Go 1.27.
- `staticcheck`, for `make check`.
- To run the program: rqlite, Valkey, NATS with JetStream, a key service with the transit engine (OpenBao or Vault), and the program `odin` for settings. The development stack in [`dev/` of `odin`](https://github.com/iRavenIO/odin/tree/main/dev) has the stores.

## Build and run

```sh
make build
./bin/vor version
```

To run it against the development stack, clone [`odin`](https://github.com/iRavenIO/odin) beside this repository and start the stack with `../odin/dev/up.sh` (it uses Docker Compose). Then:

```sh
set -a; . ../odin/dev/stack.env; set +a
export ODIN_KEYSERVICE_TOKEN_FILE=../odin/dev/keyservice.token
bin/vor migrate
bin/vor query
```

| First argument | What it does |
|---|---|
| `ingest` | The one writer. It holds the receipt keys and is ready only when it can open them |
| `query` | Reads only. `GET /vor/v1/keys` gives the public receipt keys to anybody |
| `migrate` | Makes the tables, the stream of the queue, the first receipt keys and, when a trace store is set, the tables of the index. A second run changes nothing |
| `reindex` | Empties the index and builds it again from the first block. Run it by hand |
| `version` | Prints the release |

A service answers on `ODIN_HTTP_ADDR` (`:8080`), and on `ODIN_INTERNAL_ADDR` (`:8081`) with `/healthz`, `/readyz` and `/metrics`. It is ready when Odin's settings service has published the settings of Vör. `ingest` is ready only while its object store has passed its check, too; when it has not, the log says `object_store.not_ready` with the area in `code`, the code of the store in `error_kind` and its answer in `status`.

Boot settings: `ODIN_NAME`, `ODIN_BASE_URL`, `ODIN_TENANT_ID`, `ODIN_VOR_DB_URL`, `ODIN_CACHE_URL`, `ODIN_QUEUE_URL`, `ODIN_KEYSERVICE_URL`, and either `ODIN_KEYSERVICE_ROLE` or, for development, `ODIN_KEYSERVICE_TOKEN_FILE`. Optional: `ODIN_TRUSTED_PROXIES` (1) and `ODIN_LOG_LEVEL=debug`.

## Test

```sh
make check
make test
make itest
```

`make test` needs nothing else. `make itest` needs the development stack, with no tables of Vör in it: the tests make them and remove them. A workflow of its own feeds the reader of blocks with chance input: `go test -run "^$" -fuzz FuzzOpenBlock -fuzztime 60s -fuzzminimizetime 1x ./internal/ledger`, and the same with `FuzzEntries`.

`forms.txt` lists every form that Vör stores, with its number: the block, each kind of entry, each object, what the cache keeps of a head, and the batch. `writes.txt` lists the kinds of entry that this release writes. `make test` compares both with the code, and the release check of Odin compares them between two tags.

## The ledger

`ingest` writes the ledger: numbered blocks in the object store, `<tenant>/vor/ledger/000000000001.jsonl` and so on. The first line of a block is its header, signed with both receipt keys, and it names the block before it. The other lines are the entries. A block is written once, and only when its number is free, so several copies of `ingest` can run at once. After an hour without an entry there is a block with the entry `idle`.

The hash of a block is the value `prev` in the next one: SHA-384 over one zero byte and the header without its signatures. A header with a member that this version does not know is refused. No entry holds a text that a person typed: Vör writes only words of closed lists, numbers, hashes, ids that a machine made, and keys and signatures in base64. An entry that it does not know is hashed and counted like any other, and the log says how many there are.

When an object stands in the ledger that is not the block it should be, or the newest blocks are gone, Vör writes nothing more until it is put right. The first case raises the alert `vor.ledger.damaged`. A block that this copy has not read before and that says it was made by a newer version also stops the writing, with the log line `ledger.newer_version` and without the alert.

## The object store

Vör keeps its objects in two areas:

| Area | What is in it | Bucket |
|---|---|---|
| Sealed | `ledger/`, `seg/`, `fork/`, `key/`: each object is written once | `vor.store.sealed_bucket`, or that of the installation when it is empty |
| Working | `wait/`, `export/`, `who/`, `note/`: Vör also removes objects here | That of the installation |

Both use the same store and the same credentials. Set the sealed bucket before the first start: Vör does not move a ledger that is there, and in another bucket it finds none.

`ingest` checks two rules in each area, when it starts and when the settings of the store change:

- **No old versions.** The bucket must be one that never had versions switched on. Vör deletes a stream by destroying its data keys, and a bucket with versions would keep the old keys. Object Lock needs versions, so it is not supported yet.
- **Conditional writes.** The store must refuse a second write of one name when it is asked to. To see this, `ingest` writes a small object under `probe/` and removes it.

At the start it waits until both areas answer, and ends with an error that names the area, the bucket and the rule when one breaks a rule. When it learns of it later, it writes nothing more into either area, and the log names the area.

Each stream has a data key for each month, sealed by the key service under `odin-vor-streams`. A key object names its owner, its ledger, its stream and its month, and opens under its own name only. A segment names its own path and that of its key object.

## The persons

The ledger can never forget, so it holds no id and no name of a person. A person or a key stands in it as a reference, `vp_` and 26 random characters, with a commitment: the hash of the id, the kind, the name as shown that day and 32 random bytes. The commitment stands in the ledger before the first act of the reference, and there is a new one when the name changes.

What was hashed is the opening. It lies beside the ledger, sealed by the key service under `odin-vor-persons`, as `<tenant>/vor/who/<ref>/<number>-<first 16 characters of the hash>.who`. Vör writes it before the commitment and never changes it. The hash is that of a block: SHA-384 over one zero byte and the opening, so an ordinary tool can check it.

A person is erased by an entry `tombstone` with the reference. Vör then destroys the openings and the row that finds the person, and `ingest` does it again at its start and each minute, so that an older copy of the store or of the database brings nobody back. It destroys nothing because a table says so: it reads the tombstone in the ledger first. When the same person acts again, there is a new reference, and nothing joins the two. Nothing but a tombstone ends a reference: when an older database has lost the row that finds a person, `ingest` makes it again from the opening. An opening whose commitment never came into the ledger is removed after a day, once the whole ledger was read for it. Without an opening the ledger is still whole: the actor is only not opened.

| Alert | What it says |
|---|---|
| `vor.persons.differ` | An opening does not match its commitment |
| `vor.persons.missing` | An opening is gone and its reference has no tombstone: somebody removed it outside Vör |

An opening proves the name that Vör committed to on the day of the act, and that nobody changed it since. It does not prove who it was: Vör wrote the entry from the token that it was shown, and whoever holds the receipt keys of Vör can write an entry with any name. Only records outside Vör stand against that.

## The senders

A sender is one writer of records: a device of a user, or a service. Before Vör takes a record, the sender shows that it holds its two keys, and a member approves it.

1. `POST /vor/v1/ingest/challenges` gives a nonce.
2. The sender signs a key statement with both keys. It names the installation, the device, the keys and the nonce. `POST /vor/v1/ingest/senders` takes it, and the sender is `pending`.
3. A member with `vor.senders.write` compares the key ids and approves: `POST /vor/v1/acts/senders/{id}/approve`. With `vor.senders.auto_approve` this happens at once.
4. `POST /vor/v1/acts/senders/{id}/retire` ends a sender for good. The reason is kept sealed beside the ledger, as `note/<id>.note`, and the entry holds only its hash with a salt.

Each act is an entry `sender` in the ledger. The tables are a copy of these entries. Each header names the digest `senders`: SHA-384 over one zero byte and a canonical JSON list, sorted by `device_id`, with `device_id`, `id`, `owner`, `sort`, `state`, `key_ids` (sorted), `block` (of the enrolment), and `class` and `previous` where there is one. `ingest` begins with the tables only when they have the digest of the header that they stand at. Each minute it compares every row. When a row differs, it raises `vor.senders.differ`, takes no request that needs a sender, and writes the tables again from the whole ledger. When the tables know a block that the store does not hold, it raises the same alert, answers `503 ledger_behind` and writes nothing, neither the ledger nor the tables: a block may be lost, and a person has to look.

The events `odin.vor.sender.enrolled`, `.approved` and `.retired` hold ids only. An event can come more than once, always with the same id. A sender that waits a day for its approval raises `vor.sender.pending`.

`POST /vor/v1/ingest/senders/{device_id}/heads` says where streams stand: the last record that an entry `segment` names. The ledger alone decides it. `ingest` holds the heads of the blocks that it has read, and reads older blocks when somebody asks for a stream that they do not name, down to the block that enrolled the sender. The cache keeps, for 30 days, in which block a head stands, so that a start reads less. Such a hint counts only with the tag of a copy of Vör, and only when its blocks are those of the ledger. The key of the tags is sealed by the key service under `odin-vor-streams`. When an old block that is needed cannot be read, `ingest` raises `vor.ledger.unreadable`.

## The batches

`POST /vor/v1/ingest/batches` takes one stretch of one run, and answers with a receipt for the records that a seal covers. A record counts as held only when a receipt names it. After any other answer the sender keeps the record and sends it again.

The body is `application/x-ndjson`, read as bytes and never repaired. Every line ends with one line feed.

1. The header: `{"schema":"vor-batch/v1","device_id","stream","record_schema":"aviary-event/v1","first","records","seals"}`.
2. `records` lines, each the stored bytes of one record, in order from `first`.
3. `seals` lines, each `{"schema":"aviary-seal/v1","bytes":"<base64>"}`.

What Vör checks, in this order, and what it answers:

| Check | Answer |
|---|---|
| The body is at most `vor.ingest.max_batch_mb` (8 MiB), with at most 5,000 records of 32,768 bytes and 16 seals of 65,536 bytes | `413 batch_too_large`, before a record is read |
| The body has the form above, and the stream is a run | `422 batch_refused`, reason `form` or `schema` |
| The caller owns the sender | `404 sender_not_found` |
| The sender is approved | `409 sender_pending`, `409 sender_retired` |
| At most 120 batches a minute for a sender | `429 rate_limited` |
| Each record names the sender, the run, its number and the hash of the record before it | `422 batch_refused`, reason `form`, `envelope` or `link`, with `seq` |
| Each seal has both signatures of the sender's keys, names the sender and the run, and the record at its number has its hash. A seal may be that of the record before the batch | `422 batch_refused`, reason `seal` or `hash` |
| The first record follows the held head, or the end of a stretch that waits | `409 stream_gap` with `details.have`, or `422 batch_refused`, reason `link` |
| What waits stays within the limits of the stream and of the sender | `413 batch_too_large`, reason `waiting` |

Then Vör writes the records up to the newest seal of the batch as one sealed segment, enters it in the ledger as an entry `segment`, and answers `200` with `held` (the held head of the stream now) and `receipt`: the signed header of the block, the hashes of all its entries and the caller's own entries. After `422` nothing of the batch is held.

### Records that wait for a seal

The stretch between two seals can be longer than one batch. So the records behind the newest seal of a batch, and a batch without a seal, **wait**: the answer counts them in `waiting`, and no receipt names them. The sender keeps them until a receipt does.

- A waiting stretch is an object under `wait/<device_id>/<stream>/`, in the form of a segment. No entry of the ledger ever names it.
- The next batch may follow the held head or the end of a waiting stretch. `409 stream_gap` names both in `details.have`: `seq` and `hash` of the held head, and `waiting`, how far the waiting records reach. The heads route answers `waiting` for each stream too.
- When a batch brings the seal, Vör finds the waiting stretches that link the held head to that batch, checks every record again, writes them anew as segments under `seg/`, and enters them with the segment of the batch in one block. The one receipt covers all of them. Then it removes the waiting objects.
- Two stretches that say different things of the same records both wait. The seal decides, and the other one ages out.
- A waiting stretch is removed after 7 days (the gauge `vor_waiting_aged_total` counts these). Only `ingest` removes, and only under `wait/`. When the remover meets the batch with the seal, that batch answers `409 stream_gap`, and the sender sends the stretch again from the held head.
- What may wait: `vor.ingest.max_waiting_mb` (256 MiB) and 900 stretches for one stream, `vor.ingest.max_waiting_sender_mb` (1,024 MiB) and 4,096 stretches for one sender.

The entry names the sender, the stream, `first`, `last`, the `head`, the object and its two hashes, the `key` object that opens it, and the number and the time of the seal. It has `ahead` when the time of the seal is more than 10 minutes before that of Vör, and `class` when the class of the sender is not `default`.

When a store is away the answer is `503 store_unavailable` with `Retry-After`, or `503 key_service_unavailable`. After 5 minutes of it `vor.ingest.refusing` is raised, and the next held batch ends it. This version does not take a stretch that begins at or below the held head: it answers `503 store_unavailable` with `details.store` `repeats`.

Two copies can take the same stretch at once. The ledger enters one. The object of the other stays in the store, and no entry names it. The same is so for a segment that was written anew when its waiting stretch was removed in that moment: the gauge `vor_segments_orphaned_total` counts these, and 100 of one day raise `vor.segments.orphaned`.

## The index

Lists and searches need an index. The truth stays in the object store: the index is built from the ledger and the segments, and it can be thrown away and built again. Nothing decides from the index whether an object may be removed.

The index lives in the trace store of the installation (ClickHouse), in the database of Vör. Without a trace store there is no index, and Vör takes batches all the same. It has four tables, and each replaces a row with the same key, so indexing a block twice has the effect of once.

| Table | What a row is |
|---|---|
| `records` | A record: sender, stream, sequence, the first 16 bytes of its hash, its time, kind, origin and outcome, and the block that holds its segment |
| `segments` | An entry `segment` with its members, and its block |
| `streams` | A stream: first and last time, last sequence, count of records, state |
| `ledger` | An entry of any kind: block, place in the block, time, kind, sender, stream |

From a record the index takes the time and three words of closed lists. A value that is no such word is left out, so no column holds content. A record of another schema is indexed by its sequence and its hash alone.

`ingest` indexes the blocks in order: when the command `odin.cmd.vor.index` says that a block was written, and each minute without being asked. The entries of a block are written last, so the highest block in `ledger` is the highest block that is wholly indexed. When the index stays behind for five minutes, the alert `vor.index.behind` is raised; it ends when the index has caught up. A segment that cannot be opened, because its key was destroyed or its object is gone, is indexed without its records, and `vor_index_segments_unread_total` counts it.

For the head of a stream that is neither in memory nor in the cache, the index points to the newest block with an entry that names the stream. The head itself is read from that block of the ledger, and it counts only when the object store holds no newer segment of the stream. Otherwise the ledger is read, as without an index.

`vor reindex` empties the four tables and builds them again from block 1. Every table is then what it was.

## The settings in the ledger

`vor.backup.keep_days` says how long copies are kept, and so how long deleted content can come back. Only the owner changes it. Each change is an entry `setting` of the ledger with the name, the old and the new value, and `by`.

`ingest` compares the value of the setting with the value that the ledger has: at its start, after each change and each minute. So a change that was made while no copy ran is entered too. The ledger takes an entry only when it begins at the value that the ledger has, so of several copies one enters a change. The table `vor_setting_entered` is a copy of the newest entry of each setting.

`by` is the reference of a person when Odin told this copy who changed the setting. It is `{"kind":"system"}` for a change by a key, for a change that no copy heard of, and when two changes came so close together that only the last value was seen. No other setting gives an entry.

## The clock

A receipt carries the time of Vör's own clock. `vor.time.sources` names one to four time servers by their full names, and `ingest` asks each of them itself: at its start, each hour and when the setting changes. It changes no clock. The middle one of the answers counts: within `vor.time.max_offset_ms` (1,000) the state is `synced`, beyond it `off`. With no source, or when none answers, it is `unknown`.

The state is an entry `clock` of the ledger, with the sources that answered and how far each was from the clock of that copy, in microseconds: at the start, once a day, and when the state changes. `vor.clock.off` is raised while the state is `off`, and `vor.clock.unknown` after an hour without an answer while sources are set.

Batches are taken in every state. A ledger that stops loses records, and the entry says what the time was worth. A name of one label is no source: the names stand in the ledger, so only full host names are taken.

## The receipt keys

Vör signs with two keys, ML-DSA-87 and ECDSA P-384. `migrate` makes them. The private parts are kept in the database, sealed by the key service under `odin-vor-receipt`, and `ingest` opens them into its memory. Each names its ledger, its epoch and its algorithm, and opens for nothing else. They are never in a file, a variable of the environment or a log. If the key service loses its key, they cannot be opened again.

## Part of Odin

Odin is a back end for AI agents that you run yourself: sign-in, a gateway to models, traces, and encrypted data for each person. Those parts work today. See [odin.iraven.io](https://odin.iraven.io). The charts are in [`asgard`](https://github.com/iRavenIO/asgard).

The parts of Odin have names from the old stories of the North. Vör is the goddess from whom nothing can be hidden.

## Licence

Apache License 2.0. See [LICENSE](LICENSE).
