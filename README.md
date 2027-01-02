# Vör

The ledger of Odin: it keeps the records of devices and of agent runs, sealed so that later changes can be found.

**It is being built, and there is no release yet.** What this page describes works, and [the proof](#the-proof) shows the main path with the real programs.

## What it does

- It takes records from devices and runs, and checks the chain and the seals of each one.
- It keeps the bytes unchanged, and names what is missing or damaged.
- It gives records out in files that anybody can check without Odin, with `vor-verify`.
- It deletes a stream when its owner asks for it or its time is over, and the ledger says so.

Reports for an audit are still to come.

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
| `ingest` | The one writer. It holds the receipt keys, and takes nothing while it cannot open them |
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

### The proof

```sh
make proof
```

It needs the development stack too. It builds `vor`, `vor-verify`, `vor-send` and Aviary's `aviary-verify`, starts `vor ingest` and `vor query`, and goes the whole way of a log:

1. A sender enrols and is approved. It sends a run of 2,000 records in 5 batches and its installation log, and every answer has a receipt.
2. The run is exported. `vor-verify` says `proven` with the ids of the keys and `fits together` without them, and `aviary-verify` passes the same file.
3. `vor reindex` builds the index again, and the same lists give the same answers.
4. The run is deleted. Its content cannot be read, and `vor-verify ledger` passes the whole ledger and names the tombstone.
5. 1,000 lines are piped into `vor-send`. Each record has a receipt, and `vor-verify` says `proven` of the exported stream. The last line is the end of a run with the digest of its journal, and a changed journal is found.

It prints one line for each step that held, and ends with 0 only when all five did. To check an export by hand, see [`vor-verify`](#checking-the-files-without-odin).

`forms.txt` lists every form that Vör stores, with its number: the block, each kind of entry, each object, what the cache keeps of a head, and the batch. `writes.txt` lists the kinds of entry that this release writes. `make test` compares both with the code, and the release check of Odin compares them between two tags.

### What it costs

[docs/measurements.md](docs/measurements.md) says what a signature, a batch and 100,000 records cost on one machine. `make measure` writes the page again, with the real programs against the development stack. It is run by hand and takes about three minutes.

## The ledger

`ingest` writes the ledger: numbered blocks in the object store, `<tenant>/vor/ledger/000000000001.jsonl` and so on. The first line of a block is its header, signed with both receipt keys, and it names the block before it. The other lines are the entries. A block is written once, and only when its number is free, so several copies of `ingest` can run at once. After an hour without an entry there is a block with the entry `idle`.

The hash of a block is the value `prev` in the next one: SHA-384 over one zero byte and the header without its signatures. A header with a member that this version does not know is refused. No entry holds a text that a person typed: Vör writes only words of closed lists, numbers, hashes, ids that a machine made, and keys and signatures in base64. The one exception is the name of a [retention class](#retention-classes), a short word that the owner chooses. An entry that it does not know is hashed and counted like any other, and the log says how many there are.

When an object stands in the ledger that is not the block it should be, or the newest blocks are gone, Vör writes nothing more until it is put right. The first case raises the alert `vor.ledger.damaged`, the second `vor.ledger.behind`. A block that this copy has not read before and that says it was made by a newer version also stops the writing, with the log line `ledger.newer_version` and without the alert.

An older copy of the object store that somebody puts back is a whole ledger, and nothing in it says that the newest part is gone. So three places outside the store know the newest block:

- The database: the table `vor_mark`, written at most once a minute.
- The cache: the newest signed header, written with each block.
- The senders. A sender may send the newest signed header that it holds, as it stands in a receipt, in base64 as `known`: in the first line of a batch or in the request for its heads.

A header counts only when the receipt keys of its epoch signed it. Any other is ignored, with the log line `ledger.known_ignored`, and the gauge `vor_ledger_known_ignored_total` counts it. When the store lacks a block that one of the three names, or holds another one at its number, every batch gets `503 ledger_behind` and no copy writes. The table `vor_later_head` keeps what was found missing, so every copy stops, not only the one that a sender spoke to. Vör opens by itself once the missing blocks are in the store again.

### When the newest part is lost for good

The owner accepts the loss with `POST /vor/v1/acts/ledger/restore`. It needs `vor.ledger.restore`, which only the owner has, and it cannot be taken back. First look for the missing blocks in every copy of the store: what this act gives up does not count any more, even when it is found later.

Then, in this order:

1. The next block begins a new epoch with an entry `epoch`. Its reason is `restored`, and it says who accepted the loss (`by`), every later block that Vör knew of (`behind`), and every object at the next numbers that is no block (`skipped`, with its SHA-384). Nothing is removed from the ledger. Numbers are used again, so a block is named by its epoch and its number together.
2. Each copy of `ingest` begins again by itself. The tables that copy the ledger are emptied and made again. The index too, and until then a stream is looked up in the ledger, which takes longer.
3. The deletions are carried out again. A tombstone that is still there destroys the data keys that came back. One that was lost is written anew, with the same cause and the hash of the same reason, on the word of the owner who accepted the restore. Until each was tried once, batches and heads get `503`. A stream with such a deletion stays closed for readers.
4. The senders ask for their heads and send again what the ledger no longer holds.

Look at these limits before you accept:

- When the database was put back too, a deletion that it does not know is not carried out again. The owner has to delete that stream once more.
- When a hold or a class that had ended stands again, it can refuse a deletion. The log line `deletions.again_refused` says so, and Vör tries each minute.
- What no sender still has is lost.

| Answer | Meaning |
|---|---|
| `409 ledger_not_behind` | The store holds every block that Vör knows of. There is nothing to accept |
| `409 ledger_damaged` | A block is missing below others, or more than 1,000 objects in a row are no blocks. Only the missing objects can put that right |

The event `odin.vor.ledger.restored` tells it, with the epoch and the block.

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

The ledger can never forget, so it holds no id and no name of a person. A person or a key stands in it as a reference, `vp_` and 26 random characters, with a commitment: the hash of the id, the kind, the name as shown that day and 32 random bytes. The commitment stands in the ledger before the first act of the reference.

What was hashed is the opening. It lies beside the ledger, sealed by the key service under `odin-vor-persons`, as `<tenant>/vor/who/<ref>/<number>-<first 16 characters of the hash>.who`. Vör writes it before the commitment and never changes it. The hash is that of a block: SHA-384 over one zero byte and the opening, so an ordinary tool can check it.

A person is erased by an entry `tombstone` with the reference. Vör then destroys the openings and the row that finds the person, and `ingest` does it again at its start and each minute, so that an older copy of the store or of the database brings nobody back. It destroys nothing because a table says so: it reads the tombstone in the ledger first. When the same person acts again, there is a new reference, and nothing joins the two. Nothing but a tombstone ends a reference: when an older database has lost the row that finds a person, `ingest` makes it again from the opening. An opening whose commitment never came into the ledger is removed after a day, once the whole ledger was read for it. Without an opening the ledger is still whole: the actor is only not opened.

### The name

The token that Vör sees holds no name. So when Vör makes an opening, it asks Heimdall once, with a service key of its own: for a person `GET /heimdall/v1/users/{id}` (scope `heimdall.users.read`), of whose answer it uses only `display_name`, and for a key `GET /heimdall/v1/keys/{id}/name` (scope `heimdall.keys.name.read`). The owner writes the key into the sealed setting `vor.heimdall.service_key`. Give it these two scopes and no other.

An act never waits for a name. Without a service key, or when Heimdall does not answer, the opening has no name. `ingest` then asks again each minute, and writes a new opening with the name and its commitment. The older opening stays as it was. Somebody whom Heimdall does not know, or who has no name, is asked for again a day later. Somebody who was erased is not asked for.

An opening holds the name of the day it was made. A later name in Heimdall makes no new opening, and an act of somebody whose name is known asks Heimdall for nothing. The name stands in the sealed opening and nowhere else.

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

Each act is an entry `sender` in the ledger. The tables are a copy of these entries. Each header names the digest `senders`: SHA-384 over one zero byte and a canonical JSON list, sorted by `device_id`, with `device_id`, `id`, `owner`, `sort`, `state`, `key_ids` (sorted), `block` (of the enrolment), `class` and `previous` where there is one, `next` and `next_from` while the sender has or had a move to another class, and `past` once its keys changed: each former key by its id, with `key_id` and `until`. `ingest` begins with the tables only when they have the digest of the header that they stand at. Each minute it compares every row. When a row differs, it raises `vor.senders.differ`, takes no request that needs a sender, and writes the tables again from the whole ledger. When the tables know a block that the store does not hold, it raises the same alert, answers `503 ledger_behind` and writes nothing, neither the ledger nor the tables: a block may be lost, and a person has to look.

The events `odin.vor.sender.enrolled`, `.approved`, `.retired`, `.forked` and `.keys_changed` hold ids only. An event can come more than once, always with the same id. A sender that waits a day for its approval raises `vor.sender.pending`.

**New keys.** A sender changes its keys with `POST /vor/v1/ingest/senders/{device_id}/keys` and the body `{"statement"}`. The key statement lists the new keys, names the old ones in `previous`, and is signed by both pairs. With one pair alone it is `422 statement_refused`, and so is one that brings back a key that the sender had before. From the block of that change on, only a seal of the new keys brings a receipt: a new record under an old seal is `422 batch_refused` with the reason `seal`. An old seal beside a new one that covers the same record is no fault. What the old keys sealed before stays valid, and `vor-verify` needs only the first key ids, because the statement joins the new keys to them. When the old keys are gone there is no change, and no administrator can set new ones: a member retires the sender, the device enrols with a new `device_id`, and the member names the old sender as `previous`.

**A deleted user.** When Heimdall deletes a user, the senders of that user are retired and their labels are removed. The records stay, with the reference of the user.

**A silent sender.** When an approved sender has sent no batch for `vor.senders.silent_days` (14), the alert `vor.sender.silent` names it. The next batch ends that. Nothing else comes of it.

`POST /vor/v1/ingest/senders/{device_id}/heads` says where streams stand: the last record that an entry `segment` names. The ledger alone decides it. `ingest` holds the heads of the blocks that it has read, and reads older blocks when somebody asks for a stream that they do not name, down to the block that enrolled the sender. The cache keeps, for 30 days, in which block a head stands, so that a start reads less. Such a hint counts only with the tag of a copy of Vör, and only when its blocks are those of the ledger. The key of the tags is sealed by the key service under `odin-vor-streams`. When an old block that is needed cannot be read, `ingest` raises `vor.ledger.unreadable`.

### A sender of your own

`vor-send` keeps a sealed log for a service or an agent, and brings it to Vör. It needs a folder of its own, and a file with the token of the user or the bot that the sender belongs to. It runs on Linux and macOS.

```sh
go build -o bin/vor-send ./cmd/vor-send
at="--dir /var/lib/billing/vor --address https://odin.example.com --token-file /run/vor.token"
bin/vor-send enrol $at --label billing
bin/vor-send keys --dir /var/lib/billing/vor
echo '{"action":"invoice.sent","targets":[{"type":"invoice","id":"4711"}]}' | bin/vor-send run $at --source billing
```

`enrol` makes the two keys and asks to be known. Compare the two ids that `keys` prints with those that Vör shows, and approve the sender. `run` then reads one JSON object a line:

| Member | What it is |
|---|---|
| `action` | A dotted name in lower case. The only member that is needed |
| `outcome` | `ok` (when it is missing), `error`, `blocked` or `running` |
| `actor`, `targets` | Who did it, and to what |
| `ts` | When it happened. Missing: now |
| `source`, `source_id` | The system that the event is from, and its id there |
| `trust` | `service` for an act of the sender itself, `relayed` for the word of another system |
| `attrs` | An object with anything else |

The lines go to the disk in groups of at most 500, as fast as they come. What Vör does not take now waits in the folder, and goes out with the next `run`; nothing counts as held without a receipt. `run` ends with 0 when every record has a receipt, 1 after a failure, 2 when it was called wrongly, and 3 when a line was no event, a record still waits, or Vör takes no more of a stream. With `--vor-key` given twice, the ids of Vör's receipt keys, a receipt counts only when both keys signed it.

The sort of the sender is `service`, or `collector` (`--sort collector`) when it passes on the events of other systems.

**The keys are files.** They lie in the folder with mode 0600. A key in a file is weaker than one in the secure hardware of a device: whoever can read the folder can seal records in the name of this sender.

A Go program uses the package `github.com/iRavenIO/vor/send` in the same way:

```go
s, err := send.Open("/var/lib/billing/vor", "https://odin.example.com", send.TokenFile("/run/vor.token"), send.Options{Source: "billing"})
if err != nil {
	return err
}
defer s.Close()
go s.Run(ctx)
err = s.Append(send.Event{Action: "invoice.sent", Targets: []record.Target{{Type: "invoice", ID: "4711"}}})
```

`Append` returns when the record is on the disk. `Run` seals, sends and keeps the receipts until `ctx` ends. Records stay in the folder for 30 days after Vör holds them, so that they can be sent again if Vör loses its newest part.

### A service of Odin

A service of Odin tells of its acts with the package `tell`. It asks the installation whether it has Vör. Without Vör nothing is written and no folder is made.

```go
t, err := tell.New(tell.Options{Service: "billing", Dir: dir, Address: base, Credential: send.TokenFile(file), Install: installed})
go t.Run(ctx)
err = t.Around(ctx, send.Event{Action: "invoice.sent"}, func(end *send.Event) error { return store.Save(ctx, invoice) })
t.After(ctx, send.Event{Action: "invoice.read"})
```

- `Around` is for an act that must be recorded. A record with the outcome `running` is on the disk before the act, and one with the same `source_id` and the outcome `ok` or `error` comes after it. A `running` without an end is of a program that was killed in the act, or of an act that ended with an error that `Unsure` marked, such as an answer of the store that was lost: the ledger does not say whether the act was done.
- When the first record cannot be written, the act is not done. The error is `503 act_not_recorded`, and its detail `cause` is `installation_unknown` (the record of the installation cannot be read), `too_many_waiting` or `not_written`.
- `After` is for any other act. A failure changes nothing of the act and is in the log.
- While Vör is away, or nobody has approved the sender yet, the records wait in the folder. `Most` says how many may wait, 100,000 without it. A record counts as held only when Vör gave a receipt.
- Each copy of a service has a folder of its own, which must outlive the program: its keys lie in it.

The package `send/sendtest` has a small Vör for the tests of a program that sends.

## The batches

`POST /vor/v1/ingest/batches` takes one stretch of one run, of the log of a service, or of the installation log of a device, and answers with a receipt for the records that a seal covers. A record counts as held only when a receipt names it. After any other answer the sender keeps the record and sends it again.

The body is `application/x-ndjson`, read as bytes and never repaired. Every line ends with one line feed.

1. The header: `{"schema":"vor-batch/v1","device_id","stream","record_schema","first","records","seals"}`. `record_schema` is `aviary-event/v1` for a run, `odin-event/v1` for the log of a service, and `aviary-install/v1` for an installation log.
2. `records` lines, each the stored bytes of one record, in order from `first`.
3. `seals` lines, each `{"schema":"aviary-seal/v1","bytes":"<base64>"}`.

What Vör checks, in this order, and what it answers:

| Check | Answer |
|---|---|
| The body is at most `vor.ingest.max_batch_mb` (8 MiB), with at most 5,000 records of 32,768 bytes and 16 seals of 65,536 bytes | `413 batch_too_large`, before a record is read |
| The body has the form above, and the stream is a run, the log of a service or the installation log | `422 batch_refused`, reason `form` or `schema`; for a line of an installation log `envelope` |
| The caller owns the sender | `404 sender_not_found` |
| The sender is approved | `409 sender_pending`, `409 sender_retired` |
| At most 120 batches a minute for a sender | `429 rate_limited` |
| Each record names the sender, the run, its number and the hash of the record before it | `422 batch_refused`, reason `form`, `envelope` or `link`, with `seq` |
| An event with a [form](#events-with-a-form) has the members of its form | `422 batch_refused`, reason `member`, with `seq` and `path` |
| Each seal has both signatures of the sender's keys, names the sender and the run, and the record at its number has its hash. A seal may be that of the record before the batch | `422 batch_refused`, reason `seal` or `hash` |
| The stream has no fork | `409 stream_fork` with `details.seq` and `details.held` |
| The first record follows the held head, or the end of a stretch that waits, or the batch begins in what is held | `409 stream_gap` with `details.have`, or `422 batch_refused`, reason `link` |
| The records at or below the held head are the held ones | `409 stream_fork`, or `422 batch_refused`, reason `link` or `hash` |
| What waits stays within the limits of the stream and of the sender | `413 batch_too_large`, reason `waiting` |

Then Vör writes the records up to the newest seal of the batch as one sealed segment, enters it in the ledger as an entry `segment`, and answers `200` with `held` (the held head of the stream now) and `receipt`: the signed header of the block, the hashes of all its entries and the caller's own entries. After `422` nothing of the batch is held.

### Events with a form

A service names its acts as it likes. Some events are the same for every service, so that they can be compared later; their members stand in `attrs`, and each has a line in `forms.txt`.

**`act`**: something was done, or was refused, held, or only tried. The place that did it sends it, never the run. A review, a mail and a deleted row have the same form:

| Member | What it is |
|---|---|
| `subject` | `digest`, the SHA-384 of the canonical request as `sha384:<hex>`; `action`, a dotted name; `class`: `read`, `write`, `send` or `admin` |
| `place` | Where: `kind`, `place`, and `id` when there is one |
| `for`, `by` | The owner of the run, and the client or the person that asked |
| `run`, `kit`, `kit_digest` | The run, and the kit when one ran. Optional |
| `rule` | `policy` and `version` of the document, `grant`, and the `block` that decided. Optional |
| `evidence` | A list of at most 32: `kind` (`yes`, `check`, `judges` or `record`), `id`, and `by`, who made it. Optional |
| `read` | What the run had read until then: `trust` (`merged`, `member`, `known` or `stranger`) and `closed`, the count of closed places. Optional |
| `count` | `nth`, which act of its kind in this run it was, and `most`, how many are allowed. Optional |
| `try` | `true` when nothing was sent. Optional |
| `result` | `is`: `sent`, `refused`, `held` or `unknown`. `refused` names the `rule`, and no other result does |

**`run.started`** and **`run.ended`**: what a run was allowed when it began, and what it did. Whoever starts the run sends the first, and the place that held it the second. A run that goes on after a wait has a start and an end for each `part`, counted from 1.

| Member of `run.started` | What it is |
|---|---|
| `run`, `part` | The run and the number of its part |
| `origin` | `kind`: `schedule`, `wish`, `person` or `run`; its `id`; and the `event` that a wish waited for |
| `for` | The owner of the run |
| `scopes` | The scopes of its credential, at most 128. Optional |
| `frame` | `credits`, `calls`, `seconds`: the ceiling; `need`: what every call of a model needs. Optional |
| `policy` | The answers of the policy by `kind`, each with `epoch` and `seq`. Optional |
| `kit`, `kit_digest`, `level` | The kit, and the level of the box. Optional |
| `tools_digest`, `tools` | The SHA-384 of the sorted list of tools, and their names when the policy wants them in the record. Optional |
| `profile` | For each `agent` the `digest` of what it was told. Optional |

| Member of `run.ended` | What it is |
|---|---|
| `run`, `part` | The run and the number of its part |
| `end`, `cause` | How it ended and why, each one word, `waiting` for example. `cause` is optional |
| `acts` | How many acts were `sent`, `refused`, `held` and `unknown`. Optional |
| `cost` | `credits`. Optional |
| `journal_digest` | The SHA-384 of the account that the run kept of itself, as the place read it at the end. Optional |

Vör computes no digest of these. It compares the events that it took more than ten minutes and less than 30 days ago, each minute:

- An end of a part that nobody started raises `vor.run.unstarted`, and `vor_runs_unstarted` counts them.
- An act of a run whose starts name `tools`, with an action that is not among them, raises `vor.run.outside_tools`, and `vor_runs_outside_tools` counts them.

An alert names the first new finding and how many there are. It ends when nothing is found any more. Without an index nothing is compared.

No member of these events holds content: no body, no title, no task, no address of a person. A name or an id has at most 200 letters, digits and the signs `._:/#+~-`. A member of the form with something else in it is refused with its path, `attrs.place.kind` for example, and the package `send` refuses it before it is written. A member that the form does not name is no fault: it is in the hash, `vor-verify run` and `vor_index_members_unknown_total` count it, and it is not in the index.

### Records that wait for a seal

The stretch between two seals can be longer than one batch. So the records behind the newest seal of a batch, and a batch without a seal, **wait**: the answer counts them in `waiting`, and no receipt names them. The sender keeps them until a receipt does.

- A waiting stretch is an object under `wait/<device_id>/<stream>/`, in the form of a segment. No entry of the ledger ever names it.
- The next batch may follow the held head or the end of a waiting stretch. `409 stream_gap` names both in `details.have`: `seq` and `hash` of the held head, and `waiting`, how far the waiting records reach. The heads route answers `waiting` for each stream too.
- When a batch brings the seal, Vör finds the waiting stretches that link the held head to that batch, checks every record again, writes them anew as segments under `seg/`, and enters them with the segment of the batch in one block. The one receipt covers all of them. Then it removes the waiting objects.
- Two stretches that say different things of the same records both wait. The seal decides, and the other one ages out.
- A waiting stretch is removed after 7 days (the gauge `vor_waiting_aged_total` counts these). Only `ingest` removes, and only under `wait/`. When the remover meets the batch with the seal, that batch answers `409 stream_gap`, and the sender sends the stretch again from the held head.
- What may wait: `vor.ingest.max_waiting_mb` (256 MiB) and 900 stretches for one stream, `vor.ingest.max_waiting_sender_mb` (1,024 MiB) and 4,096 stretches for one sender.

The entry names the sender, the stream, `first`, `last`, the `head`, the object and its two hashes, the `key` object that opens it, and the number and the time of the seal. It has `ahead` when the time of the seal is more than 10 minutes before that of Vör, and `class` when the class of the sender is not `default`.

When a store is away the answer is `503 store_unavailable` with `Retry-After`, or `503 key_service_unavailable`. After 5 minutes of it `vor.ingest.refusing` is raised, and the next held batch ends it.

Two copies can take the same stretch at once. The ledger enters one. The object of the other stays in the store, and no entry names it. The same is so for a segment that was written anew when its waiting stretch was removed in that moment: the gauge `vor_segments_orphaned_total` counts these, and 100 of one day raise `vor.segments.orphaned`.

### The same records again

A sender sends things twice: an answer was lost, or it starts again from an older place. So a batch may begin at or below the held head.

- Vör holds each such record against the index, by the first 16 bytes of its hash, and the record at the head against the ledger. The same record counts in `repeated`. Only the records behind the head are taken.
- A batch of nothing but repeats answers `200` with the receipt of the block of the stream's head. So the same batch after a lost answer gets its receipt again.
- When the index does not answer, lacks a record, or has not reached the block of the stream's head: `503 store_unavailable` with `details.store` `index`. Vör never says `repeated` on a guess.
- A batch that stopped between its segment and its block left no entry. The same batch again is taken as new, and every record is held once.

### Another history

A device that comes back from a backup can send a second history for a place that is held. Vör never tells it that this history is held.

- A record that differs from the held one, in a stretch that a valid seal of the sender covers, is a **fork**: `409 stream_fork`, with `details.seq`, the first place that differs, and `details.held`, the hash that is held there. A batch that follows the head and names another record there is the same case.
- Vör keeps what the sender showed: the records from that place to the sealed one, and the seal, as one sealed object `fork/<device_id>/<stream>/<seq>-<16 hex>.seg`, with the key of the stream. An entry `fork` names the `device_id`, the `stream`, the `seq`, the hashes `held` and `seen`, and the `object`. The held history stays as it is.
- The sender's state is `forked` from then on (an entry `sender` with the act `forked`, and the event `odin.vor.sender.forked`), and `vor.sender.forked` is raised. The stream takes nothing more and answers `409 stream_fork` each time. The other streams of the sender go on. The heads route shows the stream with `forked`.
- Without a seal that covers the place nothing proves that the sender itself said so. Then the answer is `422 batch_refused`, reason `link` for the place before the batch and `hash` for a place in it, and nothing is a fork.

`stream_fork`, `batch_refused` and `sender_retired` are final for the sender: it stops sending that stream and tells its person. Three `batch_refused` in a day for one stream of a sender raise `vor.sender.refused`. A record that arrives weeks late is taken: there is no limit of age.

### The installation log

Beside its runs a device has one more chain: its installation log, with its keys, the heads of its runs and its deletions. Its stream is `install`, its `record_schema` is `aviary-install/v1`, and its seals are those of the installation log.

- Each record line is the installation line of Aviary's export file: `{"schema":"aviary-install/v1","id","kind","ts","body":"<base64>","hash","prev_hash","run_id"}`. `first` is the `id` of the first line.
- Only the body is hashed. Vör holds `id`, `kind`, `ts`, `run_id`, `hash` and `prev_hash` of the line against the body and the place, and a difference is `422 batch_refused`, reason `envelope`. A record of a run in the place of an entry, and an entry in the place of a record, is refused the same way. Vör keeps the bodies, which say all of it.
- The entry that a seal names is checked with that seal, and the entries below it through their links. Entries behind the newest seal wait, as records do.
- A tombstone of the device for one of its runs is an entry like any other. It deletes nothing in Vör.

## The index

Lists and searches need an index. The truth stays in the object store: the index is built from the ledger and the segments, and it can be thrown away and built again. Nothing decides from the index whether an object may be removed.

The index lives in the trace store of the installation (ClickHouse), in the database of Vör. Without a trace store there is no index, and Vör takes batches all the same. It has seven tables, and each replaces a row with the same key, so indexing a block twice has the effect of once.

| Table | What a row is |
|---|---|
| `records` | A record: sender, stream, sequence, the first 16 bytes of its hash, its time, kind, origin and outcome, and the block that holds its segment |
| `acts` | An event [`act`](#events-with-a-form) with its members, by its place, and how many members it had that this release does not know |
| `runs` | An event [`run.started` or `run.ended`](#events-with-a-form) with its members, by the run and its part |
| `segments` | An entry `segment` with its members, and its block |
| `streams` | A stream: first and last time, last sequence, count of records, state |
| `ledger` | An entry of any kind: block, place in the block, time, kind, sender, stream |

From a record the index takes the time and three words of closed lists. A value that is no such word is left out, so no column holds content. From an [event with a form](#events-with-a-form) it takes the members of that form, which are names, ids, numbers, digests and words of closed lists. A record of another schema is indexed by its sequence and its hash alone.

`ingest` indexes the blocks in order: when the command `odin.cmd.vor.index` says that a block was written, and each minute without being asked. The entries of a block are written last, so the highest block in `ledger` is the highest block that is wholly indexed. When the index stays behind for five minutes, the alert `vor.index.behind` is raised; it ends when the index has caught up. A segment that cannot be opened, because its key was destroyed or its object is gone, is indexed without its records, and `vor_index_segments_unread_total` counts it.

For the head of a stream that is neither in memory nor in the cache, the index points to the newest block with an entry that names the stream. The head itself is read from that block of the ledger, and it counts only when the object store holds no newer segment of the stream. Otherwise the ledger is read, as without an index.

`vor reindex` empties the tables and builds them again from block 1. Every table is then what it was.

## Reading

`vor query` appends nothing to the ledger and holds no receipt key. The only objects that it writes and removes are the files of the exports, under `export/` in the working area.

| Route | Permission | Gives |
|---|---|---|
| `GET /vor/v1/senders`, `GET /vor/v1/senders/{id}` | `vor.senders.read` | The senders by `state` and `owner`, in pages (`cursor`, `limit`). One sender with its keys, how many streams and records it has sent, and the time of its last receipt |
| `GET /vor/v1/streams` | `vor.records.read` | Streams across senders by `sender`, `from`, `to` and `state`, in pages |
| `GET /vor/v1/senders/{id}/streams/{stream}` | `vor.records.read` | The head, the count, the first and the last time, and the seals that are held |
| `GET /vor/v1/senders/{id}/streams/{stream}/records` | `vor.records.read`; with `content=true` also `vor.content.read` | Records by `from_seq`, `kind` and `limit`: sequence, the first 16 bytes of the hash, time, kind, origin, outcome, time of receipt. With content also the whole hash and the stored bytes |
| `GET /vor/v1/access` | `vor.ledger.read` | Who read what, by `sender`, `stream`, `by`, `from` and `to`, in pages |
| `GET /vor/v1/ledger/head` | `vor.ledger.read` | The newest block with its signed header |
| `GET /vor/v1/ledger/blocks` | `vor.ledger.read` | Blocks by `from` and `limit` (at most 200): signed headers and entry hashes, with `entries=true` the entries |

- Seeing that a record is there and reading what it says are two permissions. `content=true` without `vor.content.read` is `403`, before anything is read.
- Each kind of thing comes from its own store: the senders from the database, the lists of streams and records from the index, what a record says from its segment, the blocks from the object store. While the index is away the lists answer `503 store_unavailable` with `details.store` `index`; the ledger routes and one sender still answer.
- What a record says is byte for byte what the sender sent; for an entry of the installation log it is the body. Vör holds each record that it reads against the index and gives none that differs.
- `owner` is the reference of the person or the key that enrolled the sender, as the ledger names it. The reason of a retirement is a note.
- Times are RFC 3339 with milliseconds. A name in the address that a route does not know is `400 invalid_request`. A sender or a stream that is not there is `404 sender_not_found` or `404 stream_not_found`.

### The trace of reading

Nobody reads what a record says without an entry in the ledger. `vor query` sends the command `odin.cmd.vor.note`, `vor ingest` writes one entry `access`, and `vor query` hands the bytes out only after it has read the signed block with that entry.

- An entry says what was read (`what`), the sender and the stream, for content the records `from` and `to`, and who read as a reference (`by`).
- These write an entry: records with `content=true` (`content`), a check of a run in place (`verify`), an export of a run (`export`) and a copy of the ledger (`copy`). An export writes its entry `export` too, and both are in the ledger before the files can be fetched.
- One request is one entry. A list without content writes none, and neither does a page with no record in it.
- When the entry is not in the ledger within 5 seconds, the answer is `503 trace_unavailable` and nothing is handed out. So with `vor ingest` stopped nobody reads content. The entry can still come after such an answer: it then tells of a read that was asked for and not answered. A command that is older than a minute writes no entry.
- The evidence file of a run leaves these entries out. They say nothing of the run.
- Reading the text of a note writes no entry yet.

### An auditor

An auditor is somebody from outside who reads for a time. The owner gives the role in Heimdall, with an end.

- An auditor uses every route that a reader uses, asks for the [evidence](#the-evidence-for-a-period) of a period, and records [reviews](#reviews). Everything else answers `403`: every other act, every export, and sending a log.
- The first request of a session writes an entry `access` with `what` `session`, and it is answered only after the entry is in the ledger. The cache remembers which sessions have theirs, so a cache that lost its state gives one entry more. Without the cache an auditor gets `503 trace_unavailable`.
- Every entry of what an auditor reads has `as` `auditor`. Everybody else has `member`.
- What records say is closed to an auditor, until the owner grants `vor.content.read` to this one in Heimdall.
- A review writes its own entry and none of a session.

## Checking a run in place

`POST /vor/v1/senders/{id}/streams/{stream}/verify` (`vor.records.read`, no body) checks a run where it lies. It reads the stored bytes and gives them to the verifier of the log format: the chain of the records, the seals under the keys that the ledger has for the sender, and the installation log as far as the device sent it. Then it holds the run against the ledger: the `segment` entries must cover record 1 to the last without a gap or an overlap, and each must name the hash of its last record. The index only says in which blocks the entries stand. What they say is read in the blocks.

The answer is `200` with a verdict, also when the verdict is a fault:

| Verdict | Meaning |
|---|---|
| `proven` | The run has ended and nothing is wrong. The log of a service has no end: it is `proven` up to the record `records` |
| `not_ended` | Nothing is wrong up to the record `records`, and the run has no end yet |
| `fault` | `fault` names the first one: its `kind`, and the record (`seq`) or the block where it was found. `faults` counts the classes |

A fault is one of the log format (`link`, `seq`, `seal` and others), or one that only the ledger shows: `coverage` (the entries leave a gap or overlap), `head` (an entry names another hash than the record has), `count` (more or fewer records than the entries say), `segment` (a stored segment does not open or is gone), `key` (its key was destroyed), `block` (a block does not open). One check goes over at most 200,000 records. A longer run is `413 verify_too_large`. A store that does not answer is `503`, never a verdict.

## Taking a run out

Somebody who trusts nobody takes a run out of Vör and checks it elsewhere.

| Route | Permission | Does |
|---|---|---|
| `POST /vor/v1/exports` | `vor.export` and `vor.content.read` | Asks for an export with `{"sender","stream"}`, or for a copy of the whole ledger with `{"ledger":true}`. Answers `202` with an id `vxp_...` before the files are made |
| `GET /vor/v1/exports/{id}` | `vor.export` | The export. While it is not ready: `409 export_not_ready`. Ready: its files, each with its SHA-384 hash and a signed address that is good for 10 minutes. Every call signs new addresses |

The export of a run is two files:

- `<run>.jsonl` is the run in the export format of the log (`aviary-export/v1`), written from the stored bytes with the log's own code: the header, the records, the keys of the sender, the seals and the entries of the installation log. Aviary's `aviary-verify` checks it and needs nothing of Vör. A run that has not ended, or that has a fault, is written too, and the header says so.
- `<run>.vor.jsonl` is the evidence. Line 1 is `{"schema":"vor-evidence/v1","origin","tenant","device_id","stream","made_at"}`. Then comes one line for each block that holds an entry about the sender, the run or its installation log, for the block that began the epoch of the first of these, for each later block that begins an epoch, and for the blocks that [join the time stamps around the run](#checking-the-files-without-odin) to it, often with no entry: `{"header":"<base64 of the signed header>","entry_hashes":[...],"entries":["<the lines that concern the run>"]}`. The last line is `{"head":"<base64 of the newest signed header>"}`.

A copy of the ledger is one file `ledger.tar`: every block up to the newest under its name, not compressed.

- The files lie in clear under `export/<id>/` in the working area. They are the only content in clear in the store, and `vor query` removes them after `vor.export.keep_hours` (24 at the start). The export then has the state `removed`.
- The ledger says that a run was taken out. When the files are made, `vor query` sends the command `odin.cmd.vor.note`, and `vor ingest` writes one entry `export` with the id, the run, the SHA-384 hash of the run file (or of `ledger.tar`) and who asked, as a reference. The same command twice gives one entry. Only then the files can be fetched, and the event `odin.vor.export.made` follows.
- The states are `pending`, `made` (the files are there, the entry is not), `ready`, `failed` and `removed`. An export fails when something stored does not open, when a store is away, or when the entry does not come within 30 minutes. Its files are removed then. Ask again.
- Who asked is kept in no table. It is in the command only, and the ledger and the row of the export hold the reference.
- One export takes at most 200,000 records. A longer run is `413 export_too_large`.

## The evidence for a period

On the day of an audit somebody asks what was logged, whether logging was ever off, how long records are kept, who read them and who reviewed them. The answers are in the ledger. An evidence package gathers them for a period.

| Route | Permission | Does |
|---|---|---|
| `POST /vor/v1/evidence` | `vor.evidence.read` | Asks for a package with `{"from","to","samples":[{"sender","stream"}],"identities":false}`. Answers `202` with an id |
| `GET /vor/v1/evidence/{id}` | the same as for asking | The package. It is made, entered and removed like an [export](#taking-a-run-out) |

- The owner, an admin, a developer and an auditor have the permission. `samples` also needs `vor.content.read`, and `identities` also `vor.identity.read`.
- A package is two files. `evidence.tar` has the lists, the signed blocks under `ledger/`, and a `README.txt` that says what each file shows and what the package cannot show. `manifest.json` names each file in it with its SHA-384, and has the newest signed header. The entry `export` in the ledger has the SHA-384 of the manifest.
- A line of a list is an entry, with the number of its block and its hash. A line with `"computed": true` is no entry: Vör computed it, for example a silence or a stretch that no review covers, and it names the blocks for that. Every block that a line names is in the package.
- `opening.jsonl` says what stood when the period began. Its classes and holds hash to the `state` of a signed entry, and its senders to the member `senders` of a signed header. [docs/format.md](docs/format.md) says how.
- At most 20 samples go into a package, and together they have at most 200,000 records. Of a deleted stream there is only what the ledger says of it.
- Vör goes over the whole ledger for each package, from the first block on.
- No program checks a whole package yet. `vor-verify run` checks each sample in it.

## Deleting a stream

`POST /vor/v1/acts/senders/{id}/streams/{stream}/delete` with `{"reason"}` ends a stream for good. It needs `vor.records.delete`, which only the owner has. A deletion cannot be taken back.

- **The ledger first.** `ingest` writes one entry `tombstone` over every record of the stream: the first and the last record, the hash of the last, the cause `request`, who acted as a reference, and the hash of the reason. The text of the reason lies beside the chain, as for a retirement. A block is never changed, so the chain stays whole and `vor-verify` still checks it.
- **Then the keys.** Vör destroys the data keys of the stream. The segments stay in the store as bytes that nobody can open. A key in the memory of a copy is forgotten at once there, and within a minute in every other copy.
- **Then the rest.** With the keys go the export files of the stream, the segments of it that wait for a seal, and what the index took from its records (times, kinds, origins, outcomes). The index keeps the stream with the state `deleted` and its count.
- **Only a read says that a key is gone.** A removal that was answered can have been lost, so `ingest` lists the keys again. Until none is left the state is `begun`, and `ingest` tries again each minute. Then the state is `removed`, and the event `odin.vor.stream.deleted` goes out, with ids and the numbers of the records only. Its id is that of the deletion, so a copy that tells it a second time (after a lost table) tells the same event.
- **The copies.** A copy of the store can hold a destroyed key for `vor.backup.keep_days` more days. The answer names that day as `complete_on`, and the state is `complete` after it. Vör cannot reach into a copy: whoever restores one before that day brings the key back, and Vör destroys it again when the owner accepts the restore.
- **What remains.** The ledger holds for ever that the stream was there: the id of the device, the id of the stream, the numbers of its records, their hashes and the times of its blocks. The answer lists this as `remains`.
- **Afterwards.** The stream takes nothing more and gives nothing out: every route for it answers `410 stream_deleted`, and the heads of the sender show it with `deleted`. The other streams of the sender go on. A second deletion answers with the first.
- The table `vor_deletion` is a copy of the tombstones. A lost row comes back from the ledger with the same id.

**Two persons.** With `vor.delete.two_person` (off at the start, only the owner changes it) nobody deletes a stream alone:

- The act answers `202` with the state `asked` and an id. Nothing is in the ledger and nothing is deleted.
- Another member confirms it: `POST /vor/v1/acts/deletions/{id}/confirm`, with `vor.records.confirm`. An admin has that permission too, so an installation with one owner has a second person. An admin still deletes nothing alone.
- The `tombstone` names who asked as `by` and who confirmed as `second`.
- The member who asked is refused: `409 same_person`, also through a key of theirs. A key that acts for no member can neither ask nor confirm: `403 member_needed`.
- After 7 days without a confirmation it ends. Until then who asked and the reason are kept sealed in the table `vor_asked`.

The owner can turn the setting off and then delete alone. So this guards against a mistake and a stolen session more than against the owner.

**What refuses a deletion.** Nobody may pass these, the owner included:

- A hold over the stream, its sender, the person who enrolled the sender, or everything: `409 held` with `details.hold`.
- A segment that is younger than its retention class keeps it: `409 retained` with `details.until`.

The classes and the holds come from the ledger. The tables `vor_class` and `vor_hold` only spare the reading: `ingest` holds them each minute against the digest `state` of the ledger. When they differ, the alert `vor.state.differ` rises, the tables are built again from the whole ledger, and until then a deletion answers `503 state_unknown`. A copy that starts walks back to the newest entry with a `state`, and [the daily check](#the-daily-check) writes one each day. While the ledger has none, that is the whole ledger, and deletions wait for it.

**The first records only.** A tombstone can end the records 1 to n of a stream and leave the rest: only the data keys that the segments of these records name are destroyed, and a key is that of one month. The end by age does this, and no route. Such a stream is read from record n + 1 on. Its route says n as `ended_through`, the reason as `ended_cause` and n + 1 as `readable_from`. It cannot be checked in place or taken out (`410 stream_deleted` with `details.through`).

## Erasing a person

Somebody asks that their data is erased. One act does all of it.

| Route | Permission | Does |
|---|---|---|
| `POST /vor/v1/acts/persons/{ref}/erase` | `vor.records.delete` | Erases the person with `{"reason","policy":false}`. The answer lists what ended and what stays, each with the reason and the date |
| `GET /vor/v1/persons/{ref}/erasure` | `vor.ledger.read` | How the erasure stands: `kept`, `begun`, `removed` or `complete` |

- The senders of the person are retired, and their labels go. Their streams end, and the notes that the person wrote. Then the file that says who the reference is is destroyed, and what finds the person again.
- What must stay is kept, and ends by itself on its day. The ledger has an entry `erasure`, so a lost database does not make Vör forget it.

| Reason | What is kept | Until |
|---|---|---|
| `held` | What a hold covers | The hold is released |
| `law`, `claims` | Streams in a class with such a floor | The floor ends |
| `policy` | Streams in a class whose floor the organisation chose itself | The floor ends, or two persons end it |
| `acts` | The name behind the reference of somebody who did something in Vör | A year after the last act, or the longest floor of any class if that is more |

- **A floor of the organisation's own.** The answer has `"offered": true`. Send the request with `"policy": true`, and another member confirms it at `POST /vor/v1/acts/deletions/{id}/confirm`. This needs two persons always. An installation with one person cannot do it.
- With `vor.delete.two_person` on, every erasure waits for a second person.
- Nobody can delete something and then erase themself to hide it: the floor `acts` keeps the name. To enrol a sender is an act too.
- A stream ends as a whole, when its newest record may end.
- Vör reads the whole ledger to say how an erasure stands.
- After a restore that gave up the request, Vör asks for the erasure again and carries it out, as long as the database still knew of it. What two persons had ended before the day of its floor needs two persons again. Until then nobody reads it.
- Whoever comes back after the request is not erased again without a new one. After the end of the old reference they get another.
- A key is somebody of its own. What a key of the person did stays under the reference of the key, with the id of the key. Erase that reference too where the id tells who it was.
- Records that wait for their seal end after they are in the ledger, or after 7 days.
- Evidence packages that name people are removed when the name goes, and packages with a sample of a stream when the stream ends.

**What stays in the ledger:** the reference, the ids of devices and streams, counts, hashes and times. They name nobody, but they still join the acts of one person without a name. Files that were downloaded, and what was sent to another system, are not reached. Whether the law gives somebody the right to an erasure is for the organisation to judge.

## Retention classes

Some records must be kept for a time. A class gives its senders a floor, and nobody goes below it, the owner included. Vör says "kept at least until". It never says that a rule or a law is met.

`PUT /vor/v1/acts/retention/{class}` takes `{"min_days","max_days","ground"}`. Only the owner has `vor.retention.write`.

- **The floor.** A record is kept at least until the time of its block plus `min_days` (0 to 36,500). `min_days` only rises: a lower one answers `409 floor_lowered`. A change counts for what is in the class already, too.
- **The ground** is `law` (a duty in the law of the European Union or a member state), `claims` (legal claims) or `policy` (the organisation's own choice, or a rule from elsewhere). The choice is the organisation's. Vör records it and cannot judge it. `law` and `claims` never become `policy`: `409 ground_lowered`.
- **The delay.** A change is in the ledger at once and counts `vor.retention.delay_days` later (7 at the start). Until then the alert `vor.retention.pending` is raised, another change of the class is refused (`409 change_pending`), and `POST /vor/v1/acts/retention/{class}/withdraw` takes it back with an entry `withdrawn`. In its last minute it can no longer be withdrawn.
- **The class of a sender** is set at its approval. `POST /vor/v1/acts/senders/{id}/class` moves it, with the same delay. Only what is received after that has the new class. The class that it has now takes back a move that waits.
- **The end by age.** With `max_days`, records end by themselves. A record lives at most `max_days` and a month: the data keys are monthly, and a key goes when its month is over and its newest segment is older than `max_days`. A stream ends month by month, the oldest first. `ingest` looks once a day and writes a `tombstone` with the cause `retention`, by nobody. A month under a hold or a floor stays, and so does one in which a record still waits for its seal (7 days at most). The stream goes on and takes new records, also when all it had ended. Without `max_days` nothing ends, and the class `default` has none unless the owner sets it.
- **Two persons.** While `vor.delete.two_person` is on, a change or a move answers `202`, and another member confirms it with `POST /vor/v1/acts/changes/{id}/confirm`.
- **The name** of a class is 1 to 32 small letters, digits and hyphens. It is the one word in the ledger that somebody chooses freely, and the ledger forgets nothing. Name no person in it.
- `default` exists always and has no floor until somebody gives it one.
- `acts` is built in. It is for the openings of those who acted: the references in `by`, in its `for` and in `second`. Its floor is the largest of any class and at least 365 days. So nobody deletes something and then has their own name destroyed. No route destroys an opening yet. The judge of the ledger refuses such an entry already.
- `GET /vor/v1/retention` lists the classes from the signed blocks.

**What a floor proves.** It binds members and administrators. The times are the installation's own clock. So against whoever operates the machine it holds only with a time from outside, such as a time stamp.

## Holds

When a dispute or an investigation begins, the records in its reach must not end. A hold says so, and its release is as visible as its start. The owner and an admin have `vor.holds.write` for it.

`POST /vor/v1/acts/holds` takes `{"scope","reason"}` and what the scope needs. A member that the scope does not need is refused.

| `scope` | It also takes | What it holds |
|---|---|---|
| `stream` | `sender`, `stream` | One stream |
| `sender` | `sender` | Every stream of a sender |
| `person` | `ref` | Every stream of the senders that this person enrolled |
| `tenant` | nothing | Everything, the notes too |

- While a hold stands, a deletion in its scope answers `409 held`. It shortens nothing and lifts no floor.
- `POST /vor/v1/acts/holds/{id}/release` with `{"reason"}` ends it. Another hold over the same records still stands.
- The ledger has an entry `hold` and an entry `release`, each with who acted and the hash of the reason. The text lies beside the chain and is read with `GET /vor/v1/notes/{id}`.
- `GET /vor/v1/holds` lists all of them from the ledger, also those that were released. `?state=stands` leaves those out.
- The events `odin.vor.hold.set` and `.released` hold the id of the hold and the block only. An event can come more than once, always with the same id.

## Reviews

A log that nobody looks at helps nobody. Vör does not review. It keeps the signed word of the person who did. The owner, an admin and an auditor have `vor.reviews.write` for it.

`POST /vor/v1/acts/reviews` takes `{"from","to","result","text"}`, and for less than everything a `sender`, or a `sender` and a `stream`. `result` is `clean` or `findings`. The entry `review` holds the time it covers, the result, the hash of the text and who acted. The text is a [note](#notes). Nothing in Vör acts on a review.

- `GET /vor/v1/reviews` (`vor.ledger.read`) lists them from the signed blocks. Asked with `from` and `to` it also gives `gaps`: the stretches of that time that no review covers. A review of everything covers each sender, and one of a sender each of its streams. Not the other way round: a review of one sender closes no gap of everything.
- A review by the person who owns the reviewed sender is listed with `own: true`. A review of everything has no such mark.
- `vor.review.every_days` (0 to 365, 0 at the start: off) raises the alert `vor.review.due` when the newest review of everything ends longer ago than that. Before the first review the time counts from the first block of the ledger.

A review proves that somebody said so, and when. It does not prove that they looked.

## Checking the files without Odin

`vor-verify` is a second program. It checks what Vör gave out with nothing but the files and the ids of the keys: no Odin, no network, no account. It is built from the standard library, the package of the log and the checks of this repository, and a test fails when anything of Odin comes into it.

```
go build -o bin/vor-verify ./cmd/vor-verify

vor-verify run    <run>.jsonl <run>.vor.jsonl --sender-key <id> --sender-key <id> --vor-key <id> --vor-key <id> [--tsa-cert <file>]
                  [--journal <file> [--of <run>] [--part <number>]]
vor-verify ledger <directory of blocks> --vor-key <id> --vor-key <id> [--tsa-cert <file>]
vor-verify stamp  <directory of blocks> <number of a block>
vor-verify heads  <file with a signed header> <another> [--headers <file>]
```

**The ids of the keys must come from somewhere else than the files.** A file that brings its own keys proves only that it agrees with itself: whoever writes a whole export again signs it with keys of their own. Take the ids of the sender's keys from the device, and those of Vör from a place that the operator of the installation cannot change for you.

The last line of the answer is the verdict.

| Verdict | Exit code | It means |
|---|---|---|
| `proven` | 0 | The ids were given, everything fits, and the run has its end under a seal. When the core wrote the end on the word of the place, the line says so. The log of a service needs no end, and a line says how many of its records are the word of another system |
| `proven up to record n, not ended` | 0 | The same, for a run that has no end yet. n is the newest sealed record that the ledger covers |
| `fits together, keys not compared` | 1 | The files agree with each other. Without the ids of the sender's keys and of Vör's keys this proves nothing about who made them |
| `fault: <kind>, record n, block m` | 1 | Something does not hold |
| `lost in a restore that the ledger names, signatures not checked` | 3 | Only from `heads`: a restore gave up the older block, and the newer one rests on the block that says so. Give that block with its entries, and the headers after it, with `--headers` |
| `record proven, time of receipt needs the full ledger` | 3 | Only from `run`: the seals of the sender prove the records. A receipt of them was signed with keys of Vör that were stolen or lost since. `ledger` on a full copy proves its time. See [new keys](#new-keys) |
| `one chain, signatures not checked` | 0 | Only from `heads`: the two headers are one block, or the headers between join them |
| (no verdict) | 2 | A file cannot be read. A line longer than 16 MiB is refused before it is parsed |

What `run` checks:

| Check | Fault |
|---|---|
| The run file, by the code of the log, under the policy `hybrid` | the faults of the log |
| The keys of the run file are exactly the given ones, and those that a key statement in a `sender` entry joins to them. A statement joins keys when keys that are already the sender's signed it, and the new ones too | `keys` |
| Every header is signed by the keys of its epoch, for the installation and the tenant of the evidence. The given keys signed the newest epoch. A block that brings new keys by routine or after a theft is signed by the ones before, too | `receipt` |
| The entry hashes give the `entries` of the header, and each entry shown is among them | `entries` |
| The `segment` entries cover the records from 1 to the last without a gap or an overlap | `coverage`, `count` |
| Each `head` of a segment is the hash of that record in the run file | `head` |
| Headers that follow each other link by `prev`, and no time goes back | `chain` |
| Each `timestamp` entry names a block before its own. With `--tsa-cert` its token is over the hash of that block and verifies under the given certificates | `stamp` |

`ledger` checks every block of a folder and the chain from block 1. `heads` compares two signed headers: the same number must have the same hash, and two numbers must be joined by the headers between them (`--headers`, a page of `GET /vor/v1/ledger/blocks` or one header to a line). Two headers of one epoch and one number with two hashes are printed as the proof of a split. A header brings no key, so `heads` does not check signatures; `ledger` does.

**Was the journal of a run changed?** `--journal <file>` holds the account that a run kept of itself against the `journal_digest` of its [`run.ended`](#events-with-a-form). The log to export for this is that of the place that held the run. `--of` names the run when the log has the ends of several, and `--part` a part other than the newest. A difference is the fault `journal`, which says `changed` and both digests.

What is said and is no fault:

- A `fork` and a `tombstone` are named with their block and its time.
- An entry of a kind that this version does not know is counted by kind. So is every unknown member: it is hashed like the rest.
- **Who acted.** With `--who <file>` each opening of the file is held against the commitment of its `person` entry, and the answer names the person. Without the file, or when an opening does not match, the answer says `actor not opened`. An opening is never believed without its commitment.
- **The floor of a class.** `ledger` reads the `retention` entries. A `tombstone` whose block is earlier than the block of a segment that it ends, plus the `min_days` of that segment's class at that time, is the fault `retention`. So is an entry that lowers `min_days` of a class or turns its ground from `law` or `claims` to `policy`, and one that withdraws a change that counts already. An erasure in a class whose ground is `policy` is reported and is no fault. The answer says what this rests on: the times are the installation's own clock unless a time stamp that verified lies between the two blocks.

**Times from an authority outside.** `--tsa-cert <file>` gives certificates (PEM) of a time stamp authority, and can be given more than once. Take them from the authority and not from the operator. Without one no time of an authority is claimed, and the answer says `time: by the installation's own clock`. With one:

- `run` says `held after <time> and before <time>, by "<authority>"`. The first is the newest time stamp in a block before the first receipt of the run. The second is the first one over the block of the last receipt, or over a later block. So every receipt of the run was made between the two.
- A time stamp counts for this only where the headers shown join it to the receipts without a gap. Across a gap only the signatures of Vör would give the order, and those are what a time stamp makes it unnecessary to trust. The export of a run brings the headers from the stamp before it to the stamp after it. When these are more than 2,000 blocks it brings the two stamps without them, and the answer says that a full copy of the ledger joins them.
- `ledger` says up to which block the newest time stamp proves that the blocks were there.

`stamp` writes the first time stamp over a block as `<number>.tst`, and the hash that it is over as `<number>.sha384`, into the current directory. It checks nothing and overwrites nothing. OpenSSL then checks the two without Vör:

```
openssl ts -verify -digest "$(cat 000000004211.sha384)" -in 000000004211.tst -token_in -CAfile root.pem
```

What it does not do yet, and which issue it waits for: a run whose first records ended (a `tombstone` from record 1) gets the fault `ended`, because the code of the log cannot check a run that does not begin at record 1 (iRavenIO/aviary#70). The evidence of a run does not show `person` entries, so `run --who` names an actor only when the evidence shows the entry. Both are iRavenIO/vor#88.

The stored forms are described in [docs/format.md](docs/format.md), exactly enough to write another verifier. `testdata/format/` holds a small ledger in these forms, and a second verifier in `format_test.go`, which shares no code with the first, checks it.

## Notes

A person types a reason for a deletion or for the end of a sender. No text goes into the ledger: the entry has the hash `said` and the id `note`, and the text lies sealed beside the chain.

- **Reading.** `GET /vor/v1/notes/{id}` gives the text, when it was written and the reference of its author (`vor.content.read`). `query` reads the entry from its signed block and holds the text against `said`. A text that does not fit, or an object that is missing although nobody removed it, answers `409 note_differs`. A note can be read once `ingest` has entered its row, a moment after the act.
- **Removing.** `POST /vor/v1/acts/notes/{id}/remove` (the owner) writes one entry `tombstone` that names the note, and then removes the object. The state is `begun` until a read finds no object, then `removed`, and `complete` after `vor.backup.keep_days`, as with a deletion. The hash stays in the ledger and says nothing without the salt, which goes with the text.
- **By age.** `vor.notes.keep_days` (3,650 at the start, 0 keeps them) removes older notes in the same way, with `by` `system`. Only the owner changes it.
- **A hold over everything** refuses both with `409 held`. A hold over a stream, a sender or a person does not cover a note.
- **Objects that no entry names.** A service can stop between the note and its entry, and a copy of the store can bring a removed note back. Each hour `ingest` looks for such objects older than a day, asks the whole ledger, and removes what it does not name.

## What the ledger says of Vör itself

Whoever keeps a log must be able to show when the logging was changed and when it failed. So the ledger also says what happened to Vör. Nothing acts on these entries: they are evidence only.

### Settings

Each change of a setting that begins with `vor.` is an entry `setting` with the name, the old and the new value, and `by`. A number stands as it is. Yes is 1 and no is 0. A text or a list, such as an address or a certificate, stands as its SHA-384 hash, a list over its JSON. Of a secret the ledger says only whether there is one (1) or not (0), so the change of one secret to another gives no entry.

`ingest` compares the value of each setting with the value that the ledger has: at its start, after each change and each minute. So a change that was made while no copy ran is entered too. The ledger takes an entry only when it begins at the value that the ledger has, so of several copies one enters a change. The ledger begins with the defaults: a setting that had another value before this version is entered once, at the first start.

`by` is the reference of a person when Odin told this copy who changed the setting. It is `{"kind":"system"}` for a change by a key, for a change that no copy heard of, and when two changes came so close together that only the last value was seen.

`vor.backup.keep_days` says how long copies are kept, and so how long deleted content can come back. Only the owner changes it.

### Versions

When a copy of `vor ingest` starts with another version than the newest entry `writer` names, it writes one: the version, and as `forms` the SHA-384 hash of its `forms.txt`. While an upgrade runs, copies of two versions are there, and a restart of an old one is an entry too.

### Alerts

Each alert that Vör raises is an entry `alert` with its key and `raised`, and its end one with `cleared`. An alert that is told again while it lasts gives no second entry, and neither does one that two copies tell. An alert that has no end, such as `vor.sender.forked`, is in the ledger once.

- The time of an entry is that of its block. What happens while the ledger takes nothing waits in memory and is entered afterwards. It is lost when `ingest` stops first.
- `POST /vor/v1/acts/alerts/{key}/note` with `{"text"}` (`vor.alerts.write`: the owner and an admin) says what the cause was and what was done. The entry `alert` then has `said`, `note` and `by`, and no state. The text is a [note](#notes).

The table `vor_entered` is a copy of the newest entry of each setting, of the writer, of each alert and of the newest check.

## The daily check

Vör reads its whole store every `vor.check.hours` hours (1 to 168, 24 at the start), so that Vör finds a damaged object and not a person in need.

- `query` walks the ledger from block 1. Every block must be valid and follow the one before it. Every segment that a block names must be there with the SHA-384 hash that the entry says. A segment of a deleted stream counts too: its bytes stay. The check opens nothing and stops at no fault.
- With a fault the alert `vor.check.failed` rises. It says how many objects are damaged or missing, and names the first 1,000. A missing stretch of blocks is one fault. The alert ends with the next clean check.
- `query` writes no entry. It sends the command `odin.cmd.vor.note`, and `ingest` writes one entry `checked` with the last block that was checked (`through`), the number of faults, and the `state` of the classes and the holds.
- When the store or the queue is away, nothing is said about the store, and the check begins again after 10 minutes. Of several copies one checks at a time.

**To put a damaged object back,** take it from a copy of the store. The hash in the ledger says whether the copy is right: `sha384sum` of the file must give the `object_hash` of its `segment` entry. Without a copy the fault stays, and the records are then only on the device.

## The clock

A receipt carries the time of Vör's own clock. `vor.time.sources` names one to four time servers by their full names, and `ingest` asks each of them itself: at its start, each hour and when the setting changes. It changes no clock. The middle one of the answers counts: within `vor.time.max_offset_ms` (1,000) the state is `synced`, beyond it `off`. With no source, or when none answers, it is `unknown`.

The state is an entry `clock` of the ledger, with the sources that answered and how far each was from the clock of that copy, in microseconds: at the start, once a day, and when the state changes. `vor.clock.off` is raised while the state is `off`, and `vor.clock.unknown` after an hour without an answer while sources are set.

Batches are taken in every state. A ledger that stops loses records, and the entry says what the time was worth. A name of one label is no source: the names stand in the ledger, so only full host names are taken.

### A time stamp from outside

The clock above is Vör's own, and whoever runs Vör could set it. A time stamp token of an authority outside (RFC 3161) says that a block existed at a time that the operator did not choose. It is off until the owner sets it:

| Setting | What it is |
|---|---|
| `vor.time.tsa_url` | The `https` address of the authority. Empty: off |
| `vor.time.tsa_certs` | The certificates of the authority, at most 8 items. An item is a certificate as PEM, or `sha384:` and the SHA-384 hash of a certificate that the authority sends with its tokens (`openssl x509 -outform der \| openssl dgst -sha384`). A setting holds 2,000 characters, so a certificate with a long key goes in as its hash. A token counts only when its signer is one of them or stands under one |
| `vor.time.stamp_minutes` | The time between two stamps, 5 to 1,440, 60 at the start |

`ingest` then asks for a token over the hash of the newest block: the 48 bytes that the next block holds as `prev`, with the algorithm SHA-384. Only these bytes and a random number leave the installation. A request takes at most 10 seconds and an answer is at most 64 KiB, and no redirect is followed.

Before anything is written, the token is checked: it is over the hash that was sent and answers this request; its signer is under the given certificates and was good at the time of the token; the signing certificate is for time stamping, for nothing else, and says that this must be understood; the signature holds; and the time is within 5 minutes of Vör's clock. A token that fails a check is not entered. One that holds becomes an entry:

```json
{"kind":"timestamp","epoch":1,"n":4211,"hash":"sha384:...","form":"rfc3161","token":"<base64 of the DER>","tsa":"sha384:<of the signing certificate>"}
```

Anybody can check it without Vör: `hash` is the `prev` of block `n`+1, and the token is an ordinary one that OpenSSL reads (`openssl ts -verify`). No batch waits for the authority.

| Alert | What it says |
|---|---|
| `vor.timestamp.failed` | Three tries in a row gave no token that holds. `reason` says why, as a word. A token that holds ends it |
| `vor.timestamp.cert_ends` | The certificate that signs the tokens ends within 180 days |

Vör does not ask whether the authority has revoked its certificate. Each copy of `ingest` reads the stamps of the others in the ledger, so there is one an hour and not one for each copy; two copies that look in the same moment can both write one.

## The receipt keys

Vör signs with two keys, ML-DSA-87 and ECDSA P-384. `migrate` makes them. The private parts are kept in the database, sealed by the key service under `odin-vor-receipt`, and `ingest` opens them into its memory. Each names its ledger, its epoch and its algorithm, and opens for nothing else. They are never in a file, a variable of the environment or a log. If the key service loses its key, they cannot be opened again.

While they cannot be opened, `ingest` runs and answers every batch with `503 receipt_keys_closed`. Nothing is written.

### New keys

The owner replaces both keys with `POST /vor/v1/acts/ledger/keys` and the body `{"reason": "changed"}`. It needs `vor.ledger.keys`, which only the owner has, and it cannot be taken back. Vör makes a new pair, seals it, and begins a new epoch with a block whose entry `epoch` names the new keys, the ids of those before, the reason and who asked. Every copy of `ingest` signs with the new keys from then on.

| Reason | When | Who signs the block | What an older receipt proves with the new ids alone |
|---|---|---|---|
| `changed` | A routine change | The old keys and the new ones | What it proved before |
| `stolen` | Somebody else may have the keys | The old keys and the new ones | The records, and not when they came |
| `lost` | The keys cannot be opened any more | The new keys alone | The records, and not when they came |

After `stolen` and `lost` a full copy of the ledger still proves every time: the chain goes from the newest block, which the new keys signed, back to the first. Evidence whose blocks join each other without a gap up to the new keys proves it too. A `known` header that stolen or lost keys signed counts for nothing.

Before you ask for `lost`, put the key service right if you can. Vör refuses `lost` while the keys can be opened, and a key service that does not answer does not count as a loss. A block that says `lost` counts for a copy only when its keys are in the database and can be opened, so whoever can write to the object store alone cannot bring keys of their own. When the rows of the table are gone, put the database back from its copy: this act does not replace them.

Take the new ids from `GET /vor/v1/keys` on the installation itself and give them to everybody who checks receipts, by another way than this service.

| Answer | Meaning |
|---|---|
| `409 receipt_keys_open` | The reason is `lost`, and the keys can be opened |
| `409 receipt_keys_changed` | Another change came first. Look at the newest keys before you ask again |
| `503 receipt_keys_closed` | The reason is `changed` or `stolen`, and the old keys cannot be opened to sign the block |

The event `odin.vor.ledger.keys_changed` tells it, with the epoch, the block and the reason.

## Part of Odin

Odin is a back end for AI agents that you run yourself: sign-in, a gateway to models, traces, and encrypted data for each person. Those parts work today. See [odin.iraven.io](https://odin.iraven.io). The charts are in [`asgard`](https://github.com/iRavenIO/asgard).

The parts of Odin have names from the old stories of the North. Vör is the goddess from whom nothing can be hidden.

## Licence

Apache License 2.0. See [LICENSE](LICENSE).
