# Measurements

What Vör costs on one machine. `make measure` writes this page. The numbers say what to expect in order of size, and they are no promise: the stores ran beside the program on the same machine.

- **Date:** 2027-01-02
- **Machine:** Apple M1 Pro, 8 cores, 16 GB of memory, macOS 27.2.1
- **Containers:** 8 cores, 11 GB of memory
- **Versions:** Vör as it is in the commit of this page, go1.27.5, clickhouse/clickhouse-server:25.8, nats:2.12-alpine, openbao/openbao:2.7.3, rqlite/rqlite:10.9.1, rustfs/rustfs:latest, valkey/valkey:9-alpine

## One signature

In memory, over 700 bytes. Each was made 500 times.

| Kind | Sign, middle | Sign, longest | Verify, middle | Verify, longest |
|---|---|---|---|---|
| `ml-dsa-87` | 391 µs | 3.5 ms | 188 µs | 443 µs |
| `ecdsa-p384-sha384` | 167 µs | 476 µs | 481 µs | 3.8 ms |

## One batch, from the request to the receipt

One sender sends one batch after the other, each with one seal. Each row is 11 batches.

| `vor.ledger.block_ms` | Records | Bytes of the batch | Middle | Longest |
|---|---|---|---|---|
| 200 | 50 | 30,468 | 282.5 ms | 293.5 ms |
| 200 | 500 | 220,373 | 274.9 ms | 295.1 ms |
| 200 | 5,000 | 2,128,378 | 328.8 ms | 359.6 ms |
| 1000 | 50 | 30,468 | 1073.7 ms | 1119.8 ms |
| 1000 | 500 | 220,369 | 1101.7 ms | 1161.5 ms |
| 1000 | 5,000 | 2,128,378 | 1156.4 ms | 1233.3 ms |
| 0 | 50 | 30,472 | 51.4 ms | 62.4 ms |
| 0 | 500 | 220,369 | 51.9 ms | 56.9 ms |
| 0 | 5,000 | 2,128,378 | 114.8 ms | 193.8 ms |

## 100,000 records in the store

One run in 20 batches of 5,000 records. The batches had 42,556,432 bytes together.

| Objects | Number | Bytes | Bytes for each record |
|---|---|---|---|
| Segments | 20 | 42,514,456 | 425.1 |
| Data keys | 1 | 313 | 0.0 |
| Blocks of the ledger | 20 | 157,531 | 1.6 |

## 100,000 records in the index

Rows that the same run added.

| Table | Rows |
|---|---|
| `records` | 100,000 |
| `segments` | 20 |
| `streams` | 1 |
| `ledger` | 20 |

## Building the index again

`vor reindex`, from its start to its end. The index had the records of the batches above too.

| Records | Blocks | Time |
|---|---|---|
| 283,177 | 138 | 9540.0 ms |

The setting `vor.ledger.block_ms` takes 200 or more. For the rows with 0 the same program was built with that one limit lowered.

## What was not measured

- Many senders at once, and several copies of `vor ingest`.
- Stores on other machines: each answer of the object store, the database and the key service then takes longer.
- A store that already holds millions of records.
- The time that a device needs to write and sign its own log.
- Records with long texts. These had one short line each. Vör keeps the bytes as they come and compresses nothing, so longer records need that much more.
- Reading: lists, exports, the daily check and the deletion of a stream.
- The memory that the programs need.
