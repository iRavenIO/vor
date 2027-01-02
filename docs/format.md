# The stored forms of Vör

This page describes every form that Vör stores or gives out, exactly enough to write a verifier without the code of Vör. The folder `testdata/format/` holds a small ledger in these forms. A second verifier in `format_test.go`, written from this page, checks those files and fails on a changed byte.

The number of each form stands in `forms.txt`. A form changes only with a new number.

## Words used on every page

- **Canonical JSON**: JSON as the record contract of Aviary defines it (`go/record`): no white space, the members of an object in the order of their names, whole numbers up to 2^53. Every line that is hashed or signed is canonical JSON.
- **Hash of a line**: `sha384:` and 96 hex digits of SHA-384 over **one zero byte and then the bytes of the line**, without the line feed. The zero byte is the leaf form of RFC 9162. The hash of a record, of an entry, of a header and a commitment are of this kind.
- **Digest of content**: `sha384:` and 96 hex digits of SHA-384 over the bytes alone. The id of a key (`key_id`, over the raw public key) and the hash of a file (`file_sha384`, `object_hash`, `plain_hash`) are of this kind.
- **Time**: microseconds since 1 January 1970 UTC, as a whole number.
- **A key in full**: `{"alg","key_id","public_key"}`. `alg` is `ml-dsa-87` or `ecdsa-p384-sha384`, `public_key` is base64 of the raw key as the record contract encodes it.
- **An actor** (`by`): `{"kind","ref"?,"for"?}`. `kind` is `person`, `key` or `system`. `ref` is the reference of the person or key (`vp_` and 26 characters). `for` is the person that a key acted for.

## The ledger

The ledger is a chain of numbered blocks in the object store. Block n is the object `<tenant>/vor/ledger/<n, 12 digits>.jsonl`. It is written once and never changed.

A block is JSON Lines. Every line ends with a line feed. Line 1 is the header. Each further line is one entry.

### The header

The header is canonical JSON with exactly these members:

| Member | Type | Meaning |
|---|---|---|
| `at` | time | When the block was made, by the clock of the installation |
| `clock` | text | Only when it has a value: the state of that clock |
| `count` | whole number | How many entries the block has |
| `entries` | hash | The hash (zero byte first) over the raw 48 bytes of the hash of each entry, joined in order |
| `epoch` | whole number | Begins at 1, and is one more, or several more, after each accepted restore and each time the receipt keys are replaced. The first entry of the first block of an epoch is `epoch` |
| `n` | whole number | The number of the block, from 1 |
| `origin` | text | The base address of the installation |
| `prev` | hash | The hash of the header of block n-1, over its line **without the member `signatures`**. In block 1 it is 96 zeros |
| `schema` | text | `vor-receipt/v1` |
| `senders` | hash | A digest of all senders after this block |
| `signatures` | list | One `{"alg","key_id","sig"}` for each receipt key. `sig` is base64 |
| `tenant` | text | The tenant of the ledger |

A signature covers the text `vor-receipt/v1`, a line feed, and the canonical JSON of the header without `signatures`. A header is valid when one signature of each of the two algorithms verifies under a key of Vör, and none fails.

A block follows the one before it when its `n` is one more, its `prev` is the hash of that header, and its `at` is not earlier.

### Entries

An entry is canonical JSON of an object with a member `kind`. A reader that does not know a kind or a member hashes it, counts it and reports it. It is never a fault.

| Kind | Members |
|---|---|
| `epoch` | `reason` (`first`, `restored`, `changed`, `stolen`, `lost`), `from` (whole number: the first block of the epoch), `previous` (list of hashes: the ids of the keys of the epoch before), `keys` (list of keys in full: the receipt keys that sign the blocks). Block 1 begins with it. For all but `first` also `by` (the owner who asked for it). For `restored` also `behind` (list of `epoch`, `n` and `hash`: the later blocks that were known) and `skipped` (list of `n` and `digest`: see below) |
| `idle` | none. It keeps the chain moving when nothing happens |
| `person` | `ref` (reference), `commit` (hash of the opening, see below) |
| `sender` | `act` (`enrolled`, `approved`, `retired`, `linked`, `classed`, `forked`, `keys-changed`), `id` (`snd_` and 26 characters), `device_id` (UUID in lower case), `by` (actor); where the act has them: `owner` (reference), `sort` (`device`, `core`, `service`, `collector`), `keys` (list of keys in full), `statement` (base64 of a signed key statement, `aviary-key-change/v1`; with `keys-changed` the old and the new keys signed it, and `keys` are the new ones, which count from this block on), `class`, `from` (with `classed`: the time from which the class counts; absent: a move that waits is taken back), `second` (actor: who confirmed a move), `previous` (id of a sender), `said` (hash), `note` (`vnt_` and 26 characters) |
| `segment` | `device_id`, `stream` (the id of a run, or `install`), `first` and `last` (the numbers of its records), `head` (hash of record `last`), `object` (name of the segment), `object_hash` and `plain_hash` (digests of the stored and of the plain bytes), `key` (name of the key object), `seal_seq` and `seal_ts` (the seal that covers it); optional `ahead` (true), `class` |
| `fork` | `device_id`, `stream`, `seq`, `held` and `seen` (the hash that is kept, and the one that the sender showed under a seal), `object` |
| `clock` | `state`, `sources` (list of `{"name","offset_us"}`) |
| `timestamp` | `epoch`, `n`, `hash` (of the header of block n), `form` (`rfc3161`), `token` (base64), `tsa` (digest of the certificate) |
| `access` | `id` (`vac_` and 26 characters), `what` (`content`, `export`, `identity`, `copy`, `verify`, or `session` for the first request of a session of an auditor), `by`, `as` (`member` or `auditor`); for a read of a stream also `device_id` and `stream`, and for a read of content the records `from` and `to` |
| `export` | `id` (`vxp_` and 26 characters), `file_sha384` (of the run file, of the copy of the ledger, or of the manifest of an evidence package), `by`; for a run also `device_id` and `stream`; optional `identities` (true: the package says who the references are) |
| `setting` | `name`, `old`, `new`, `by` |
| `tombstone` | For records: `device_id`, `stream`, `first`, `last` (the records that ended), `head` (hash of record `last`), `cause` (`request`, `retention`, `erasure`), `by`, `said` (hash of the reason), `note` (`vnt_` and 26 characters: the text beside the chain), `second` (who confirmed it, in the form of `by`; only where two persons were needed). The data keys of those records are destroyed, so their segments stay and open no more. After the cause `retention` the stream can go on, also when `last` was its newest record. After another cause a tombstone over the newest record closes it |
| `tombstone` | For a note: `note` (the note that ended), `cause` (`request`, `retention`), `by`. It has no `device_id`, no `stream` and no `ref`: in a tombstone that has one of them, `note` is the reason. The object of the note is removed |

**New receipt keys.** When an owner replaces the receipt keys, the next block begins a new epoch with the entry `epoch`, whose `keys` are the new ones. With the reason `changed` or `stolen` the header of that block has the signatures of both pairs: of the keys in `previous` and of the keys in `keys`. With `lost` it has those of the new pair alone. The other blocks of the epoch have the signatures of the new pair. Who holds only the newest ids trusts the keys of an earlier epoch through a block with `changed`, and not through one with `stolen` or `lost`: there a header of the earlier epoch counts only when the chain of `prev` joins it to a later block that counts.

**After a restore.** When an older copy of the object store was put back, an owner can accept the loss. The next block then begins a new epoch with the entry `epoch` and the reason `restored`. Numbers above the last block that is left are used again, so a block is named by its epoch and its number together.

An object that stands right before that block and is no block, or not the next one, stays where it is. `skipped` names each of them in the order of the numbers, with `digest`: SHA-384 of the bytes of the object, written as a hash. The block names as `prev` the last block before these objects, or the zeros where there is none. A reader passes such an object only when the next block names it so. A number that is missing, or an object that is no block and that nothing names, is a fault.

Entries that `vor-verify` reads and that a later version writes:

| Kind | Members |
|---|---|
| `tombstone` | For a person: `ref`, `cause` (`erasure`), `by`, `second` (optional: who confirmed it) |
| `erasure` | `ref` (whose erasure was asked for), `said`, `note`, `by`, `second` (optional: who confirmed it) |
| `retention` | `class` (name), `min_days`, `max_days` (optional), `ground` (`law`, `claims`, `policy`), `from` (time from which it counts; absent: the time of its block), `state`, `by`, `second` (optional: who confirmed it) |
| `withdrawn` | `class` and `from` of a change that does not count yet: it is taken back. Also `state`, `by` |
| `review` | `scope` (`stream`, `sender`, `tenant`), `device_id`, `stream` (as the scope needs them), `from` and `to` (the time it covers), `result` (`clean` or `findings`), `said`, `note`, `by` |
| `writer` | `version`, `forms` (the SHA-384 hash of the list of forms of that version) |
| `alert` | `key`; and either `state` (`raised` or `cleared`), or `said`, `note` and `by` (what somebody says of it) |
| `hold` | `id`, `scope` (`stream`, `sender`, `person`, `tenant`), `device_id`, `stream`, `ref` (as the scope needs them), `said`, `note`, `state`, `by` |
| `release` | `hold` (the id), `said`, `note`, `state`, `by` |
| `checked` | `through` (the last block that was checked), `faults` (how many objects were damaged or missing), `state` |

`state` is what a deletion is judged by, after the entry. It is `sha384:` and the plain SHA-384 over the canonical JSON `{"classes":[...],"holds":[...]}`:

- `classes`: one object `{"class","changes"}` for each class that a `retention` entry named, in the order of the names. `changes` has one object for each such entry, in the order of the ledger, with its `ground`, `min_days`, and `max_days` and `from` where the entry has them. A change that does not count yet is in it too. One that was withdrawn is not, and a class without a change is left out.
- `holds`: one object for each hold that was not released, in the order of the ids, with its `id`, `scope`, and `device_id`, `stream` and `ref` where the entry has them.

`senders` in a header is the hash (zero byte first) over the canonical JSON of a list with one object for each sender, in the order of the device ids: `device_id`, `id`, `owner`, `sort`, `state` (`pending`, `active`, `retired`, `forked`), `key_ids` (the keys that count now, sorted), `block` (of the enrolment); and where the sender has them `class`, `next` and `next_from` (a class that counts from a time on), `previous` (the older sender it is linked to), and `past` (one `{"key_id","until"}` for each key that counts no more, in the order of the ids).

A member that would say nothing (an empty text, or 0 for `max_days` or `from`) is left out of the entry.

A tombstone may end only the first records of a stream: `first` is 1, and `last` is the last record of a segment. The rest stays readable.

The segments of one stream cover its records from 1 without a gap or an overlap, in the order of the ledger.

## Objects beside the ledger

These objects are sealed. A verifier without the keys of the installation cannot open them, and does not need to: the ledger holds their hashes.

| Object | Name under `<tenant>/vor/` | Plain form |
|---|---|---|
| Segment | `seg/<device>/<stream>/<first, 12 digits>-<last, 12 digits>-<16 hex>.seg` | JSON Lines. Line 1: `{"device_id","first","head","last","prev","record_schema","schema":"vor-segment/v1","stream"}`. Then the records `first` to `last`, then the seals, each as it came |
| Data key | `key/<device>/<stream>/<year and month, 6 digits>.key` | 32 bytes, sealed by the key service under `odin-vor-streams`, bound to the owner and to the full name of the object |
| Opening | `who/<ref>/<number>-<first 16 hex of the commitment>.who` | Canonical JSON `{"id","kind","name","salt"}`; `salt` is base64 of 32 bytes. Sealed under `odin-vor-persons` |
| Note | `note/<id>.note` | Canonical JSON `{"at","author","id","salt","text"}`. Sealed under `odin-vor-notes` |

A stored segment is the four bytes `VOR1`, a nonce of 12 bytes, and the plain form sealed with AES-256-GCM under the data key. The associated data is the full name of the segment, a line feed, and the full name of the key object.

The commitment of a `person` entry is the hash (zero byte first) of the canonical JSON of the opening. The `said` of an entry with a note is the hash of the canonical JSON `{"salt","text"}`.

## The export of a run

An export is two files.

`<run>.jsonl` is the run in the export form of Aviary (`aviary-export/v1`): a header, the records as they were signed, the keys, the seals and the entries of the installation log. `go/record` reads and checks it.

`<run>.vor.jsonl` is the evidence (`vor-evidence/v1`), JSON Lines:

1. `{"schema":"vor-evidence/v1","origin","tenant","device_id","stream","made_at"}`.
2. One line for each block shown: `{"header","entry_hashes","entries"}`. `header` is base64 of the signed header. `entry_hashes` has the hash of every entry of the block, in order. `entries` has the lines of the entries that are shown. Shown are the blocks with an entry about the sender or the stream, the block that began the epoch of the first of them, every later block that begins an epoch, and, when there are time stamps around the run, every block from the one that holds the last stamp before its first receipt to the one that holds the first stamp over its last receipt or a later block. A block shown only for that has its `timestamp` entries or none. Above 2,000 such blocks only the two with the stamps are shown.
3. `{"head"}`: base64 of the newest signed header.

The copy of the whole ledger is a tar file of the blocks, each under its name.

## The file of openings

`vor-verify --who <file>` reads JSON Lines: `{"ref":"vp_...","opening":{"id","kind","name","salt"}}`. An opening counts only when its hash is the `commit` of a `person` entry with that reference.

## The fixed files

| File in `testdata/format/` | What it is |
|---|---|
| `ledger/` | Nine blocks |
| `run.jsonl`, `run.vor.jsonl` | The export of a run of that ledger |
| `keys.json` | The run, the device, and the ids of the keys of the sender and of Vör |
| `who.jsonl` | One opening |
| `split/a.txt`, `split/b.txt` | Two signed headers of block 3 with two hashes |

The keys of these files are made from fixed seeds in the tests. They protect nothing.
