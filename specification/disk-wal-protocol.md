# Disk WAL Protocol

The disk WAL keeps the write-ahead log on a device that belongs to one node. It implements
the `WriteAheadLog` trait of `wal-protocol.md`. It exists for one reason: an append is
durable after one device write, with no batch timer.

The upstream Java project removed its disk WAL from open source, so this format has no
upstream to match. Records, record frames and bulk headers are byte-identical to the
object WAL. Only the container is new.

## Terms

| Term | Meaning |
| --- | --- |
| Device | A raw block device, or a regular file allocated to its full size. Tests use an in-memory device |
| Block | 4096 bytes. Every device read and write is a whole number of blocks at a block-aligned position |
| Device header | Two blocks at the start of the device that describe the log. Each block is a slot, and the valid slot with the higher sequence is the current header |
| Ring | The rest of the device, used as a circular record area. One pass over it is a lap |
| Bulk | One bulk header followed by framed records, written together. The object WAL stores one bulk per object |
| Owner | The node whose WAL this is. The only node that ever opens the device |
| Host | The machine a node runs on. It opens a device by its path |

## Device assumptions

The protocol is correct on a device that behaves as follows.
[Measurements](#measurements) records where each item was observed.

1. A completed direct, synchronous write is on stable storage.
2. A write larger than one device command may land as any subset of its blocks if the
   host crashes.
3. A block that was never written may read as any bytes.

## Device layout

```
position   0          4096        8192                          capacity
           | slot 0   | slot 1    | ring                         |
```

`capacity` is a multiple of 4096 no larger than the device. The ring size is
`R = capacity - 8192`. Capacity is chosen when the device is formatted and is read from
the device header from then on.

### Device header slot

Each slot is one block. Fields are big-endian. Bytes after the CRC are zero.

| size | field | notes |
| --- | --- | --- |
| 4 | magic | `0x4457414C` |
| 4 | version | `1` |
| 8 | sequence | incremented on every header write |
| 8 | cluster | first 8 bytes of `md5(clusterId)` |
| 4 | nodeId | the owner |
| 8 | nodeEpoch | the owner epoch that last opened the log, `0` until the first open |
| 8 | capacity | fixed at format |
| 8 | startOffset | a bulk boundary. Recovery scans from here |
| 8 | trimOffset | inclusive trim watermark |
| 4 | crc | record frame CRC over the preceding 60 bytes |

- A header write goes to slot `sequence mod 2`, so the two slots alternate.
- A slot is valid when its magic, version and CRC are correct.
- The current header is the valid slot with the higher sequence.
- Header writes are issued one at a time, in sequence order. A crash during one can
  damage only the slot it targets, which is the older of the two.
- `startOffset` and `trimOffset` never decrease.

### Format

Format is its own operation. Opening a log never formats a device. Whether a device is
formatted for this cluster and node can be asked without writing it.

- Format writes both slots with `nodeEpoch` `0`, a random `startOffset` that is a
  multiple of 4096 below `2^62`, and `trimOffset` one below it.
- Format writes only when the device holds no valid header. On a device whose header
  names the same cluster and node it does nothing. On a device whose header names
  another cluster or node it fails.
- A device without a valid header is refused by every open. Unwritten blocks may read as
  any bytes, so the WAL cannot tell a new device from a damaged one. The application
  that embeds the engine decides when a device may be formatted.
- The random base means bulks left by an earlier format can never carry a matching
  offset.

### Logical offsets

Offsets are logical byte offsets that only grow. They never wrap.

```
position(offset) = 8192 + (offset mod R)
```

- A bulk starts at a block-aligned offset.
- A bulk that reaches the end of the device continues at position 8192. The owner issues
  two device writes for it. Nothing is skipped, so the log has no gaps.
- An offset is written at most once. See [Reset](#reset).

### Bulk

```
| bulk header (48) | record frame | record frame | ... | zero padding to a block |
```

- The bulk header is the object WAL header, version 1, unchanged: magic `0xEDCBA987`,
  startOffset, bodyLength, stickyRecordLength `0`, nodeId, nodeEpoch, trimOffset.
- `startOffset` is the offset of the first record frame, which is the bulk offset plus 48.
- `bodyLength` is the total size of the record frames.
- Record frames are the 24-byte frames of `wal-protocol.md`. A frame's `recordBodyOffset`
  is its own offset plus 24.
- Padding is zeros. The next bulk starts at the next block boundary.
- The size of a bulk is its header, frames and padding together.
- `trimOffset` and `stickyRecordLength` in the bulk header are written as the object WAL
  writes them and are never read. The device header is the trim authority.

A record's `RecordOffset.offset` is the offset of its frame.

### Bulk index

The bulk index holds, in memory, the offset and size of every bulk from `startOffset` to
the end of the log. Trim and reads by offset use it. The writer owns it. A recovery scan
builds it for the log it read and hands it to the writer. After a reset the writer
builds it from the bulks it writes.

## Write path

- `submit` places the record in the active bulk before returning. That fixes which bulk
  holds the record and its order within its own stream.
- A record that would grow the active bulk past `maxBulkBytes` seals it first and
  starts a new one. A single record larger than that forms its own bulk.
- When a bulk is sealed, its records are ordered by stream id and base offset and each
  is assigned its offset, exactly as the object WAL builds a bulk.
- There is no timer. When no bulk write is in flight and the active bulk holds records,
  the bulk is sealed and written at once.
- One bulk write is in flight at a time. Sealed bulks are written in offset order.
- The device is opened with direct, synchronous writes (`O_DIRECT` and `O_DSYNC`). A
  completed write is on stable storage. The WAL never calls fsync.
- Writes are blocking calls on a dedicated thread. A process cannot exit while its
  write is in flight, so no write of a dead process can land later.
- A buffer is aligned to the block size and is not modified while its write is in flight.
- When a bulk write completes, for each record in offset order the append listener
  runs, then its append is acknowledged.
- The listener runs on the writer thread, inside the runtime the WAL was started from,
  so it can spawn tasks. A WAL started outside a runtime gives its listener none.

### Failure

Any device write error fails the WAL. Every pending and later append, trim and reset
fails with `Failed`. The WAL never retries a write. A writer thread that dies, for
instance because the listener panicked, fails the WAL the same way.

### Limits

| Condition at `submit` | Result |
| --- | --- |
| The record is larger than `maxUnflushedBytes`, or its own bulk is larger than half the ring | `RecordTooLarge` |
| Unflushed bytes plus the record exceed `maxUnflushedBytes` | `OverCapacity` |
| The active bulk with the record added does not fit in the free ring space | `OverCapacity` |

- The owner may overwrite a position only after a device header recording the trim that
  freed it is durable. Free space is computed from the durable `startOffset`.
- On `OverCapacity` the engine queues the append and forces an upload, which trims.
  Trimming needs no append, so a full ring cannot block it.

## Trim

- `trim(offset)` releases every record at or below `offset`.
- An `offset` at or past the end of the log is taken as one below the end, so a trim
  never covers an offset that is not written yet.
- A trim at or below the current `trimOffset` writes nothing. It completes when a header
  covering it is durable.
- Otherwise the owner sets `trimOffset` to `offset` and `startOffset` to the boundary of
  the bulk that holds the first record above `offset`. When no record lies above it,
  `startOffset` is the end of the log.
- The owner then writes the next header slot. `trim` completes when that write is
  durable.

## Reset

`reset` starts an empty log that no earlier bytes can be mistaken for.

- The new `startOffset` is the current `startOffset` plus `R`. `trimOffset` is one below
  it. No scan is needed.
- Every bulk ever written fit in the ring above the `startOffset` of its time, so all of
  its offsets lie below the new `startOffset`.
- Every byte written before the reset now sits at a position whose expected offset is at
  least `R` higher, so its stored offset can never match.
- A reset is refused while an append is not yet durable.
- The owner accepts appends only after its first reset, and not while a later reset is
  being written.

## Single writer

The device is private to its owner. No other node opens it, so the WAL fences nobody.

| Threat | What rules it out |
| --- | --- |
| A second process on the same host | The exclusive open. On a block device it is `O_EXCL`. On a regular file it is a file lock. The second open fails |
| An earlier process of the owner | The same exclusive open. It succeeds only after the earlier process has exited, and a process exits only after its in-flight write. See [Write path](#write-path) |
| Another node's device at this path | The device header names the cluster and the node. A device that names another is refused |
| An opening with a stale epoch | The device header holds the epoch of the last opening. An opening at the same or a lower epoch is refused |
| A second host | Nothing in the WAL. The device must be attached to one host at a time |

The disk WAL does not stop an owner that the cluster has fenced. Such an owner can
still write its own device. Whether it can still commit what it wrote is decided above
the WAL, by the stream manager's epoch check.

## Opening

1. Open the device exclusively.
2. Load the current header. A device without a valid header is refused. `cluster` and
   `nodeId` must match, and `nodeEpoch` must be lower than the opening epoch.
3. Write a header carrying the opening epoch, with `startOffset` and `trimOffset`
   unchanged.
4. The engine recovers, uploads, then calls `reset`.

The engine drops recovered records of streams the owner no longer holds open and
records below a stream's committed end offset. An owner that returns after its streams
were given to other nodes therefore uploads nothing of theirs.

## Recovery

1. Read `capacity`, `startOffset` and `trimOffset` from the current header.
2. At each bulk boundary, a bulk is valid when all of these hold.
   - The bulk header magic is version 1.
   - `startOffset` equals the boundary offset plus 48.
   - `nodeId` matches the device header.
   - `nodeEpoch` is not lower than the previous valid bulk's and not higher than the
     device header's.
   - The bulk fits in the ring without reaching `startOffset` again, and `bodyLength`
     is filled exactly by record frames whose header CRC, body CRC and
     `recordBodyOffset` are all correct.
3. A valid bulk yields its records above `trimOffset`, in order. The next boundary is
   the end of the bulk.
4. The first invalid bulk ends the log. Nothing after it is read.
5. A device read error fails the recovery. It never ends the log.

Stopping at the first invalid bulk is correct because bulk writes are sequential and
acknowledged in order, so every acknowledged record lies in the valid prefix. A torn
write fails a frame check. Bytes from an earlier lap or an earlier format fail the
offset check.

## Trait mapping

| Trait member | Disk WAL behaviour |
| --- | --- |
| `start` | Runs [Opening](#opening) up to the header carrying the opening epoch |
| `recover` | The [Recovery](#recovery) scan as a stream |
| `reset`, `trim` | As above |
| `submit` | The [write path](#write-path). Fails with `NotInitialized` before the first reset |
| `AppendResult.next_offset` | The next frame's offset, or the end of the bulk for its last record |
| `confirm_offset` | The end of the last bulk whose write completed, and `startOffset` until one has |
| `get`, `get_range` | Direct reads located through the bulk index, with the frame checks of recovery |
| `metadata` | The device header's `nodeId` and `nodeEpoch` |
| `shutdown_gracefully` | Seals and writes the active bulk and waits for the in-flight write. The device closes when the WAL is dropped |

## Configuration

```
{id}@disk://{device path}?{parameters}
```

| Parameter | Default | Meaning |
| --- | --- | --- |
| `capacity` | the device size, rounded down to a block | Used by format. When the path does not exist it is also the size of the file that is created |
| `maxBulkBytes` | `262144` | Largest size of a bulk holding more than one record. Keep it at or below the largest write the device takes as one command |
| `maxUnflushedBytes` | `268435456` | Cap on bytes submitted but not yet durable |

### Sizing the ring

A bulk is at least one block. Under low load every record is its own bulk, so a record
of a few hundred bytes occupies 4096 bytes of ring. The ring must hold what the engine
accumulates between two uploads. With the engine's default 80 MiB upload threshold and
150-byte records that is about 2 GiB. A smaller ring still works, but each time it fills
appends wait for a forced upload.

## Requirements

- Linux. Other systems can run the tests against an in-memory device only.
- A device whose logical block size divides 4096.
- A device attached to one host at a time and used by one node.
- For a regular file, a file system that supports direct I/O, and the file allocated
  to its full size. A sparse file can run out of space on a later write, which fails
  the WAL.
- A path that does not exist is created as a regular file when the location carries a
  `capacity` that holds the header and at least one block. The file is created without
  a name, allocated to the capacity rounded down to a block, synced, and only then linked
  under the path. A crash before the link leaves no file. A path that already exists is
  never replaced: when two processes create it at once, one links it and the other opens
  it. Without a `capacity` a missing path is an error. Creating needs a file system that
  supports files without a name (`O_TMPFILE`), as ext4, xfs and btrfs do.

## Invariants

Invariant 1 of `wal-protocol.md` holds through the exclusive open and the private
device, not through an epoch check on every write. Invariants 2 to 5 hold as written,
with a completed device write in place of a completed PUT.

The disk WAL adds these.

1. Only the owner writes device bytes, after a format that wrote the first header.
2. An offset is written at most once.
3. A position is overwritten only after the trim that freed it is durable in a header.
4. `startOffset` and `trimOffset` never decrease.
5. Acknowledged records form a prefix of the valid bulks.

## Measurements

Amazon EBS, kernel 6.12.

One synchronous direct write in flight, io2 with 1,000 IOPS, `m7i.large`:

| Write size | Median | p99 |
| --- | --- | --- |
| 4 KiB | 0.59 ms | 0.70 ms |
| 64 KiB | 0.73 ms | 0.86 ms |
| 256 KiB | 1.14 ms | 1.27 ms |

One synchronous direct 4 KiB write in flight by device, `c7i.4xlarge`:

| Device | Median |
| --- | --- |
| io2, raw device | 0.51 ms |
| gp3, raw device | 1.01 ms |
| gp3, file on xfs | 1.11 ms |

Appends through the disk WAL, io2 with 1,000 IOPS, 1 KiB records unless noted,
`m7g.large`:

| Producers | Appends per second | Median | p99 |
| --- | --- | --- | --- |
| 1 | 1,037 | 0.41 ms | 2.1 ms |
| 16 | 8,039 | 2.0 ms | 2.2 ms |
| 64 | 75,379 | 0.95 ms | 1.2 ms |
| 256 | 180,680 | 1.5 ms | 2.4 ms |
| 16, 16 KiB records | 10,872 | 1.4 ms | 2.3 ms |

- One producer already issues about 1,000 writes per second, the provisioned IOPS, so
  its tail is the device throttling.
- The device reports no volatile write cache and takes a write of up to 256 KiB as one
  command.
- A new device read as zeros only in its first 4 KiB. The rest read as other bytes.
- An owner restarted on its host opened in 5 to 200 ms.
- Recovery scanned 1.8 million records in 7.8 seconds.
- A second process could not open a device its owner held, and failed with `EBUSY`.
- An owner killed with `SIGKILL` was serving again 4 seconds later, with every
  acknowledged record.
- A process killed with `SIGKILL` during a 16 MiB direct synchronous write exited only
  after the write, in 100 of 100 rounds. It was in uninterruptible sleep when killed.
  The exit took 294 ms on average and 636 ms at most, and no byte of the write landed
  after it.

## Code layout

`s3stream-wal/src/`

| Path | Owns |
| --- | --- |
| `bulk.rs` | The bulk header, the record order inside a bulk, the size of a frame and of an encoded bulk, and encoding and decoding a whole bulk. The object WAL builds its bulks here, and its bytes do not change. Record frames stay in `s3stream-codec` |
| `disk/mod.rs` | The exported names |
| `disk/device.rs` | The block size and alignment, the device trait and the block-aligned buffer |
| `disk/host.rs` | The host trait: open a device path exclusively, and create a missing file at a size. The current host of the process |
| `disk/linux.rs` | The raw device and the host on Linux. The only code that calls the operating system |
| `disk/memory.rs` | The in-memory device, which can tear a write, fail reads and crash, and the in-memory host, which refuses a second exclusive open until its process exits |
| `disk/header.rs` | The device header: its two slots, creating, loading and storing it, and the digest that names a cluster |
| `disk/ring.rs` | Offset to position, reads and writes at an offset across the device end, free space, the size of a bulk on the device, the offset of its first record, the start of the next lap |
| `disk/index.rs` | The bulk index |
| `disk/writer.rs` | Sealing and writing bulks, limits, acknowledging in order, and every header write after the log is opened |
| `disk/recover.rs` | The recovery scan, which yields the records and builds the bulk index |
| `disk/config.rs` | The configuration and its URI |
| `disk/service.rs` | `WriteAheadLog` for a device: format, opening, and the constructor that opens a device path on a host |

A request the WAL will not serve fails with `Refused`: a location of another protocol,
a device that is not formatted, a header that names another cluster or node, an opening
at an epoch that is not above the header's, a second start, a capacity that does not
fit the device, a reset while appends are in flight, a read at an offset that holds no
record. A bulk found damaged by a read fails with `Recovery`.

## Tests

- One contract suite for the `WriteAheadLog` trait, in `contract.rs`, run against the
  memory, object and disk WALs.
- An in-memory device that can tear a write, fail a read, and keep bytes
  from an earlier lap or an earlier format, with a crash at every step. Recovery must
  return the acknowledged prefix.
- Trims delivered out of order, with a crash after each header write.
- Property tests for `ring.rs` and for header slot selection.
- Format on a device with no header, with this node's header, and with another node's.
- An owner restarted on its host recovers its log. A second open of a device its
  owner holds is refused.
- A listener that spawns a task, in the contract suite. A listener that panics fails
  the WAL.
