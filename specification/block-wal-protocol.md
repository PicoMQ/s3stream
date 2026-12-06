# Block WAL Protocol

The block WAL keeps the write-ahead log on a raw block device. It implements the
`WriteAheadLog` trait of `wal-protocol.md`. It exists for one reason: an append is
durable after one device write, with no batch timer and no reservation read.

The upstream Java project removed its block WAL from open source, so this format has no
upstream to match. Records, record frames and bulk headers are byte-identical to the
object WAL. Only the container is new.

## Terms

| Term | Meaning |
| --- | --- |
| Device | A raw block device. A regular file also works, without reservations, for development. Tests use an in-memory device |
| Block | 4096 bytes. Every device read and write is a whole number of blocks at a block-aligned position |
| Device header | Two blocks at the start of the device that describe the log. Each block is a slot, and the valid slot with the higher sequence is the current header |
| Ring | The rest of the device, used as a circular record area. One pass over it is a lap |
| Bulk | One bulk header followed by framed records, written together. The object WAL stores one bulk per object |
| Owner | The node whose WAL this is. The only node that ever writes device bytes |
| Peer | Another node that has the device attached so it can take the WAL over |
| Takeover | A peer reading the owner's log to recover it. The peer opens the device in recovery mode, which never writes it |
| Host | The machine a node runs on. It opens a device by its path |
| Registration | A host's reservation key on the device. A host without one cannot write |
| Barrier | A condition that proves no earlier writer can still have a write acknowledged |

## Device assumptions

The protocol is correct on a device that behaves as follows.
[Measurements](#measurements) records where each item was observed, and
[To verify](#to-verify-before-release) lists the ones that were not.

1. A completed direct, synchronous write is on stable storage.
2. A write larger than one device command may land as any subset of its blocks if the
   host crashes.
3. Preempt and abort completes only after the victim's in-flight writes have finished
   or been aborted.
4. A write the device has accepted is applied or dropped within the settle time.
5. A registration belongs to a host, not to a process. It outlives the process, a
   detach and an instance stop. A controller reset on a host removes it, and so does
   attaching the device to that host again.
6. Re-registering a key over itself fails when the host is not registered, whether or
   not a reservation exists.
7. A block that was never written may read as any bytes.
8. A registered host's reserve of the All Registrants type succeeds, whether or not a
   reservation of that type exists. It fails for a host that is not registered, and on a
   device that holds a reservation of another type.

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
| 4 | magic | `0x424C4B57` |
| 4 | version | `1` |
| 8 | sequence | incremented on every header write |
| 8 | cluster | first 8 bytes of `md5(clusterId)` |
| 4 | nodeId | the owner |
| 8 | nodeEpoch | the owner epoch that last opened the log for writing, `0` until the first open |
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

Format is its own operation. Opening a log never formats a device.

- Format writes both slots with `nodeEpoch` `0`, a random `startOffset` that is a
  multiple of 4096 below `2^62`, and `trimOffset` one below it.
- Format writes only when the device holds no valid header. On a device whose header
  names the same cluster and node it does nothing. On a device whose header names
  another cluster or node it fails.
- Format joins before it writes. Peers may have reserved the device already, and a
  reserved device takes writes only from registered hosts.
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
the end of the log. Trim and reads by offset use it. A recovery scan builds it for the
log it read. After a reset the owner builds it from the bulks it writes.

## Write path

- `submit` places the record in the active bulk before returning. That fixes which bulk
  holds the record and its order within its own stream.
- A record that would grow the active bulk past `maxBytesInBatch` seals it first and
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
- When a bulk write completes, the append listener runs for each record in offset
  order, then the appends are acknowledged in that order.
- A write is acknowledged only while the owner's registration is verified. See
  [Verify](#verify).

### Failure

Any device write error, and any failed verification, fences the WAL. Every pending and
later append fails with `Fenced`. The WAL never retries a write. A fenced owner usually
sees a plain I/O error and only sometimes a reservation conflict, so the two are not
told apart.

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
- The owner accepts appends only after its first reset.

## Fencing

Single-writer is enforced by the device, through persistent reservations. On NVMe these
are NVMe reservations. On SCSI they are SCSI-3 persistent reservations. Linux exposes
both through the same `IOC_PR_*` calls.

| Item | Rule |
| --- | --- |
| Reservation type | Write Exclusive, All Registrants. Registered hosts may write, all others may only read |
| Key | First 8 bytes of `md5("{clusterId}/{nodeId}/{nodeEpoch}")` as a big-endian integer, with zero replaced by one |
| Registrants | The owner and every peer that has the device attached |
| Fencing a node | Removing its registration with preempt and abort |

All Registrants is required. With a single exclusive holder, a controller reset on the
holder erases the reservation and a fenced owner can write again. With All Registrants
the reservation lasts while any registered host remains.

A registration belongs to a host. Two nodes on one host would share one registration, so
each host runs one node.

### Operations

| Operation | Steps | Result |
| --- | --- | --- |
| Join | Register this node's key. If the host already holds an older key, replace it. Then reserve with the All Registrants type | `fresh`, or `replaced` when an older key of this host was replaced |
| Verify | Register this node's key over itself | `true`, or `false` on a reservation conflict |
| Remove | Preempt and abort with this node's key and the victim's key. On a reservation conflict, verify | `removed`, `absent` when the verification succeeds, `lost` when it does not |

- A node records when it joined each device. Its registration is settled once the
  settle time has passed since that join and a verification still succeeds.
- Join fails when the device refuses its reserve. Either the node was removed between
  its register and its reserve, or the device holds a reservation of another type and
  is not this cluster's to use.
- A node that finds its registration on a peer's device `lost` joins again. Its settle
  time starts over.
- A node joins its own device only while it opens it, at format and at start. Once its
  log is open it never joins again. If its registration is `lost`, the WAL is fenced and
  the node stops.

Linux note: `IOC_PR_PREEMPT_ABORT` takes this node's key in `old_key` and the victim's
key in `new_key`. A device refusal is a positive return value, `0x18` for a reservation
conflict, not an `errno`.

### Barrier

Before a node reads a log, no earlier writer may still have a write that can be
acknowledged. One of these must hold.

| Barrier | Why it is enough |
| --- | --- |
| The node `removed` the earlier owner's key | The device finished or aborted the victim's in-flight writes before the call returned |
| An owner's join on its own device `replaced` an older key of its host | The earlier owner ran on this host. The exclusive open proves that process has exited, and its writes completed before it could exit |
| The node's registration on the device is settled | An unregistered writer has been unable to start a write for the whole settle time, and any write accepted before that has been applied or dropped |

### Verify

The owner verifies its registration before it acknowledges, whenever its last
verification is older than `verifyInterval`.

- A write is acknowledged only if a verification that started no more than
  `verifyInterval` before the acknowledgement has succeeded. Otherwise the owner
  verifies first, then acknowledges.
- A failed verification fences the WAL.
- A fenced owner can therefore acknowledge nothing more than one interval after it was
  removed, even when the reservation itself has lapsed. It can never be registered again
  under its epoch.

Peers verify their registration on every attached device at the same interval, so that
the reservation keeps its redundancy.

### Redundancy

- Two nodes are the minimum: one owner and one peer to take over.
- Three nodes sharing each device are recommended. After one node is fenced, the
  reservation then survives a restart of either remaining host.

### Without reservations

`reservation=none` skips all of the above. It is for a single node and for tests. It
gives no protection against a second writer.

## Opening

### Owner

1. Open the device exclusively (`O_EXCL`). A second process on the same host fails here,
   before it can touch the registration.
2. Join, through a second handle on the device that is used only for reservation calls.
3. Load the current header. A device without a valid header is refused. `cluster` and
   `nodeId` must match, and `nodeEpoch` must be lower than the opening epoch.
4. When `nodeEpoch` is not `0`, remove the key of that epoch and wait until a
   [barrier](#barrier) holds. A log never opened has no earlier owner.
5. Write a header carrying the opening epoch, with `startOffset` and `trimOffset`
   unchanged. A takeover that targets an older epoch now refuses the device.
6. The engine recovers, uploads, then calls `reset`.

### Takeover

A peer opens the device in recovery mode. It never writes device bytes.

1. Verify the peer's registration. Join again if it was lost.
2. Load the current header. A device without a valid header is refused: a node that
   held streams has always formatted and opened its log, so a missing header is damage,
   never an empty log. `cluster` and `nodeId` must be the owner's, and `nodeEpoch` must
   not be higher than the requested epoch.
3. When `nodeEpoch` is not `0`, remove the key of that epoch. When the requested epoch
   differs, remove its key too.
4. A [barrier](#barrier) must hold: the key was `removed`, or the peer's registration is
   settled. If neither holds, the takeover fails and is retried.
5. Load the header again. If it changed, start again from step 2.
6. Recover with direct reads.
7. `reset` and `trim` succeed without touching the device.

A takeover is safe to repeat and safe to run twice at once. The engine drops records of
streams the owner no longer holds open and records below a stream's committed end
offset. This also requires the stream manager to accept a commit only at a stream's
current end offset.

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

| Trait member | Block WAL behaviour |
| --- | --- |
| `start` | Runs [Opening](#opening) up to the header carrying the opening epoch, or the takeover steps up to the second header load |
| `recover` | The [Recovery](#recovery) scan as a stream |
| `reset`, `trim` | As above for the owner. No device write in recovery mode |
| `submit` | The [write path](#write-path). Fails with `NotInitialized` before the first reset and with `Refused` in recovery mode |
| `AppendResult.next_offset` | The next frame's offset, or the end of the bulk for its last record |
| `confirm_offset` | The end of the last bulk whose write completed |
| `get`, `get_range` | Direct reads located through the bulk index, with the same frame checks as recovery |
| `metadata` | The device header's `nodeId` and `nodeEpoch` |
| `shutdown_gracefully` | Seals and writes the active bulk, waits for the in-flight write, then closes the device |
| `ReservationService::acquire` | Join, when called for the caller's own identity. Remove behind a barrier, when called with `failover`, for a takeover or for the owner's earlier epoch |
| `ReservationService::verify` | Verify |

## Configuration

```
{id}@block://{device path}?{parameters}
```

| Parameter | Default | Meaning |
| --- | --- | --- |
| `capacity` | the device size, rounded down to a block | Used only by format |
| `maxBytesInBatch` | `262144` | Largest size of a bulk holding more than one record. Keep it at or below the largest write the device takes as one command |
| `maxUnflushedBytes` | `268435456` | Cap on bytes submitted but not yet durable |
| `verifyInterval` | `1000` ms | How stale a verification may be when a write is acknowledged, and how often a peer verifies. A verification costs one device command |
| `settleTime` | `5000` ms | How long a registration must be continuous before it counts as a barrier |
| `reservation` | `device` | `none` disables fencing |

The device path must name the same device on every node that attaches it.

### Sizing the ring

A bulk is at least one block. Under low load every record is its own bulk, so a record
of a few hundred bytes occupies 4096 bytes of ring. The ring must hold what the engine
accumulates between two uploads. With the engine's default 80 MiB upload threshold and
150-byte records that is about 2 GiB. A smaller ring still works, but each time it fills
appends wait for a forced upload.

## Requirements

- Linux. Other systems can run the tests against an in-memory device only.
- Kernel 6.5 or newer to use reservations without `CAP_SYS_ADMIN`.
- A device whose logical block size divides 4096.
- One node per host.

## Invariants

Invariants 1 to 4 of `wal-protocol.md` hold. Invariant 5 holds in this form: recovery
yields at least the acknowledged records that are not yet uploaded, in order. After a
takeover the device is not emptied, so the owner's next recovery can also yield records
the takeover already uploaded. The engine drops them.

The block WAL adds these.

1. Only the owner writes device bytes, after a format that wrote the first header.
2. An offset is written at most once.
3. A position is overwritten only after the trim that freed it is durable in a header.
4. `startOffset` and `trimOffset` never decrease.
5. Acknowledged records form a prefix of the valid bulks.
6. A log is read only behind a barrier.
7. A node whose registration on its own device is lost stops. It does not join again
   under the same epoch.

## Measurements

Amazon EBS io2, 20 GiB, 1,000 IOPS, Multi-Attach, kernel 6.12.

One synchronous direct write in flight, `m7i.large`:

| Write size | Median | p99 |
| --- | --- | --- |
| 4 KiB | 0.59 ms | 0.70 ms |
| 64 KiB | 0.73 ms | 0.86 ms |
| 256 KiB | 1.14 ms | 1.27 ms |

Appends through the block WAL, 1 KiB records unless noted, `m7g.large`:

| Producers | Appends per second | Median | p99 |
| --- | --- | --- | --- |
| 1 | 1,037 | 0.41 ms | 2.1 ms |
| 16 | 8,039 | 2.0 ms | 2.2 ms |
| 64 | 75,379 | 0.95 ms | 1.2 ms |
| 256 | 180,680 | 1.5 ms | 2.4 ms |
| 16, 16 KiB records | 10,872 | 1.4 ms | 2.3 ms |

- One producer already issues about 1,000 writes per second, the provisioned IOPS, so
  its tail is the device throttling.
- A verification took 0.25 ms at the median and counts against the provisioned IOPS.
  Verifying on every acknowledgement halved the append rate.
- The device reports no volatile write cache and takes a write of up to 256 KiB as one
  command.
- A new device read as zeros only in its first 4 KiB. The rest read as other bytes.
- A takeover's fence, from join to the second header read, took about 3 ms.
- An owner was fenced mid-stream 12 times by a takeover, with 1 and 64 producers. Every
  acknowledged record was recovered in order, and the owner failed with `Fenced` within
  34 ms. The same held in 41 earlier runs with up to 16 raw writes in flight.
- An owner restarted on its host opened in 5 to 200 ms. An owner that had been fenced
  waited the settle time first.
- Recovery scanned 1.8 million records in 7.8 seconds.
- A second process could not open a device its owner held, and failed with `EBUSY`.
- A controller reset on a registered host removed only that host's registration.
- A registration was still present after its process was killed, after the device was
  detached from its instance, and after its instance was stopped.
- A host with no registration failed to verify, with and without a reservation present.
- An unprivileged process and a default container could register, preempt and write.
- A reserve of the All Registrants type succeeded for a registered host when another
  host already held it, and when the host held it itself. A reserve of another type, and
  a reserve from a host with no registration, failed with a reservation conflict.
- A second, non-exclusive open succeeded on the host that held the device exclusively,
  and a registration through it was accepted. A second exclusive open failed with
  `EBUSY`.
- Three nodes in default containers on three hosts, each owning one device and attached
  to all three, registered on every device. Each device reported the All Registrants
  reservation with three registrants.
- A host whose key had been removed could still read the device and could not write it.
- An owner frozen for longer than its node timeout was taken over by a peer in 190 ms.
  When it was resumed it failed with `Fenced` within one second.
- An owner killed with `SIGKILL` was serving again 4 seconds later, with every
  acknowledged record.
- A process killed with `SIGKILL` during a 16 MiB direct synchronous write exited only
  after the write, in 100 of 100 rounds. It was in uninterruptible sleep when killed.
  The exit took 294 ms on average and 636 ms at most, and no byte of the write landed
  after it.
- A controller reset during a 16 MiB write, 6 times. Each time parts of the write still
  landed after the reset began, the last one 0.2 seconds after it began. The write then
  failed with a reservation conflict. Writes submitted after the reset were refused and
  a peer never saw them.
- Three nodes with 4 GiB rings under about 180 MiB/s of appends, with one ring written
  more than twelve times over. One node at a time was frozen, powered off, killed or cut
  off from its metadata, then two nodes were frozen together, then all three were killed
  at once. Every acknowledged record was read back exactly once.

## To verify before release

| Question | Why it matters |
| --- | --- |
| Can a write submitted before a reboot become visible after it | The settle time. A controller reset was measured, a reboot was not |
| Do SCSI persistent reservations behave the same through the same calls | Azure and SAN support |

## Code layout

`s3stream-wal/src/`

| Path | Owns |
| --- | --- |
| `bulk.rs` | The bulk header, the record order inside a bulk, the size of a frame and of an encoded bulk, and encoding and decoding a whole bulk. The object WAL builds its bulks here, and its bytes do not change. Record frames stay in `s3stream-codec` |
| `block/mod.rs` | The exported names, and the digest that names a cluster and a registration |
| `block/device.rs` | The block size and alignment, the device trait, the reservation commands a device takes, and the block-aligned buffer |
| `block/host.rs` | The host trait: open a device path exclusively, read only, or for reservation calls. The current host of the process |
| `block/linux.rs` | The raw device, the reservation handle and the host on Linux. The only code that calls the operating system, and the only `unsafe` code |
| `block/memory.rs` | The in-memory device, which can tear a write, fail reads and crash, and the in-memory host. Several in-memory hosts can attach one device, which then holds their registrations and refuses writes as a reserved device does |
| `block/header.rs` | The device header: its two slots, creating, loading and storing it |
| `block/ring.rs` | Offset to position, reads and writes at an offset across the device end, free space, the size of a bulk on the device, the offset of its first record, the start of the next lap |
| `block/index.rs` | The bulk index |
| `block/writer.rs` | Sealing and writing bulks, limits, acknowledging in order, and every header write after the log is opened |
| `block/recover.rs` | The recovery scan, which yields the records and builds the bulk index |
| `block/reservation.rs` | Join, verify, remove and the barrier, as a `ReservationService` |
| `block/config.rs` | The configuration, its URI and the reservation mode |
| `block/service.rs` | `WriteAheadLog` for a device: format, opening and takeover, and the constructors that open a device path on a host as owner or for a takeover |

A request the WAL will not serve fails with `Refused`: a device that is not formatted, a
header that names another cluster or node, a capacity that does not fit the device, a
takeover whose barrier does not hold yet, an append in recovery mode, a reset while
appends are in flight, a read at an offset that holds no record.

## Tests

- One contract suite for the `WriteAheadLog` trait, in `contract.rs`, run against the
  memory, object and block WALs.
- An in-memory device that can tear a write, drop a write, fail a read, and keep bytes
  from an earlier lap or an earlier format, with a crash at every step. Recovery must
  return the acknowledged prefix.
- Trims delivered out of order, with a crash after each header write.
- Property tests for `ring.rs` and for header slot selection.
- Format on a device with no header, with this node's header, and with another node's.
- Every result of join, verify and remove against the in-memory host, including the
  barrier rules and a takeover that finds a changed header.
- An owner and a peer on two in-memory hosts that share one device: the takeover reads
  the log, writes nothing, and the owner's next append is fenced.
