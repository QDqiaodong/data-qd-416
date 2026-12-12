# Live telemetry decimation

A trusted TCP loopback service accepts one JSON object per line. `sample` takes a registered `tag`, zero-based `index` and signed 16-bit `value`. Each input advances that source's cursor, including skipped samples. The result contains the index, policy generation and either the retained sample or null. The absolute source index modulo the stride determines retention. `policy` takes the `expected` generation and a new `stride`; updates and inputs serialize. State is in memory.

## Burst

`burst` atomically submits one compressed batch of paired readings for two sources on a single JSON-line header followed by a binary body. The header is `{"op":"burst","tags":[a,b],"start":s,"count":n,"expected":g,"size":k}`, where the two tags are distinct registered sources in channel order, `start` is the shared first absolute index, `count` is 8192–524288 pairs using the `sample` index domain, `expected` is a non-negative policy generation and `size` (1–3145728) is the byte count of the body immediately after the newline. Every numeric field must be an exact integer — booleans and floats are rejected. An invalid header answers one `{"error":"bad_header"}` line and closes the connection.

The body is exactly one complete dictionary-less zlib stream: a bad checksum, concatenated streams or trailing bytes are rejected. It decompresses into a sequence of packets holding 1–128 pairs. The low seven bits of the first byte store `run - 1`; with the high bit clear, that many literal pairs follow, and with it set a single pair follows and is repeated for the whole packet. Each pair is two little-endian signed 16-bit values in channel order. Packets must be complete and total exactly `count` pairs. A mid-body disconnect abandons the batch and closes the connection; a body that is fully gathered but malformed answers one `{"error":"bad_body"}` line and leaves the next byte at a fresh request boundary on the same connection.

A valid batch is judged at a single instant once fully received: first the generation (`{"error":"stale"}`), then that `start` immediately follows each source's last input (`{"error":"gap"}`). Both errors are single JSON lines, keep the connection usable and change no collector state. On success the whole batch becomes visible atomically, retained by the current generation's stride at the original absolute indices, and both sources additionally pin the two diagnostic clips below.

From all raw positions the service chooses two non-overlapping 4096-position clips (adjacency allowed), each aligned to a 4096 frame, maximizing the summed absolute channel difference over both clips; ties take the earliest first clip and then the earliest remaining clip. The success line is `{"generation":g,"clips":[x,y]}` with ascending absolute starts, immediately followed by both clips' uncompressed raw pairs in the same little-endian pair layout, after which the line protocol resumes. Even a clip that has since scrolled out of the replay window is delivered in full by this response. Pinned clip positions are exempt from decimation while they remain inside a source's most recent 32768 replay positions.

The compressed body is streamed through a bounded decompressor and the decompressed batch is written to a file-backed `mmap`, so neither a maximum uncompressed stream nor an over-declared bad batch lands on the Python heap; the server-side `tracemalloc` peak growth across the full burst workflow stays under 2 MiB.

## Replay

Every registered source keeps the replay basis for its most recent 32768 accepted positions: the acceptance generation, whether the position was retained, and the original value. Skipped positions are part of that basis, so a position both sources skipped is still checked.

`replay` takes `tags` (two distinct registered sources; array order selects the order of `samples`), integer `start` and `end`. The half-open range must be 1–32768 positions long, and both ends use the `sample` domain `[0, 2**53)`. One valid request is judged at a single instant:

- `{"error":"expired"}` if either source has evicted the start;
- `{"error":"not_ready"}` if either source has not yet accepted the last position;
- `{"error":"generation_mismatch","index":i}` for the earliest position whose acceptance generations differ — even if both sources skipped it. A window may cross a switch both sources made at the same position.
- `{"error":"invalid_replay"}` for bad parameters.

Any rejection is a single line and leaves cursors and policy generations untouched.

An admissible replay answers `{"status":"ready"}`, then one line per position available from both sources at approval time, in increasing `index`, each with the shared `generation` and the two original values as `samples`, then `{"status":"end"}` — also when nothing was comparable. Positions inside a pinned diagnostic clip are included even when the stride would have skipped them; all other positions still require retention by both sources. The snapshot is frozen at approval, so later policy changes or rolling eviction cannot alter it. At most two replays run at once; a valid request while both are taken gets `{"error":"busy"}`. A slot is freed when the replay ends or its reader disconnects, and a connection that read `end` can keep sending `sample`/`policy`/`burst` requests.

The per-source basis is compact (one byte of retention, eight bytes of generation and two bytes of value per position) and an approved replay holds only its own compact snapshot, so stalled readers keep the live path responsive and the Python heap bounded.

Python 3.11 standard library. The synthetic demo rejects an input gap and shows that index 1 is skipped and index 2 retained after a live stride change on the original session. `acceptance.py` runs the replay scenarios end to end (mismatch, cross-generation windows, two stalled offset replays while the stride advances two windows, the 500 ms request bound, the 4 MiB tracemalloc budget and disconnect recovery). `acceptance_burst.py` covers the burst protocol: the two acceptance clip selections, position 8193 pinning, six-block selection, truncated-packet resubmission, mid-pause `gap`, the 500 ms control-request bound, recoverable body errors and the 2 MiB burst heap budget including an uncompressed maximum stream and an over-declared bad batch.

```sh
python3 -B -m unittest -v
python3 -B demo.py
python3 -B acceptance.py
python3 -B acceptance_burst.py
python3 -B sampler.py probe reference
```
