# Live telemetry decimation

A trusted TCP loopback service accepts one JSON object per line. `sample` takes a registered `tag`, zero-based `index` and signed 16-bit `value`. Each input advances that source's cursor, including skipped samples. The result contains the index, policy generation and either the retained sample or null. The absolute source index modulo the stride determines retention. `policy` takes the `expected` generation and a new `stride`; updates and inputs serialize. State is in memory.

## Replay

Every registered source keeps the replay basis for its most recent 32768 accepted positions: the acceptance generation, whether the position was retained, and the original value. Skipped positions are part of that basis, so a position both sources skipped is still checked.

`replay` takes `tags` (two distinct registered sources; array order selects the order of `samples`), integer `start` and `end`. The half-open range must be 1–32768 positions long, and both ends use the `sample` domain `[0, 2**53)`. One valid request is judged at a single instant:

- `{"error":"expired"}` if either source has evicted the start;
- `{"error":"not_ready"}` if either source has not yet accepted the last position;
- `{"error":"generation_mismatch","index":i}` for the earliest position whose acceptance generations differ — even if both sources skipped it. A window may cross a switch both sources made at the same position.
- `{"error":"invalid_replay"}` for bad parameters.

Any rejection is a single line and leaves cursors and policy generations untouched.

An admissible replay answers `{"status":"ready"}`, then one line per position both sources retained at approval time, in increasing `index`, each with the shared `generation` and the two original values as `samples`, then `{"status":"end"}` — also when nothing was comparable. The snapshot is frozen at approval, so later policy changes or rolling eviction cannot alter it. At most two replays run at once; a valid request while both are taken gets `{"error":"busy"}`. A slot is freed when the replay ends or its reader disconnects, and a connection that read `end` can keep sending `sample`/`policy` requests.

The per-source basis is compact (one byte of retention, eight bytes of generation and two bytes of value per position) and an approved replay holds only its own compact snapshot, so stalled readers keep the live path responsive and the Python heap bounded.

Python 3.11 standard library. The synthetic demo rejects an input gap and shows that index 1 is skipped and index 2 retained after a live stride change on the original session. `acceptance.py` runs the replay scenarios end to end (mismatch, cross-generation windows, two stalled offset replays while the stride advances two windows, the 500 ms request bound, the 4 MiB tracemalloc budget and disconnect recovery).

```sh
python3 -B -m unittest -v
python3 -B demo.py
python3 -B acceptance.py
python3 -B sampler.py probe reference
```
