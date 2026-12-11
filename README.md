# Live telemetry decimation

A trusted TCP loopback service accepts one JSON object per line. `sample` takes a registered `tag`, zero-based `index` and signed 16-bit `value`. Each input advances that source's cursor, including skipped samples. The result contains the index, policy generation and either the retained sample or null. The absolute source index modulo the stride determines retention. `policy` takes the `expected` generation and a new `stride`; updates and inputs serialize. State is in memory.

Python 3.11 standard library. The synthetic demo rejects an input gap and shows that index 1 is skipped and index 2 retained after a live stride change on the original session.

```sh
python3 -B -m unittest -v
python3 -B demo.py
python3 -B sampler.py probe reference
```
