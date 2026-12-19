# Rust SDK update benchmarks

Run the ignored unit benchmarks in release mode, one at a time:

```sh
cargo test -p spacetimedb-sdk --locked --release --lib --no-default-features \
  bench_ -- --ignored --nocapture --test-threads=1
cargo test -p spacetimedb-sdk --locked --release --lib \
  bench_ -- --ignored --nocapture --test-threads=1
```

The last number on each result line is mean **nanoseconds per batch**. For
comparisons, use the same test bodies in both builds, pin the binaries to one
core, alternate the order of the builds, and compare process medians.

| Label | Timed work |
|---|---|
| `decode+pair N` | Decode a BSATN v2 table update with N old and N new `(u32, u32)` rows, match ordered primary keys, sum value changes, check the result, and drop the update. |
| `pk D I shape` | Construct and drop a diff from D decoded deletes and I inserts, including primary-key matching. `duplicates` reverses a sequence alternating between two keys. |
| `event N` | Construct and drop an event-table diff over N decoded rows. Excludes iteration and listeners. |
| `slice N` | Deliver N already decoded strings to one `on_initial` listener that sums their lengths. |
| `dispatch L N` | Dispatch N integers to L type-erased listeners that downcast and read each value. |
| `cache N` | Apply N inserts and N deletes to a reference-counted cache without secondary indexes, alternating between two disjoint sets of `u16` rows. |

`decode+pair` and `pk` isolate the raw diff path even when the SDK retains row
bytes. Only `cache` mutates the client cache. The measurements overlap and
should not be added together. They exclude transport, decompression, generated
table dispatch, queueing, and application work beyond the stated listeners.

## Local comparison

Median of seven interleaved release runs per build on CPU 6 of a Ryzen 9
9950X3D, Linux x86-64, Rust 1.93.0. Both benchmark builds used a temporary
copy of the SDK without the server and testing dev-dependencies or the
server-frame test. The baseline used the SDK at `62b6ec8d0` with the same
benchmark cases. The `dispatch` comparison isolates the change from iterating
the listener map per row to looking up a single listener once per batch.

| Mode and batch | Before | After | Speedup |
|---|---:|---:|---:|
| Cacheless `decode+pair 1` | 69.3 ns | 62.5 ns | 1.11× |
| Cacheless `decode+pair 16` | 436 ns | 121 ns | 3.60× |
| Cacheless `decode+pair 4096` | 114.7 µs | 10.1 µs | 11.35× |
| Cacheless `pk 4096 4096 reversed` | 116.8 µs | 74.0 µs | 1.58× |
| Cacheless `pk 4096 4096 duplicates` | 78.8 µs | 54.7 µs | 1.44× |
| Cacheless `slice 4096` | 120.3 µs | 0.96 µs | 125.6× |
| Cacheless `dispatch 1 4096` | 9.59 µs | 7.62 µs | 1.26× |
| Cacheless `dispatch 3 4096` | 28.5 µs | 28.5 µs | 1.00× |
| Default `slice 4096` | 120.5 µs | 120.5 µs | 1.00× |
| Default `cache 1` | 75.4 ns | 43.2 ns | 1.75× |
| Default `cache 4096` | 180.9 µs | 139.7 µs | 1.30× |

The largest gains depend on data layout. Matching keys in the same order
lets the SDK pair rows directly. Reordered keys still require searching or
hashing. Without `client-cache` or `retain-row-bytes`, `on_initial` can borrow
the decoded rows as a contiguous slice. With either feature, `on_initial_rows`
remains the way to avoid cloning the snapshot.

## Region 14 replay

This is an offline, single-threaded SDK benchmark. The input is the private
`STDBCAP1` capture used for the earlier BitCraft tests. Its 124,644 messages
include one identity, six snapshots (1,035,340 rows), and 124,637 transactions
(741,868 row occurrences, counting both sides of updates). Reconstructed gzip
streams have the recorded lengths and reproduce the original plaintext on
every frame. The capture did not retain the original compressed bytes.

The large synthetic cases are unusual here. Of 341,129 live table changes,
283,167 had one insert and one delete, and 31,607 had two of each. No live
table change had more than 39 possible pairs. Comparing the keys within the
two-row batches found 15,788 in the same order and 15,819 in reverse order.
The original SDK already borrowed single live pairs.

The native build used Rust 1.93.0, fat LTO, mimalloc v3, `streaming-decompression`,
`native-small-gzip`, and `tokio-websockets-rustls` with default features off.
The listeners received 357,614 updates, 25,491 inserts, 1,149 deletes and 49
snapshot batches. Both builds and both snapshot APIs produced the same
ordered digest across 124,644 messages and 384,303 callbacks.

### Update optimizations alone (before the codec and BSATN changes)

Seven interleaved release runs per build on CPU 6, comparing `62b6ec8d0`
with the working tree including the reverse-pair optimization. Times are
median thread CPU milliseconds per pass. The saving is the median of
`1 - after / before` for each adjacent pair, so it can differ slightly
from the ratio of the two medians. A negative saving means more CPU.

| Workload | Before (ms) | After (ms) | Paired CPU saving | Faster runs |
|---|---:|---:|---:|---:|
| Full capture, `on_initial_rows` | 252.110 | 252.403 | −0.38% | 3/7 |
| Full capture, `on_initial` | 259.317 | 252.550 | 2.73% | 7/7 |
| Six snapshots, `on_initial_rows` | 58.831 | 59.000 | −1.01% | 1/7 |
| Six snapshots, `on_initial` | 65.770 | 59.545 | 9.59% | 7/7 |
| All live transactions | 192.345 | 193.108 | −0.62% | 1/7 |
| 104,116 uncompressed transactions | 61.655 | 61.752 | −0.10% | 3/7 |
| 20,521 gzip transactions | 127.591 | 127.917 | −0.34% | 3/7 |

The consistent gain came from removing the snapshot clone in `on_initial`.
The existing borrowed API was already close to that cost. Live processing
was slightly slower. An earlier seven-pair run during verification showed
the same pattern: 8.60% less CPU for `on_initial` snapshots, 1.15% more for
`on_initial_rows` snapshots, and 0.24% more for live transactions.

### What the capture changed

The two-row reverse case can store both matches inline, in insert order,
after first checking for in-order matches so duplicate keys remain FIFO.
This skips three temporary vectors per occurrence. On CPU 6, the isolated
`pk 2 2 reversed` benchmark dropped from 28.27 to 3.02 ns when adding this
case to the other changes (seven interleaved runs, 2 million iterations
each). The earlier synthetic table predates this last change.

For comparison, a separate six-round run rotated all six permutations of
the baseline and the optimized builds with and without this special case.
Adding it retired 0.31% fewer user instructions on the full `on_initial_rows`
replay, including warmup and startup. Its CPU impact was small and varied
by subset: a median 0.25% saving overall and 1.14% more CPU on uncompressed
transactions compared with the optimized build without it. Neither optimized
build showed a consistent p99 improvement over baseline.

In a `perf record -e cycles:u -F 3999` sample of the optimized full replay
with `on_initial_rows`, approximately 53% of user cycles landed in gzip
decoding, table construction for DEFLATE, CRC, and gzip validation. The
corresponding shares were 71% for snapshots and 73% for gzip transactions.
On uncompressed transactions the largest individual symbol was the generated
`DbUpdate::try_from` (19%). These are sampled leaf symbols in an LTO build;
inlining limits attribution. They explain why speeding up matching alone
cannot produce a tenfold improvement on this capture.

### Codec and BSATN results

The most relevant comparison for `crafting-list` has CPU detection enabled
in **every build**. Starting with the update optimizations above, first
change the native gzip validator, then add BSATN `Bytes` decoding. Median
thread CPU times for six rounds covering all six orders on CPU 6:

| Workload | Before | Gzip change only | Gzip + BSATN | Paired CPU saving vs before |
|---|---:|---:|---:|---:|
| Full capture, `on_initial_rows` | 238.88 ms | 223.98 ms | 220.88 ms | 7.29% |
| Snapshots | 48.39 ms | 48.69 ms | 48.43 ms | −0.15% |
| Live transactions | 188.68 ms | 174.68 ms | 171.81 ms | 9.09% |
| Uncompressed transactions | 60.79 ms | 61.26 ms | 58.73 ms | 3.29% |
| Gzip transactions | 124.68 ms | 110.27 ms | 109.25 ms | 12.48% |

The combined build won all six comparisons on the full pass and each
transaction subset. Snapshots were effectively unchanged. In a separate
ten-pair `burst mixed borrow` run, p99 from frame start to last listener
fell from 7.35 to 6.45 µs. Measured from the start of each group of 32
ready frames, p99 fell from 74.52 to 68.28 µs. These are replay latencies.
The full process retired 6.35% fewer user instructions (`perf stat`).

- `native-small-gzip`: compute the run lengths and code-space contributions
  in the DEFLATE lookup table, then decode up to four runs per load. Keep
  checking both alphabets independently, including repeats crossing their
  boundary. The table costs 768 additional stack bytes. Isolated validation
  took 1,364 → 724 ns on CPU 11. Fast-path coverage stayed at 19,982 of the
  20,521 gzip transactions.
- BSATN: copy a validated borrowed payload into an exact-sized boxed slice
  that `Bytes` can adopt directly. This still allocates and copies the
  payload. The change alone saved 3.79% on the uncompressed transaction
  replay and 1.38% on the mixed replay compared with the gzip-only build.

With the standalone driver's original dependency features, the new changes
including runtime detection saved 12.09% (253.12 → 221.91 ms). Reframing
the same capture with Zstd took 152.71 ms on that final build, a further
31.07% CPU saving. All three builds matched on the ordered digest of the
full capture and each subset. Each ran once in each of six possible orders.

As a separate check, running the reproduction command below **including
the earlier update optimizations** against `62b6ec8d0` saved 13.85% with
`on_initial_rows` (256.49 → 221.38 ms) and 16.33% with `on_initial`
(264.80 → 221.25 ms). Both won seven of seven pairs.

#### Isolating CPU detection and codec choice

These comparisons include the update optimizations and precede the gzip
validator and BSATN changes.
All three variants used the same private Region 14 data and generated
bindings. Each ran once in each of the six possible orders on CPU 6. The
standalone replay resolved `flate2 1.1.11` and `zlib-rs 0.6.8` on both sides.
The workspace lock now uses `zlib-rs 0.6.9`.

| Median thread CPU per pass | Gzip, detection off | Gzip, detection on | Zstd, detection on |
|---|---:|---:|---:|
| Full capture, `on_initial_rows` | 252.55 ms | 239.21 ms | 156.93 ms |
| Snapshots | 59.38 ms | 49.03 ms | 41.37 ms |
| Live transactions | 191.80 ms | 189.67 ms | 112.87 ms |
| Uncompressed transactions | 61.12 ms | 61.39 ms | 60.77 ms |
| Compressed transactions | 128.27 ms | 127.02 ms | 49.54 ms |
| Tagged wire bytes | 61,615,319 | 61,615,319 | 62,353,710 |

With `default-features = false`, selecting `zlib-rs` alone on recent
`flate2` releases disables runtime CPU detection. Explicitly enabling
`runtime_detection` lets the library select hardware-accelerated CRC and
inflate routines where available. This saved 5.22% overall and 18.03% on
snapshots (six wins in six paired comparisons). The downstream `crafting-list`
application already enables detection via Cargo feature unification. Check
`cargo tree -e normal,features -i zlib-rs` for the `std` feature before
projecting this gain onto an application.

The original workspace lock also enabled detection indirectly through
`flate2 1.1.4` and `libz-rs-sys`. In an isolated `GzDecoder` test comparing
those original pins against the updated workspace pins, the six snapshots
took 28.78 → 28.43 ms and the gzip transactions 113.71 → 110.81 ms (seven
pairs, 8 MiB and 8 KiB output buffers respectively). That test bypassed the
SDK's native small-frame path and excluded BSATN and callback processing.

The Zstd column uses the server's level −2, checksum enabled, for exactly
the messages compressed in the capture. All variants matched on the ordered
message and callback digest. A separate native run of the browser's portable
`ruzstd 0.8.3` decoder verified the checksums and plaintext of all 20,527
Zstd frames against the capture. Compared with detection-enabled gzip, Zstd
saved 34.20% overall and 60.89% on compressed transactions at 1.20% more
wire bytes. This is a local re-encoding experiment; the captured server's
support for `.with_compression(Compression::Zstd)` is unknown. The SDK
default is unchanged. Pledging the input size to the Zstd encoder made
compressed transactions 2.96% slower in a separate seven-pair test. Reusing
a streaming Zstd context saved about 3 ms in an isolated transaction inflate
test but retained about 1 MiB per active context; neither change was adopted.

#### SIMD experiment

On the same CPU model, Rust 1.93.0, portable release build without LTO,
`fearless_simd` 1.3.0 selected AVX-512. These are isolated warm-cache
kernels, 25 shuffled rounds on CPU 23. Scalar here means a specialized
little-endian loop that LLVM can vectorize. Dispatch selects a CPU-specific
version of that loop. Both use the same generated field shapes.

| Per pass | Scalar / standard | Dispatch | Explicit SIMD |
|---|---:|---:|---:|
| 444,916 initial location rows | 251 µs | 251 µs | 251 µs |
| 430,629 initial claim tiles | 129 µs | 119 µs | 121 µs |
| Check 91,415 initial offsets | 21.4 µs | 4.7 µs | 5.7 µs |
| 75,306 live experience rows including vector allocation | 1,290 µs | 1,325 µs | 1,665 µs |

The offset check saved less than 17 µs over the six snapshots. The claim
tile gap disappeared in a repeat run. 90% of live row lists contained a
single row, so per-list dispatch is hard to amortize. A wire width alone
cannot establish that the generated type has fixed-width fields or that
its memory layout matches BSATN.

#### Fearless autovectorization in the SDK

The experimental `simd-row-offsets` SDK feature enables streaming
decompression and adds `fearless_simd` on x86-64. Use it with default
features off, without `retain-row-bytes` or `browser`. The check runs on
variable-width initial tables in the cacheless streaming connection decoder.
It does not run on live transactions. The default SDK features are unchanged.

For lists of at least 64 offsets on CPUs where Fearless detects its AVX-512
level, `Simd::vectorize` runs a Rust loop over adjacent pairs. The loop
combines comparisons with `&` so LLVM can evaluate multiple pairs at once.
The final offset is checked against the row buffer length first. Equal
offsets are valid. Short lists and other CPUs still use `is_sorted()`.

With fat LTO on CPU 6, the 29 captured lists (91,415 offsets) took 7.81 µs
with `is_sorted()` and 4.35 µs with the SDK helper. Forcing the same loop
through the AVX2 backend on this CPU took 13.46 µs. These are isolated
warm-cache medians over 25 rounds of 512 passes. LLVM emitted four masked
`vpcmpleuq` comparisons per AVX-512 loop iteration. Mutating each offset to
eight test values produced 731,320 decisions matching the expected bounds
and ordering checks. The saving of 3.46 µs across six snapshots is less than
0.01% of their roughly 49 ms replay time.

The SDK replay used the same working tree in both builds. The candidate
binary contained the vectorized loop, and both snapshot APIs produced
identical ordered callback digests with and without the feature.

| Region 14 replay | Feature off | Feature on | Paired CPU saving | Faster pairs |
|---|---:|---:|---:|---:|
| Six snapshots, `on_initial_rows` | 48.548 ms | 48.682 ms | −0.35% | 7/16 |
| Six snapshots, `on_initial` | 48.442 ms | 48.336 ms | 0.14% | 9/16 |
| Full capture, `on_initial_rows` | 220.003 ms | 223.240 ms | −1.51% | 0/8 |

Neither snapshot API showed a consistent gain. In ten more alternating
pairs under `perf stat`, the feature-enabled binary used 1.63% more CPU
on the full replay and 1.92% more on live transactions alone. Live
transactions never call this validator. Their retired instruction count
was essentially unchanged, while cycles increased 1.95%. Build layout
could contribute to this difference; the measurements do not establish
its cause. Leave the feature off for this workload.

#### Message size and row counts

The streaming decoder's 8 KiB scratch buffer gives a useful split for
profiling. Sizes here are **decompressed** BSATN bytes. Each insert, delete
or event list is counted separately, since those are the units a bulk row
decoder would see.

| Region 14 group | Messages | Largest row list | Longest offset array | Messages with a list of ≥64 rows |
|---|---:|---:|---:|---:|
| Initial snapshots | 6 | 430,629 | 33,062 | 6 |
| Live, ≥8 KiB | 539 | 30 | 7 | 0 |
| Live, <8 KiB | 124,098 | 39 | 4 | 0 |

In 527 of 539 large live updates, every list had at most two rows. Of
those 539 updates, 534 fit the 4 KiB compressed input threshold and
overflowed the previous 8 KiB buffer. That decoder streamed the remainder
after replaying the buffered prefix. The other five streamed directly.

#### Separate paths for snapshots and live updates

- **Snapshots:** for cacheless initial delivery without retained row bytes,
  the SATS derive can append a list of numeric products up to 128 bytes
  per row directly into the destination vector. It verifies the stride
  against the derived wire width and uses exact-sized chunks. This handles
  padded Rust structs without relying on layout, alignment or host byte
  order. Other types keep their ordinary field decoders. This path does
  not require `simd-row-offsets`.
- **Large gzip transactions:** `native-small-gzip` now allocates one 16 KiB
  output buffer per connection on first eligible use. The output limit is
  fixed independently of the untrusted gzip trailer. All 539 large
  updates all fit that limit and passed the single-block tree checks. Only
  successfully decoded transactions can bypass the streaming path here.
  Large snapshots, incomplete messages and unsupported blocks still use it.
- **Small messages:** uncompressed frames still decode directly from the
  input. Small gzip frames reuse the same buffer as larger transactions.
  Neither path performs CPU feature detection for offset validation.

Nine alternating pairs on CPU 6, starting from the previous optimized
working tree with `simd-row-offsets` off. Both builds used the same lockfile.
The times are medians per pass; savings use the median of paired ratios.

| Workload | Before | After | Paired CPU saving | Faster pairs |
|---|---:|---:|---:|---:|
| Full capture, `on_initial_rows` | 220.586 ms | 215.243 ms | 2.27% | 8/9 |
| Full capture, `on_initial` | 221.652 ms | 214.391 ms | 3.07% | 9/9 |
| Snapshots, `on_initial_rows` | 49.200 ms | 45.510 ms | 6.14% | 9/9 |
| Snapshots, `on_initial` | 48.214 ms | 45.260 ms | 6.39% | 9/9 |
| All live transactions | 171.465 ms | 168.748 ms | 1.53% | 8/9 |
| 104,116 uncompressed transactions | 58.240 ms | 57.645 ms | 0.92% | 7/9 |
| 20,521 gzip transactions | 110.299 ms | 107.585 ms | 1.94% | 8/9 |
| 19,982 gzip transactions below 8 KiB | 97.930 ms | 97.566 ms | 0.22% | 5/9 |
| 539 gzip transactions of 8 KiB or more | 9.935 ms | 7.820 ms | 21.35% | 9/9 |

Both snapshot APIs and all transaction groups matched on ordered message
and callback contents. Small gzip frames showed no consistent improvement.
The release replay binary's text size grew from 11,221,412 to 11,327,644
bytes (0.95%) with the generated bindings for this application.

In seven separate pairs, p99 time to the last listener for large gzip
updates fell from 28.34 to 23.86 µs (seven wins). Full-capture p99 was
flat at about 6.54 µs. With groups of 32 ready frames, full-capture p99
from the start of the group fell from 68.98 to 65.23 µs (six wins).

On the locally reframed Zstd fixture the snapshot changes saved 4.99%
(41.19 → 39.33 ms, seven wins). Comparing codecs on the final SDK build,
the full replay took 215.10 ms with gzip and 149.39 ms with Zstd, a paired
CPU saving of 30.60% (seven wins). This still requires server support.

A separate differential test compared native decoding (including fallback)
with the streaming reference for each gzip transaction. Each frame was
decoded before and after 39 single-bit changes, 13 truncations and five
appended size hints. All 1,210,739 comparisons matched on reserialized
messages or displayed errors, including 31,801 large-frame comparisons.

I tested additional inlining for boxed arrays and a separate branch for
single-element vectors. In six interleaved rounds, inlining alone saved
no consistent CPU on the full replay. Adding the singleton branch cost
5.38% overall and 8.77% on uncompressed transactions versus the build with
only the gzip and snapshot changes. Both experiments were dropped.

#### Decoder lifetime

The receive loop owns one `ConnectionDecoder`. Codec allocations are lazy
and local to the socket. Each message is an independent stream: checksums,
history and partial input never carry over to another message.

- The optional native libdeflate path already reused its decoder. The
  `flate2` path now reuses a gzip reader in both buffered and streaming
  configurations, including browsers. Reset at EOF drops the frame handle
  and optional header fields. A decompression error discards the reader.
- For native checksummed Zstd transactions the client keeps a one-shot
  decoding context. On this machine `ZSTD_sizeof_DCtx` reported 95,992
  bytes after all 20,521 transactions, compared with 1,013,560 bytes for
  the reusable streaming context. Other frame formats and large snapshots
  continue through the existing decoder.
- Brotli's Rust reader and `BrotliState` expose no whole-stream reset.
  The native path creates fresh state and reuses allocations through
  Brotli's allocator interface. It clears each block before reuse and
  retains up to 49 KiB of blocks plus bookkeeping.
- Zstd and Brotli share a single 16 KiB output buffer. They only bypass
  the ordinary decoder on complete, successfully parsed transactions.
  Oversized output and errors fall back to the original wire bytes.
  The optional diagnostic capture still performs its own decompression.

The codec comparison covers the same 20,521 compressed transactions
and six compressed snapshots, leaving all other frames untouched. Gzip
uses the original fixture (61,615,319 tagged bytes); Zstd −2 with checksums
(62,353,710) and Brotli quality 1 (66,346,160) are local re-encodings.
The Brotli encoders in 9.0.0 and 9.1.3 produced identical wire files here.

The workspace originally locked `brotli-decompressor` 6.0.1. Its reader
could allocate a 4 MiB ring for a short live message. In an isolated
inflate test on all 20,521 re-encoded transactions that reader took
about 967 ms; a pool retaining the full window still took about 904 ms.
Version 6.3.2 grows the ring as needed. Its ordinary reader took about
123 ms, and a single call to `BrotliDecompressStream` with reusable blocks
took about 110 ms. The workspace lock now selects `brotli` 9.1.3 and
`brotli-decompressor` 6.3.2. Downstream applications resolve their own
lockfiles. The replay fixture already used 9.1.1 and 6.2.0, which included
dynamic ring allocation.

With the fixture versions on the old build and the updated versions plus
decoder reuse on the new build, the full Brotli replay fell from 432.98
to 321.25 ms (25.85% paired CPU saving, five wins in five alternating
pairs). This comparison includes both the library update and the SDK changes.

With identical lockfiles (`brotli` 9.1.3, `brotli-decompressor` 6.3.2),
seven alternating pairs on CPU 6 isolated the connection decoder changes,
including the bounded transaction path. Times are median thread CPU per
pass; savings are the median of the seven paired ratios.

| Codec and workload | Previous decoder | Connection decoder | CPU saving | Faster pairs |
|---|---:|---:|---:|---:|
| Zstd, full replay | 150.757 ms | 143.396 ms | 4.78% | 6/7 |
| Zstd, compressed transactions | 48.496 ms | 42.636 ms | 11.94% | 7/7 |
| Zstd, snapshots | 38.917 ms | 38.691 ms | 0.62% | 7/7 |
| Brotli, full replay | 348.171 ms | 322.319 ms | 7.53% | 7/7 |
| Brotli, compressed transactions | 171.608 ms | 145.875 ms | 14.67% | 7/7 |
| Brotli, snapshots | 110.564 ms | 112.804 ms | −1.26% | 1/7 |
| Gzip, full replay | 216.981 ms | 215.193 ms | 0.64% | 6/7 |
| Gzip, compressed transactions | 106.871 ms | 106.684 ms | 0.06% | 5/7 |
| Gzip, snapshots | 45.897 ms | 45.162 ms | 1.17% | 5/7 |

Both listener APIs matched on ordered contents across all three codecs.
The largest gains were on live Zstd and Brotli traffic. Brotli snapshots
cost slightly more CPU; gzip transactions already reused libdeflate and
were essentially flat. The replay executable's text grew from 11,343,384
to 11,470,216 bytes (1.12%).

The persistent decoder and the ordinary streaming decoder matched on
902,924 transaction comparisons. For every compressed transaction, the
[differential test](region_replay/check_decoder.rs) checks the original
twice, seven truncations and one extra trailing byte. For gzip and Zstd it
also checks seven single-bit mutations per frame. It compares reserialized
messages or displayed errors, reusing the same decoder for the next case.

#### Rust CLI update dispatch

The capture's schema has 329 tables and views. Of 124,637 live transactions,
19,273 touch one table and 68,059 touch two. The 341,129 live table updates
never repeat a table within a transaction, although the protocol allows it.

- The generator groups transaction wire names by byte length and first byte,
  then verifies the complete name. A plain string match with the other parsing
  changes held constant took more CPU: the grouped match saved 19.17% on
  uncompressed transactions and 9.31% on all transactions in six paired runs.
- The generated parser walks query sets directly and pushes the first or next
  in-order table. Out-of-order and repeated entries still use binary search.
  Matching the incoming variant and checking the destination inside its arm
  reduced the compiled merge function from 954,673 to 22,606 bytes in the
  parsing comparison. Repeated entries still merge in wire order.
- Without a cache, the generated update can stay in callback order throughout.
  Each table's callbacks borrow its rows directly, avoiding a second vector
  of table diffs and a sort. With caching enabled, all tables and then views
  still apply before callbacks. Older bindings use the SDK's default method.

The local schema had gained two tables and one view, and some row layouts
had changed. For replay, the two additional tables were made private and
the additional view removed in a temporary schema copy. Both CLI versions
generated the same 329 wire names. The driver took only the update and diff
definitions from each generated `mod.rs`, retaining the capture's original
row types and parsers. Full current-schema bindings were tested separately
with synthetic WebSocket traffic.

With the connection decoder and other SDK optimizations already in place,
the combined generator and SDK dispatch changes gave the following results
in seven alternating pairs on CPU 6 (`on_initial_rows`, cache disabled).
The table reports median thread CPU per pass and median paired savings.

| Workload | Previous dispatch | New dispatch | CPU saving | Faster pairs |
|---|---:|---:|---:|---:|
| Uncompressed transactions | 57.064 ms | 43.863 ms | 22.88% | 7/7 |
| Gzip transactions | 106.588 ms | 102.116 ms | 4.20% | 7/7 |
| All live transactions | 166.568 ms | 148.744 ms | 10.72% | 7/7 |
| Full replay | 212.894 ms | 196.614 ms | 7.71% | 7/7 |
| Snapshots | 46.247 ms | 46.068 ms | 0.48% | 4/7 |

Snapshot timing was essentially unchanged. The replay executable's text
shrank from 11,467,532 to 11,021,572 bytes. Both snapshot APIs matched
the original ordered digest across 124,644 messages and 384,303 callbacks.
In six separate `perf stat` pairs for uncompressed transactions, median
user instructions fell from 3.766 to 3.128 billion and branch misses from
2.24 to 1.51 million. Those counters cover the whole replay process,
including warmup.

To isolate regeneration, both builds also ran with the same updated SDK
and identical dependency lockfiles. The old bindings used the SDK's
compatibility method. In seven alternating pairs the regenerated bindings
saved 23.76% on uncompressed transactions, 3.98% on gzip transactions and
11.31% on all live transactions. Full replay CPU fell from 214.618 to
196.887 ms with `on_initial_rows` (8.48%) and from 215.302 to 196.729 ms
with `on_initial` (8.66%). All five improved in every pair. Snapshot-only
CPU rose 1.05% and 0.33% respectively. These comparisons overlap; the
savings should not be added together.

#### Borrowing live transactions from WebSocket payloads

With regenerated Rust bindings and both `client-cache` and `retain-row-bytes`
disabled, the SDK can read table names and packed rows directly from a
WebSocket payload or a verified decompression buffer. It builds the typed
update once and sends it through the same FIFO as other messages. No reference
to the input allocation crosses that boundary. In particular, a small queued
transaction cannot keep an oversized socket read buffer alive. Owned fields
such as strings and vectors still allocate as needed.

The direct parser accepts v2 transactions up to 16 KiB with one row group per
table and fixed-size lists or empty offset lists. It also handles events and
repeated table names. If any part fails, the entire tentative update is dropped
before the normal parser runs. Active capture or debug logging, older bindings,
snapshots and other message types use the original envelope path. The limit
only controls the optimization; it imposes no new wire size limit.

On Region 14, 122,474 of 124,637 live transactions (98.26%) decoded directly:
103,162 uncompressed and 19,312 gzip. The remaining 2,163 included nonempty
offset lists. Both builds and both snapshot APIs produced the same ordered
digest across 124,644 messages and 384,303 callbacks. Seven alternating pairs
on CPU 6 with matching dependency locks gave these median thread CPU times
and median paired savings:

| Workload | `31d899c45` | Borrowed | CPU saving | Faster pairs |
|---|---:|---:|---:|---:|
| Uncompressed transactions | 45.100 ms | 27.030 ms | 39.85% | 7/7 |
| Gzip transactions | 111.082 ms | 104.373 ms | 5.78% | 7/7 |
| All live transactions | 157.466 ms | 133.326 ms | 15.15% | 7/7 |
| Full replay, `on_initial_rows` | 206.999 ms | 180.896 ms | 12.43% | 7/7 |
| Full replay, `on_initial` | 207.219 ms | 182.271 ms | 12.01% | 7/7 |
| Snapshots, `on_initial_rows` | 46.859 ms | 46.607 ms | 1.14% | 5/7 |
| Snapshots, `on_initial` | 47.006 ms | 47.006 ms | −0.72% | 2/7 |

Separate allocator-instrumented builds measured the following through
callbacks. The last column simulates a stalled parser by retaining every
decoder result before processing any callbacks.

| Workload | Allocation calls, before → after | Requested bytes, before → after | Backlog heap, before → after |
|---|---:|---:|---:|
| Uncompressed transactions | 1,578,127 → 415,641 | 125,061,911 → 53,869,817 | 67.80 → 48.38 MiB |
| Gzip transactions | 668,072 → 266,885 | 99,525,205 → 59,602,076 | 41.52 → 45.74 MiB |
| All live transactions | 2,246,199 → 682,526 | 224,587,116 → 113,471,893 | 109.31 → 94.12 MiB |
| Full replay | 2,417,908 → 854,235 | 310,768,774 → 199,653,551 | 115.85 → 100.66 MiB |

Live allocation calls fell 69.61% and requested bytes fell 49.48%. The live
backlog held 13.90% less heap overall. Typed rows can occupy more space than
packed row lists: the gzip-only backlog grew 10.18%. Both versions used
80-byte slots and released all measured backlog allocations when cleared.
These figures do not predict process RSS or normal queue depth.

#### Resident memory after parallel decoding

The opt-in `parallel-frame-decoding` path previously submitted even pairs
of buffered frames to Tokio's blocking pool. Each connection could have
eight jobs outstanding. With multiple connections the pool could retain
threads, decoder scratch and allocator pages long after callbacks finished.
The SDK now offloads batches of at least 32 frames, with up to four decode
jobs outstanding across connections in the process. This limits submitted
work, not the thread count of Tokio's shared pool. Smaller batches and
overflow run on the connection task after older batches. A connection that
encounters a full pool yields after processing its batch.

To separate this effect from row ownership, a Linux loopback probe used the
regional bindings, native gzip, streaming decompression, the downstream
WebSocket buffer patch and eight Tokio workers. The release executable used
mimalloc v3 with `MIMALLOC_ALLOW_THP=0` and `MIMALLOC_PURGE_DELAY=0` and
counted live requested Rust bytes with a global allocator wrapper. Nine
connections received a synthetic identity, six subscription responses
(the adapted Region 14 gzip snapshots on one connection, empty results on
the others), then the same recorded transactions. Each pass ended with an
empty subscription response per connection. Measurements began after all
nine `on_applied` callbacks, with the sockets still open. RSS came from
`/proc/PID/status`; the probe counted XP update callbacks and excluded
application indexes, database writers, TLS and downstream clients.

For the burst comparison each socket received all 124,637 live transactions
in 500 writes per pass, repeated three times. The numbers below are ranges
from two processes per build in alternating order. Post-pass RSS is the
median of four samples roughly 100 ms apart after the third pass. Peak is
the lifetime high-water mark (`VmHWM`). The baseline was `346fd8816` with
parallel decoding enabled. All four clients counted 1,016,523 XP updates.

| Nine simultaneous catch-ups, no pacing | Baseline | Limited offload |
|---|---:|---:|
| RSS after pass 3 | 333.7–388.4 MiB | 173.6–174.5 MiB |
| Peak RSS | 544.9–583.2 MiB | 246.3–261.9 MiB |
| Live requested Rust bytes after pass 3 | 2.00–2.37 MiB | 1.06–1.21 MiB |
| Process threads after pass 3 | 83–104 | 25–34 |

Spacing those same writes over three seconds per pass in a separate
two-pair run gave 71.6–78.4 MiB versus 37.8–38.8 MiB after pass 3. Both
builds kept up and counted the same XP callbacks. The absolute numbers
depend on scheduling, concurrent load and allocator history. These are
accelerated stress tests, not predictions of production RSS.

For a lighter workload, send 12 transactions per socket every 6 ms using
staggered offsets into the first 24,000 frames. One three-pass run (36 s
of traffic) ended at 24.9 versus 22.0 MiB RSS, 21 versus 9 process threads
and 199,098 XP callbacks in both builds. After 11 seconds idle RSS was
20.8 versus 22.0 MiB.

The largest difference came when a heavy catch-up was followed by
**continued light traffic**. After three unpaced passes, send 12 frames
per socket every 6 ms for 18 seconds, starting each socket 5,000 frames
farther into the capture. In two opposite-order comparisons, baseline RSS
was 372.6 and 408.3 MiB (89 and 101 threads); limited offload used 30.2 and
44.5 MiB (nine threads both times). All runs counted 1,114,972 XP updates.
The baseline kept scheduling small batches on the blocking pool throughout
recovery. With limited offload those jobs stopped, allowing idle blocking
threads to exit even while the sockets continued receiving updates.

Full idleness can reverse the result. In a separate six-pass unpaced run,
RSS fell from 468.2 to 199.3 MiB immediately after pass 6, but **rose**
from 70.3 to 126.7 MiB when sampled after another 11 seconds with no
traffic. At that point both processes had nine threads and under 1 MiB
of live Rust allocations. The baseline released more resident memory when
its blocking threads exited. This optimization does not guarantee lower
idle RSS or bound the queues feeding a stalled application.

### Reproduction

Use the [driver adapter](region_replay/build.py) with the `crafting-list`
checkout containing `f133c34a` and the private `region14.wire` fixture from
`heap-replay prepare CAPTURE WIRE`. Keep both files outside the repository:
they contain credentials and private rows. The adapter exports the baseline
SDK and the downstream replay driver into a fresh directory. It builds the
baseline, then copies the working tree sources and manifests for the SDK,
SATS, bindings macro and client API messages into the second build. The
scratch SDK exposes the connection decoder and `process_message` to the
driver. This adds no public API to the SDK.

```sh
# Run at the repository root with the dependencies cached for offline Cargo.
bench=sdks/rust/benches/region_replay
out=$(mktemp -d)/replay
python3 "$bench/build.py" /path/to/crafting-list "$out" \
  --fixture /path/to/sdk-borrowed-pair-842b520/ab
python3 "$bench/measure.py" "$out" /private/path/region14.wire --cpu 6 --pairs 7 --gzip-sizes

# Optional: compare codecs using one SDK build and the same messages.
"$out/target/release/zstd-wire" /private/path/region14.capture "$out/zstd.wire"
"$out/target/release/zstd-wire" /private/path/region14.capture "$out/brotli.wire" brotli
"$out/target/release/check-decoder" /private/path/region14.wire "$out/zstd.wire" "$out/brotli.wire"
mkdir "$out/codecs"
ln "$out/candidate" "$out/codecs/base"
ln "$out/candidate" "$out/codecs/candidate"
python3 "$bench/measure.py" "$out/codecs" /private/path/region14.wire \
  --candidate-wire "$out/zstd.wire" --cpu 6 --pairs 7
```

Pass `--baseline REV` to `build.py` to override the default `62b6ec8d0`.
The default comparison includes all SDK changes since that revision.
`--gzip-sizes` splits transactions using the last four bytes of each
verified single-member gzip fixture. It only applies to the gzip replay.
For Brotli, pass `--update-brotli` to `build.py` to use the workspace
lockfile's Brotli versions on both sides (requires Python 3.11+).
Use `"$out/brotli.wire"` as the input to `measure.py` for both builds
or as `--candidate-wire` to compare against the original gzip traffic.
Add `--runtime-detection` to enable `flate2` CPU detection for both
builds when modeling the downstream application's dependency graph.
To isolate Fearless autovectorization, pass `--compare-simd-offsets` to
`build.py`. This copies the working tree sources into both builds and
enables `simd-row-offsets` only for `candidate`. Cache `fearless_simd`
before the offline build. Compare the `snap` rows from `measure.py`.
For a generator comparison, pass `--compare-dispatch BEFORE/mod.rs AFTER/mod.rs`
and `--update-brotli`. Generate both files with `spacetime generate --no-config
--lang rust --module-def SCHEMA --out-dir DIR` using the respective CLI builds
and the same schema. The generated tables, wire names, keys and row types must
match the replay fixture. Both arms use the working tree SDK and the adapter
replaces only the dispatch definitions in the scratch bindings.
For the borrowed transaction comparison, use `--baseline 31d899c45
--compare-sdk-dispatch BEFORE/mod.rs AFTER/mod.rs --update-brotli` instead.
This pairs the previous generator with its SDK and the new generator with
the working tree. Verify the two saved lockfiles match. In check mode an
independent owned decode supplies the envelope digest; callbacks use the
same connection decoder and generated parser as the timed pass.

For heap measurements, repeat the build in another directory with
`--allocations`. Run each instrumented binary with `WIRE counts tx borrow`
and `WIRE queue tx borrow`. Substitute `raw-tx`, `compressed-tx` or `mixed`
for `tx` to change the selection. `counts` measures a warmed pass through
callbacks, adding the full requested size for every allocation and reallocation.
`queue` keeps one decoder result per input until the end of the pass and
reports live heap bytes before clearing the queue. It excludes the resident
input, preallocated slots, allocator overhead and any native codec allocations
outside the Rust global allocator. Use the uninstrumented build for timing.

`--fixture` selects the exact cached generated bindings and starting lockfile
used here. Without it, the adapter exports both from `f133c34a`. The pinned
driver registers row listeners for all 23 live tables and batch listeners for
all 49 snapshot tables. `borrow` means `on_initial_rows`; `slice` means
`on_initial`. The two versions and both APIs must agree on an ordered SHA-256
digest of decoded messages and callback contents, including both sides of
updates and each initial row. Hashing runs separately from timing.

Timing starts from resident wire bytes. It includes decompression, envelope
and generated row decoding, diff construction, callback dispatch to minimal
listeners and destruction. It excludes socket I/O, task queues, subscription
setup, and application work such as index construction. Each run warms up
once and averages four passes using thread CPU time. Separate runs of the
subsets need not sum to the full pass.
