# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Summary]

StormByte Buffer is the byte-buffer module of the StormByte C++ suite.

It depends on [StormByte Base](https://github.com/StormByte-Suite/StormByte/releases/tag/3.0.0) 3.0.0, [StormByte-Logger](https://github.com/StormByte-Suite/StormByte-Logger/releases/tag/3.0.0) 3.0.0 and [StormByte-System](https://github.com/StormByte-Suite/StormByte-System/releases/tag/3.0.0) 3.0.0. Base is its own archive: Logger and System no longer bring it. This repository is not Base, Config, Crypto, Database, Logger, Multimedia, Network or System.

Public headers under `StormByte/buffer/` cover FIFO, SharedFIFO, Ring, Producer/Consumer, Hopper, Sink, Bridge, Pipeline and `StormByte::Buffer::IO` (buffered binary sources and sinks). Octet payloads are `StormByte::Safe::Binary`. Byte lengths are `StormByte::ByteSize`. `Hopper` and `Sink` count items with `StormByte::Size`.

If you landed here from a release link and have not read the tree:

- What this module is, how to build it, and short examples: [README.md](https://github.com/StormByte-Suite/StormByte-Buffer/blob/master/README.md)
- License: GNU Lesser General Public License version 3 or later, [LICENSE](https://github.com/StormByte-Suite/StormByte-Buffer/blob/master/LICENSE)

## [Unreleased]
[Unreleased]: https://github.com/StormByte-Suite/StormByte-Buffer/compare/4.0.2...HEAD

[4.0.2] - 2026-12-30

### Fixed

- `BufferedReader` keeps prefetching a sequential file after the cache
  reaches `MaxMemory`. History behind `Tell` is dropped down to a fixed
  lookback of 64 KiB up to 1 MiB (it leaves the configured `ReadAhead` and
  at least one `ReadChunk`, and there is none when `MaxMemory` is 64 KiB or
  less) once the bytes still ahead fall to half the live window. The worker
  then fills that window again instead of stopping because the cap is full,
  so the rest of the file is not read from disk one consumer request at a
  time. A seek back inside the lookback stays a hit, and the tail already
  cached at a known end of file is left in place. No public symbol or type
  layout changed.
- A read that misses and has to pull for itself asks for a full `ReadChunk`
  when `MaxMemory` can keep the surplus, not only the bytes the caller
  asked for. The rest stays ahead of `Tell`. `MaxMemory` of 0 is unchanged.
  No public symbol or type layout changed.
- `BufferedReader` keeps one earlier cache island across a far seek when
  `MaxMemory` still has room after the lookback and the live read-ahead
  window. The island is the bytes nearest the cursor that was left, so a
  seek back into it stays a hit. It is dropped when the live window needs
  the space. Sequential growth of `ReadAhead` toward `MaxMemory` is
  unchanged. No public symbol or type layout changed.

[4.0.2]: https://github.com/StormByte-Suite/StormByte-Buffer/compare/4.0.1...4.0.2

## [4.0.1] - 2026-12-27

### Changed

- `BufferedReader` prefetch starts at the configured `ReadAhead` and doubles
  toward `MaxMemory` only while the consumer lags the origin: several reads
  in a row must find that window already full. A read that arrives with a
  hole drops the window back to the floor, so a consumer as fast as the
  origin does not fill the cache. A request larger than the live window
  stays one floor past itself and does not raise the steady target.
  `Seek`, `Open` and reconfiguration restore the floor. `ReadAhead` of zero
  still disables prefetch. Trimming bytes already passed by `Tell` no longer
  copies the live span. Lookback within `MaxMemory` is unchanged.
- `BufferedWriter` keeps dirty bytes in offset-ordered islands up to
  `MaxMemory`. Contiguous writes grow one page, capped by `WriteTransfer`
  or, when transfer is unlimited, by one eighth of `MaxMemory` and never
  more than 32 MiB (the whole budget when that eighth is zero). A gap is
  another island and is never filled. The origin stays idle until a write
  does not fit. Pressure then blocks the caller, flushes one contiguous
  group, and accepts the waiting bytes before flushing anything else, so a
  slow disk is not given the whole cache. The group continues the device
  cursor when it can; otherwise it is the largest island at or after that
  cursor, which keeps a small seek island cached while a sequential run
  is streamed.
  `WriteThreshold` may release one finished group that does not contain
  the cursor, and does nothing until such a group exists. `Flush` and
  `Close` still materialise every island in offset order. When
  `WriteChunk` and `BackPressure` are both set, that lookback stays
  resident unless the budget is still full. Unlimited `WriteTransfer` is
  no longer treated as a 64 KiB page or push. `Flush` and `Close`
  still write every island before they return, and neither a pressure
  flush nor `Flush` moves `Tell`. A regression test seeks, overlaps
  islands and reads the origin back bit for bit. Write telemetry
  `Budget` reports the page-cache `MaxMemory` (`Cap` stays the ring).
  A read that missed the cache no longer pulls that range again when
  prefetch commits it while the read is waiting, so origin counters stay
  stable.
- `BufferedReader` no longer discards the span that ends exactly at `Tell`
  when the cache is over `MaxMemory`. That page is the lookback window: the
  bytes nearest the cursor stay (the tail behind `Tell` when the cursor sits
  on its last byte). A capped sequential read to EOF still serves a short
  seek back from RAM. On Windows, `tellg` after a read that lands on EOF is
  retried once so the prefetcher does not treat that end as a live range.

[4.0.1]: https://github.com/StormByte-Suite/StormByte-Buffer/compare/4.0.0...4.0.1

## [4.0.0] - 2026-11-10

### Added

- Optional allocation-free `AdmissionWaitObserver` on weighted Hopper/Sink
  `PushFor` calls reports paired transitions around actual admission waits,
  distinguishing local capacity from shared budget pressure without changing
  admission policy or accounting. Callbacks run on the caller thread outside
  Buffer locks; local bounds take precedence over shared-budget pressure.
- `ByteBudget::SharesIdentity` compares shared budget state without
  reserving, locking or changing counters, including after `Close()`; moved-from
  handles share no identity. Tests cover copies, independent, closed,
  zero-limit, unlimited, moved and concurrent comparison.
- Configurable `ReadChunk`, universal `WriteTransfer`, optional page
  `WriteThreshold`, atomic live IO configuration and non-I/O effective-transfer
  snapshots. Instrumented tests verify real origin requests, aggregation,
  bounded page payload, partial transfers and concurrent reconfiguration.
- `ReadChunk` is independent of prefetch: omitted or zero selects 64 KiB;
  public reads and peeks can assemble multiple bounded origin transfers.
- `WriteTransfer` caps every origin push, including direct writes, ring drains,
  page eviction, Flush and Close; omitted or zero is unlimited. `WriteChunk`
  retains its separate ring-unit/trigger role.
- `WriteThreshold` optionally drains contiguous bounded pages in the caller's
  thread to half the effective high watermark. Memory pressure, Flush, Close
  and reconfiguration override the watermark and flush residual data.
- Generic `QueueLimits`, weighted `TryPush` / bounded `PushFor`, `QueueStatus`,
  `Snapshot`, `CancelPending` and hopper `Abort`, usable through `Hopper<T>`
  and existing `Sink<T>` buckets. Optional item and byte limits apply
  independently; engaged zero is an active zero limit, absence is unlimited.
- Shared `ByteBudget` with immediate/bounded reservation, close/cancellation
  and RAII `Lease` charges for queues and concurrent work. Explicit lease
  copies share one aggregate charge across payload references; individual
  queues still count their own logical entry weights.
- Queue and budget snapshots distinguish current logical bytes/reservations
  from limits, peaks and backpressure statistics. Queries perform no I/O or
  capacity waits; these weights are not physical-memory or RSS measurements.
- Tests for shared budgets across buckets, co-writers and work; independent
  limits, live reduction/wakeup, oversize rejection even under local pressure,
  cancellation, EOF/Abort, destruction and
  allocation-failure rollback. Installed and extracted-ZIP consumers exercise
  the exported APIs through a separate shared-library provider.

### Removed

- **Breaking:** removed the protected scalar-policy constructors of
  `BufferedReader`, `BufferedWriter`, `BufferedLocationReader` and
  `BufferedLocationWriter`, and the old scalar constructor symbols of the file
  leaves. Derived coordinators pass `Parameters`, a complete configuration or
  resolved location knobs instead.
- **Breaking:** removed virtual dispatch for reader `ReadAhead`, `MaxMemory`
  and `MaxWait`, and writer `WriteChunk`, `BackPressure`, `MaxMemory` and
  `MaxWait`. Their getters/setters remain available as nonvirtual operations;
  configuration always goes through the coordinator's coherent policy.
- **Breaking:** removed binary compatibility with previous IO parameter-bag,
  location-knob and Hopper/Sink template layouts.

### Changed

- IO live setters serialize with session operations, apply a complete policy,
  and may block. Writer changes flush using the old policy; failure keeps that
  policy installed but cannot roll back origin I/O. Void setters throw
  `Buffer::Exception` on failure; `Configure` returns an explicit result.
- New IO policy/snapshot fields follow PascalCase. Complete policies transport
  wait limits as scalar `MaxWaitMilliseconds`; new budget DLL calls likewise
  transport scalar durations, keeping clock types and deadlines provider-local.
- Page mode no longer allocates a dormant ring. Ring snapshots distinguish
  logical admission capacity from actual power-of-two storage including a
  spare slot; transactional replacement temporarily accounts for both rings.
- Preserve `Capacity(key, 0)` as unlimited and legacy `Push` as an unweighted,
  nonthrowing operation. New weighted admissions preserve the item on failure
  and report oversize weights without enqueuing or waiting indefinitely.
- Queue EOF preserves entries and charges until Pop/destruction; Abort discards
  them. A shared lease stays charged until its last copy is released, including
  copies intentionally retained by a caller or concurrent job. Bounded waits
  and wake-all notifications do not promise strict FIFO producer fairness.

### Fixed

- Resize writer rings on reconfiguration, propagate flush failures, preserve
  nonseekable Peek/retry bytes, check queue arithmetic, and avoid whole-page
  block-writing copies. See README for memory accounting and policy semantics.
- Prevent ring storage growth while its worker borrows a drain span; retain
  partial-transfer progress on errors and avoid duplicate origin-byte counts.
- Release queue payloads/charges outside queue locks, reserve before weighted
  insertion, and roll back both storage and charge on recoverable allocation
  failure without consuming the caller's item.

[4.0.0]: https://github.com/StormByte-Suite/StormByte-Buffer/compare/3.0.0...4.0.0

## [3.0.0] - 2026-11-04

### Added

- Install `FindStormByteBuffer.cmake` so Base 3.0.0 can discover Buffer with its Logger and System dependencies. Verify consumers against an installed prefix and an extracted release ZIP.

### Changed

- **Breaking:** Require Base, Logger and System 3.0.0 and BuildMaster 2.1.5.
- Select dependency archives and publish Linux releases by architecture, libc and C++ standard library.
- Build and test the Linux amd64/arm64, glibc/musl, and GCC/libstdc++ or Clang/libc++ variants.

### Fixed

- Use the correct `:` separator when combining PGO runtime library paths, preserving inherited paths on musl.
- Reconfigure automatically when `VERSION` changes.
- Preserve compiler optimization defaults in manual Release builds; CPU selection comes from the toolchain and `ENABLE_LTO` remains independently configurable.
- Synchronize Pumper pause and cancellation with active transfers, distinguish source failure from EOF, and make live basic and IO telemetry counter reads race-free.
- Synchronize the shared FIFO extraction test and verify the extracted bytes, eliminating a timing-dependent CI failure without relaxing its expectations.

[3.0.0]: https://github.com/StormByte-Suite/StormByte-Buffer/compare/2.0.6...3.0.0

## [2.0.6] - 2026-11-02

### Fixed

- `Sink::Eof()` now closes its tracked writers in place without allocating, and `Sink::Abort()` closes all connected hoppers and discards queued items without allocating, so both lifecycle paths remain usable when memory allocation is exhausted.
- Selector callback tests destroy and free their provider-owned state explicitly instead of invoking an empty deleter, eliminating leaks detected by LeakSanitizer.
- The sink allocation-failure test explicitly skips unsupported platforms and AddressSanitizer builds, whose allocator conflicts with its glibc allocation interposition; ordinary Linux/glibc builds still exercise persistent allocation failure.

### Changed

- Updated the bundled StormByte dependencies to Base 2.2.3, Logger 2.0.6 and System 2.1.3.
- Rebuild release packages against the refreshed Base, Logger and System releases, including their final audit fixes.

[2.0.6]: https://github.com/StormByte-Suite/StormByte-Buffer/compare/2.0.5...2.0.6

## [2.0.5] - 2026-10-28

### Changed

- Buffered-reader prefetch uses batches of up to 64 KiB instead of 4 KiB, reducing origin calls and worker wakeups for sequential reads. Each batch remains bounded by the requested read-ahead and memory budget; cancellation, seek, EOF and error behavior are preserved.
- Bundled builds use Base 2.2.2, Logger 2.0.5 and System 2.1.2.
- Require BuildMaster 2.1.3 and pin its bundled submodule to the published release.

### Added

- A deterministic prefetch regression verifies that 512 KiB needs eight origin reads rather than 128, checks every byte, and confirms that smaller cache budgets still bound the batch size.

[2.0.5]: https://github.com/StormByte-Suite/StormByte-Buffer/compare/2.0.4...2.0.5

## [2.0.4] - 2026-10-24

### Changed

- Bundled third-party StormByte dependencies now require the matching patch releases (Base 2.2.1, Buffer 2.0.4, Logger 2.0.4, System 2.1.1 where applicable) so a bundled build picks up the /arch:AVX change.


### Changed

- Windows Release optimizations use `/arch:AVX` instead of `/arch:AVX2`. The previous baseline required a Haswell-or-newer CPU (AVX2). `/arch:AVX` runs on Sandy Bridge and Ivy Bridge (including the i7-3770K) and later.

[2.0.4]: https://github.com/StormByte-Suite/StormByte-Buffer/compare/2.0.3...2.0.4

## [2.0.3] - 2026-10-23

### Changed

- Bumped the project version to 2.0.3.

[2.0.3]: https://github.com/StormByte-Suite/StormByte-Buffer/compare/2.0.2...2.0.3

## [2.0.2] - 2026-10-20

### Added

- `ENABLE_PGO` and `ENABLE_LTO`. Profile-guided optimization trains in `pgo-instr` and installs this build. Link-time optimization follows `ENABLE_LTO` (default ON) for every build type. Both apply to Buffer. Base, Logger and System are not rebuilt.
- Release archives include `THIRD-PARTY` (not `THIRDPARTY`: on Windows and macOS that name is the same path as the `thirdparty/` directory, so the file never landed in those zips). No third-party object code is compiled into this shared library. Base, Logger and System are linked at run time and keep their own notices.

### Changed

- CI builds with `ENABLE_LTO=ON`, `ENABLE_PGO=OFF` and `ENABLE_TEST=ON`, then runs ctest. Profile-guided optimization stays on the release workflow.
- `cmake/optimizations.cmake` is the same file as Base. On Release, and only when that language was not set from the outside, it appends `OPTIMIZATION_FLAGS_LINUX`, `OPTIMIZATION_FLAGS_MAC` or `OPTIMIZATION_FLAGS_WINDOWS`. Linux is `-O2 -march=x86-64-v3`, Apple is `-O2 -mcpu=apple-m1`, Windows is `/O2 /arch:AVX2`. There is no `/fp:fast` and no `/EHsc`. `cmake/pgo.cmake` is the same file as Base, so a forwarded list keeps its semicolons.
- Requires [StormByte-BuildMaster](https://github.com/StormByte-Suite/StormByte-BuildMaster) >= 2.1.0. An older install is not used; the `buildmaster` submodule supplies 2.1.2.
- Requires [StormByte Base](https://github.com/StormByte-Suite/StormByte/releases/tag/2.1.0) 2.1.0, [StormByte-Logger](https://github.com/StormByte-Suite/StormByte-Logger) 2.0.2 and [StormByte-System](https://github.com/StormByte-Suite/StormByte-System) 2.0.2. Each is a release archive (`stormbyte_component_url`) linked with `BACKEND=binary`. Base is declared here: Logger and System no longer carry it as a submodule. The archive matches this OS and C++ runtime: `libstdc++` or `libc++` on Linux and macOS, no runtime suffix on Windows. Doxygen include path is `${BUILDMASTER_INSTALL_INCLUDEDIR}`.
- **Breaking:** `Buffer::Exception`, `ReadError` and `WriteError` no longer format with `std::format`. A message with arguments replaces literal `{}` through `Safe::String::ReplaceToken`, the same rule as Base 2.1.0. `what()` stays `StormByte.Buffer: message`, `StormByte.Buffer.Read: message` and `StormByte.Buffer.Write: message`.
- Bumped the project version to 2.0.2.

### Fixed

- Prevented `BufferedWriter` from scheduling failed drains or calling derived origin hooks after `Close()` returns. `Flush()` now also wakes and fails when a concurrent close shuts the writer. Serialized reader prefetch with origin close to prevent post-close origin calls.
- `BufferedLocationReader` and `BufferedLocationWriter` no longer use a delegating constructor. Both classes are abstract, so GCC does not emit the complete-object constructor (`C1`), and the header constructor was the reference Multimedia's test library could not resolve under LTO. A leaf still passes `Parameters`. That bag is unpacked in the caller (it owns `Safe::Optional`) and only the resulting scalars cross the DLL. `m_io` is still created in this library.
- `-stdlib=libc++` and `-stdlib=libstdc++` do not count as custom C++ flags. If either is the only extra flag, Release still gets `-O2` and the CPU baseline.
- Bumped the project version to 2.0.3.
- `Hopper` and `Sink` admit an element aligned up to `__STDCPP_DEFAULT_NEW_ALIGNMENT__`. They used to require `alignof(std::max_align_t)`. Base's heap is `operator new(std::size_t)`, which returns 16-byte alignment on every supported platform. On macOS `max_align_t` is only 8, so the 16-byte `Safe::String` was rejected. A value aligned past what `operator new` guarantees is still rejected.
- Part of the port: the DLL does not return a `std::` object. `std::strong_ordering` is not a DLL ABI. clang-cl returns it through a hidden pointer and MSVC does not pass one, so a call into a clang-built Base wrote at address 0. Ordering is compiled by the caller from Base 2.1.0, where those operators are `STORMBYTE_FORCE_INLINE`. A signature that must return `std::` (`operator std::string`) is `STORMBYTE_FORCE_INLINE` in the header too. This archive must be built against that Base.
- `cmake/pgo.cmake` matches Base. MSVC PGO links with `/LTCG:PGINSTRUMENT` and `/LTCG:PGOPTIMIZE`. `/GENPROFILE` alone fails with LNK1220 because the current `link.exe` requires an `/LTCG` specification, and CMake's own `/LTCG` stays off so it does not replace the profile mode. The profile mode is `add_link_options` on this project, not `CMAKE_EXE_LINKER_FLAGS`. A nested `project()` inherits the cache and its compiler test links `cmTC_*.exe`, which was never instrumented, so `/LTCG:PGOPTIMIZE` aborted with LNK1266 (`cmTC_*.pgd` missing). The cache keeps a bare `/LTCG` so those `/GL` objects still link. A static dependency stays LTCG and is optimized by the link that owns the `.pgd`.
- Clang PGO drops `.profraw` files left by compiler probes before ctest, and `llvm-profdata merge` uses `-failure-mode=all`. A probe writes a few hundred bytes for `main`, with a padded empty symbol name. The default failure mode is `any`, so that one file aborted the merge even after the instrumented tests had passed.

[2.0.2]: https://github.com/StormByte-Suite/StormByte-Buffer/compare/2.0.1...2.0.2

## [2.0.1] - 2026-10-13

### Changed

- Updated dependency pins for BuildMaster, StormByte Logger and StormByte System, and bumped the project version to 2.0.1.

### Fixed

- Prevented a lost wakeup during buffered reader shutdown by publishing stop and prefetch-cancellation state under the worker wait mutex before notifying and joining. Added repeated idle-reader shutdown coverage.

[2.0.1]: https://github.com/StormByte-Suite/StormByte-Buffer/compare/2.0.0...2.0.1

## [2.0.0] - 2026-10-10

### Added

- `option(BUILD_SHARED_LIBS "Build shared libraries" ON)` in the project root. Shared is the default so a consumer can redistribute without triggering LGPL static-link obligations. Static is opt-in (`-DBUILD_SHARED_LIBS=OFF`). CI passes `-DBUILD_SHARED_LIBS=ON`. Third-party StormByte pins pass `ENABLE_TEST=OFF`.
- Nested `Parameters` on all buffered reader/writer levels, with knobs `ReadAhead`, `MaxMemory`, `MaxWait`, `WriteChunk` and `BackPressure`. Omitted knobs retain the previous defaults; omitting all device knobs makes `Setup()` probe. Brace-init and named `Parameters` are supported. Header-only bags use Safe-owned optional values; IO constructors resolve numbers, durations and probe flags. Pure knob and bag functions use ordinary inline definitions rather than `STORMBYTE_FORCE_INLINE`.
- `BufferedReader` page cache and logical seek. Consumed bytes remain in RAM up to `MaxMemory`; garbage collection evicts farthest from `Tell`. `Seek` updates `Tell` immediately, avoids moving the origin on a cache hit, and resumes prefetch with one `OriginSeek` when a later read leaves the cached range. `Tell` never lies.
- `BufferedWriter` dirty-page cache and logical seek. Writes are lazy until `MaxMemory`, `Flush` or `Close`; nearby corrections and far-future islands are supported while memory allows. Eviction prefers the oldest dirty page behind the origin cursor. `Seek` is logical; materializing a page (eviction, flush or close) moves the origin.
- Layered telemetry in `StormByte::Buffer` and `StormByte::Buffer::IO`. Read/write counters hold delivered/accepted bytes; IO telemetry adds cache/origin/seek/wait counters. `MeanRate` is the caller-visible effective rate (`ByteSize/s`), including cache hits, not device throughput. Telemetry handles are `const StormByte::Safe::Shared<…>`, stable for the life of the office; accumulators do not reset on close. Public writer `Flush` and the flush in `Close` count toward the rate; internal worker/GC drains do not. Flattening provides `operator StormByte::Safe::String` out of line and caller-side `STORMBYTE_FORCE_INLINE operator std::string()`. Writer `Cap` is the ring cap (`WriteChunk * BackPressure`, or 0 if the ring is off), published with the dirty snapshot. It is not `MaxMemory`.
- `BufferedReader::Available()`. Contiguous cached bytes at `Tell`. Does not call `OriginPull` / `OriginSeek` and does not wait for prefetch.
- `StormByte::Buffer::Pumper`. Takes a `Bridge` by move and runs `Passthrough` on a worker until EoF or failure. Starts in the constructor; the destructor joins. Nested `Parameters` with knobs `Chunk` and `HighWater`. `Chunk` `0` is automatic cycle size, not Bridge “current contents”. `HighWater` applies to the **input** only: omitted = `0` if the source is IO, otherwise the backend default (constexpr in the PIMPL `.cxx`); explicit `0` = no Pumper cap (intended when the IO source already limits itself). Non-IO sources are unbounded by design. `Toggle` pauses/resumes. `Cancel` is terminal (`Failed`, no restart). Telemetry is forwarded from the owned Bridge.
- `StormByte::Buffer::Pipe` (`pipe.hxx` / `pipe.cxx`). Nonpolymorphic, copyable callable stage owning `Safe::Function` with creator-context invoke, clone and release callbacks. `PipeInput` and `PipeOutput` are explicit synchronous endpoint borrows whose const functions forward stream operations; neither facades nor their copies may be retained after invocation. Text writes use length-aware views, including Base `Safe::String` conversions, without CString/WCString adapters. Callable state is allocated with `Safe::Heap::Allocate` and released by the creator callback. It is not a `std::unique_ptr`.

### Changed

- Doxygen external tagfiles now use HTTPS for downloads and cross-reference mappings; fix invalid references and comments reported during generation.
- **Breaking:** Port Buffer to StormByte Base 2.0.0. Owned text is now `StormByte::Safe::String` / `Safe::WString`; octet payloads are `StormByte::Safe::Binary`; pointer and clonable APIs use `StormByte::Safe`; Buffer telemetry derives from Base `StormByte::Telemetry` and measures operations with independent clock samples; Buffer exceptions accept Base-owned `Safe::String` messages.
- **Breaking:** Complete the DLL-boundary lifecycle contract for buffers, typed queues and worker handles:
  - `Producer` and `Consumer` keep the shared `Ring` behind `StormByte::Safe::Owner`; `Producer(std::shared_ptr<Ring>)` is removed. Copies share the Ring, whose retain/release callbacks remain in Buffer. Ring constructors, move operations and destruction keep private deque and mutex/condition-variable lifecycle in the provider; SharedFIFO construction and destruction of synchronization state are out of line. Caller-side range conversion delegates through Base-owned `Safe::Binary` rather than constructing provider storage in the caller.
  - `FIFO::HexDumpHeader()` and `Ring::HexDumpHeader()` return `StormByte::Safe::String` instead of `std::ostringstream`; custom overrides must update their return type. Formatting streams stay local to their implementation.
  - `BufferedReader::Size()` and virtual `OriginSize() const noexcept` return `StormByte::Safe::Optional<StormByte::ByteSize>`. Empty means unknown/unavailable, not a known zero-byte origin. File readers preserve an engaged zero; custom readers, including downstream Network overrides, must adopt the new signature in their owning repository.
  - IO parameter bags use `Safe::Optional<ByteSize>` for byte counts and `Safe::Optional<std::size_t>` for backpressure. Bag `MaxWait()` returns `const Safe::Optional<std::chrono::milliseconds::rep>&`; callers construct `std::chrono::milliseconds` from the signed count. Duration knobs and live IO getters remain unchanged. Absence, explicit zero, negative counts and the full millisecond representation range are preserved. IO and Pumper bag construction, copying and knob assignment may allocate and throw; copy operations are not `noexcept`, while moves and destruction remain nonthrowing. Safe callbacks retain storage lifecycle in its provider; unrelated private STL optionals remain private.
  - Pumper `Parameters::Chunk()` / `HighWater()` and its provider constructor use `Safe::Optional<ByteSize>` instead of `std::optional`. Omitted settings remain distinct from explicit zero: omitted/zero Chunk is automatic; omitted HighWater uses the input-kind default and explicit zero disables the cap.
  - `Sink<T>::Keys()` returns an independent ascending `Safe::Vector<int>` snapshot instead of `std::vector<int>`; copies remain independent after wiring changes or Sink destruction. The Sink coordinator is `Safe::Owner`. Wired hoppers are `Safe::Shared`. Buckets are `Safe::Map<int, Safe::Shared<Hopper<T>>>`, writers are `Safe::Set<Safe::Shared<Hopper<T>>>`, and the round-robin order is `Safe::Vector`. Hopper queue storage stays on Base's heap. Snapshot creator modules must remain loaded until release. The wait path is `Safe::Mutex`, `Safe::ConditionVariable` and `Safe::Atomic<std::size_t>`. A borrowed consumer wait is the same Safe pair. No public header exports `std::mutex`, `std::condition_variable`, `std::atomic` or `std::thread`.
  - `Hopper<T>` and `Sink<T>` require unqualified `Type::SafeValue` elements with nonthrowing default construction, move construction, move assignment and destruction, and `alignof(T) <= alignof(std::max_align_t)`. `Front` additionally requires nonthrowing copying. Arbitrary movable values, standard strings/containers/smart pointers and raw pointers are no longer admitted merely for being movable. Extended alignment is rejected at compile time; there is no standard-allocator fallback or shared-runtime exception.
  - `Sink<T>::Select` is `Safe::Function<Size(Size)>`, borrowed by `Pop(const Select&)` synchronously and never retained. Provider callbacks return `Safe::Status` and write their selected index through an output pointer. Only `Success` permits dequeue; missing context, failure or exceptions return default `T` without consuming items. Provider-owned captures are released by their provider, which must remain loaded through callback destruction. Caller-side callable adapters borrow the original mutable or move-only callable for that call only.
  - Exact-type `MaybeSafe` declarations cover the generic read/write interfaces, Producer/Consumer, Bridge/Pumper, Pipe/Pipeline, buffered IO bases and file leaves, telemetry and operation samples, IO Result/knobs and Pumper Parameters. `Hopper<T>` and `Sink<T>` are partial specializations of `IsMaybeSafe`, not the exact-type macro: the macro does not accept a class template. They are not unconditional `IsSafe` certification, are not inherited by derived types, and do not certify callback providers or arbitrary payloads. Buffer, Base, Logger where used, and every concrete/template/element/callback provider must remain loaded with compatible C++/STL ABI until release. Inline template callbacks are not automatically provider-local.
- **Breaking:** `StormByte::Buffer::Data` is gone. Octet payloads are `StormByte::Safe::Binary` from Base. `data.hxx` / `data.cxx` and `DataTests` are removed.
- **Breaking:** byte counts are `StormByte::ByteSize` (`FIFO`, `Ring`, `SharedFIFO`, `Producer` / `Consumer`, `Bridge`, `Pipeline`, `IO`). `Hopper<T>` and `Sink<T>` count items with `StormByte::Size` (`Capacity`, `Size`, `Buckets`, `Select`).
- **Breaking:** `AvailableBytes()` is `Available()`. The return type is already `StormByte::ByteSize`.
- **Breaking:** `ExternalReader`, `ExternalWriter`, `ExternalBufferReader` and `ExternalBufferWriter` are removed. `Bridge` borrows non-IO `ReadOnly` / `WriteOnly` tips directly; those buffers must outlive it. IO leaves remain owned by move.
- **Breaking:** `Pipeline::PipeFunction` and polymorphic `Pipe` inheritance with virtual `Run`/`Clone`/`Move` are removed. Construct `Pipe` from a copyable callable taking `const PipeInput&`, `const PipeOutput&` and `const Safe::Shared<Logger::Log>&`, or explicitly supply a `Pipe::Callback` provider. `Add(const Pipe&)` and Pipeline copies independently clone callable value captures; `Add(Pipe&&)` transfers context. Reference/shared captures still share their referents; move-only captures are rejected. Capture construction, cloning and destruction use creator callbacks and Base heap helpers; providers must remain loaded with a compatible ABI and template provider-locality must be audited. Buffers, threads and private synchronization remain in Buffer. `Pipeline` remains stream-only; IO joins through `Bridge` / `Pumper`, execution modes are unchanged, and `Process(Consumer, Shared<Logger::Log>, ExecutionMode)` keeps mode last.
- **Breaking:** `BufferedLocationReader` and `BufferedLocationWriter` sit between the engines and the file leaves. A location is file-like: named by `Location()` (`StormByte::Safe::String`, owned by Base), always seekable and sized. Path-only `Setup()` lives here.
  - `Device()` and the pure `OriginDevice()` return `StormByte::Safe::Shared<StormByte::System::Device>` instead of `System::Device` by value. A leaf may now hand out a `System::Device` subclass (for example a NIC device whose accessor is not a filesystem path) and the dynamic type survives, so overridden `Throughput()` / `Window()` are honoured and the caller can keep the object alive. Build the owner with `StormByte::Safe::Shared<StormByte::System::Device>::MakePointer<Leaf>(…)` so the object lives on Base's heap and crosses the DLL boundary safely.
  - New protected `virtual bool OriginDeviceUsable(const StormByte::Safe::Shared<StormByte::System::Device>&) const noexcept`. The default is the previous behaviour (non-empty owner and `operator bool()` true, which probes the stored path). A leaf whose identifier is not a filesystem path overrides it and never reaches the non-virtual path probe. An empty owner is always unusable.
  - `Setup()` stays `final`, calls `OriginDevice()` once, asks `OriginDeviceUsable()` and only then applies `Window()` on the dynamic object. When the device is not usable the per-leaf defaults (`ReadAhead`, or `WriteChunk` / `BackPressure` / `MaxMemory`) are kept. The device is never copied or sliced to the base type.
- **Breaking:** `BufferedFileReader` and `BufferedFileWriter` are `final`. `CreateDevice()` is gone. `Path()` (`const String&`) and `Location()` (`IO::Location`) are set on `BufferedReader` / `BufferedWriter` and do not change. A file leaf passes `Location::Local`. A socket on the lower layer can pass `Location::Remote`. The file leaves keep the plain `System::Device` and the real path probe, so their windows and defaults are unchanged.
- **Breaking:** IO constructors no longer take positional windows (`read_ahead`, `max_memory`, `write_chunk`, `back_pressure`, `max_wait`). One constructor per leaf: path plus that class’s `Parameters` (default `{}` = probe). Explicit zeros stay zeros; they do not probe.
- **Breaking:** `Buffer::Exception` uses `Exception::Path{"Buffer"}`. `what()` is `StormByte.Buffer: message`; `ReadError` and `WriteError` use `StormByte.Buffer.Read` and `StormByte.Buffer.Write`. Buffer-specific destructors are defined in this module. The message constructor takes `string_view`. A null `const char*` is not a message.
- **Breaking:** `Bridge` is a manual transfer again, not a worker. Public `Passthrough(ByteSize, Operation)` is the only transfer; `Operation::{Blocking, NonBlocking}` applies to the **read** tip; write `TryAgain` is retried until that call completes. `n == 0` is current contents (`Available()`). Non-IO tips are `ReadOnly&` / `WriteOnly&`. IO tips are stolen by move as the concrete leaf. `Failed()` is sticky. Continuous pumping is `Pumper`.
- Reader `Seek` is no longer “always `OriginSeek`”. A cache hit is O(1) on the origin. A miss still costs a real seek plus whatever the device does.
- Writer `Seek` exists and is part of the public contract. It is not guaranteed O(1) when the target is not in the dirty map or when eviction must drain pages first.
- Writer contract: lazy write up to `MaxMemory`. More random access needs more `MaxMemory` or islands get evicted (a real write + seek).
- Nested `BufferedReader::Telemetry` / `BufferedWriter::Telemetry` structs are gone. Counters live on the Shared objects; getters, not public fields.
- `LockFreeRing::FrontSpan` returns a snapshot copied under the wait mutex so a concurrent `Grow` cannot invalidate the pointer the drain worker is pushing.
- Origin I/O on the writer (`OriginSeek` / `OriginPush` / `OriginFlush` / `OriginOpen` / `OriginClose` / `OriginTruncate`) is serialized against the drain worker. `Flush` waits until the ring is empty **and** the worker has published the origin cursor (`!m_drain_run`).
- Dual license layout: `LICENSE` is the short header text; `COPYING.LGPLv3` is the LGPL text.

### Fixed

- Add opt-in stored notifications through `Hopper<T>::Notify(Safe::ConditionVariable&, Safe::Atomic<std::size_t>&)` and `Sink<T>::Notify(Safe::ConditionVariable&, Safe::Atomic<std::size_t>&)` for consumers whose wait mutex is independent of the queue mutex. Push, EOF, Sink closure (including an empty Sink) and wiring publish generation changes after state updates, preventing a notification between a false predicate check and atomic wait from being lost. Existing CV-only registrations still require external wait-mutex coordination. Registration propagates through current/new buckets, keyed/all wiring and fan-in; replacement and matching-owner removal synchronize both borrowed referents with in-flight notifications. Queue limits, blocking, writer accounting and Safe-owned element lifetimes are unchanged. All template providers and consumers must be rebuilt together because private Hopper/Sink implementation layouts changed; do not mix pre-fix and post-fix instantiations across DLLs.
- Export `Telemetry::OperationSample` from the Buffer DLL so consumers can use its out-of-line move, destruction and commit operations on Windows.
- Buffer operation telemetry no longer builds clock names from owner addresses, thread IDs or nesting depth. Each operation uses Base's independently timed `Clock::Sample`, allowing nested and concurrent measurements without name collisions.
- Exceptions from `Pipe::Run` and `Sink::Select` no longer escape `noexcept` execution paths: pipeline callback `Failure`, moved-from `Missing` and exceptions mark every output errored and wake waiters, while a failed selector returns default `T` without removing queued items. Pipeline copy assignment preserves the destination if callback cloning fails.
- Hopper observer replacement/unregistration synchronizes with in-flight notifications. Sink unregisters only its matching hopper registrations, so teardown does not clear a replacement observer. Borrowed condition variables must remain alive until `Unnotify()` returns; stop and join queue users before destruction. Allocation failure in nonthrowing queue operations terminates rather than weakening the lifetime contract.
- Exceptions from IO origin hooks are converted to `Status::Error`; `Open` reports setup failures as `false`, and `Device()` translates foreign exceptions to `StormByte::Buffer::Exception`. Reader and writer close results now include failures from their origin close hooks.
- Writer drain vs `Grow`: `FrontSpan` no longer aliases `m_storage` while the producer reallocates (Mac `patev-ring-only` corruption).
- Writer `Flush` returning before `m_origin_pos` was stored, which let the next `EnsureOrigin` land a patch on the wrong offset.
- Concurrent `FILE*` / `ofstream` use from the writer thread and the drain worker.
- Origin cursor after `OriginFlush` treated as untrusted until the next `EnsureOrigin` (Darwin). Sequential drain after that first realign does not seek again.
- `LockFreeRing` `Close`, `SetError`, `Clean`, `Drop` and `Consume` publish under the wait mutex. A parallel pipeline stage waiting on an intermediate ring could miss the wake and leave `Process` spinning on `IsWritable()`.
- Doxygen: broken `\ref` on the public reader header; private storage types not listed as public API.
- Exclude `Pipe` itself from its callable constructor before evaluating copyability, avoiding recursive concept satisfaction and consequent vector copy/move compilation failures with Clang/libc++.
- Missing virtual destructors on `BufferedLocationReader` / `BufferedLocationWriter`. Leaves stay `final` and do not declare `virtual` on the destructor.
- `BufferedReader` cache cost on large sequential reads (also through `BufferedLocationReader` / `BufferedFileReader`). Every contiguous pull rebuilt and copied the whole accumulated span, so a sequential scan was quadratic in the span size (a 182 MB file effectively stalled with the cache on). Spans are now extended and trimmed in place:
  - Contiguous or overlapping pulls reuse the span that opens the merged range and append only the new bytes.
  - Cache hits and span splits copy only the requested slice instead of the whole span.
  - Trimming the front of the span at `Tell` advances its read position and compacts lazily (amortized O(1) per evicted byte).
  - Prefetch no longer pulls past `MaxMemory` ahead of `Tell`, avoiding a tail rebuild on every refill.
  - Random-access semantics (overlaps, seeks, `MaxMemory`, eviction order, `ReadAhead`, telemetry, prefetch cancellation) are unchanged.

### Tests

- Stored-notification regressions force Push, final-writer EOF, empty Sink closure, explicit control wake and queued/closed wiring between a false readiness check and atomic wait. Additional Hopper/Sink tests cover registration before/after wiring, new buckets, all-bucket binding, fan-in, capacity preservation, counter replacement, legacy replacement, stale owner removal, rewiring and concurrent Push/EOF/wiring versus observer removal and borrowed-object destruction.
- `BufferedFileReaderTests` / `BufferedFileWriterTests` / `BridgeTests` construct IO with `Parameters` / knobs (`ReadAhead`, `MaxMemory`, `WriteChunk`, `BackPressure`). Path-only still probes.
- Predictable hex fixture, integrity of every `Read` after logical and cold seeks, `Tell` during a logical seek, telemetry prints via `*Telemetry()`.
- Writer close/flush integrity on hex files, holes, far islands, eviction + patch, ring-only / pages / direct knobs.
- Reader sequential regressions: many contiguous blocks merge into one replayable span (bytes and telemetry), capped sliding window, islands bridged by an overlapping sequential pass, and a 64 MiB sequential benchmark with cache / read-ahead off, cache only, windowed and full.
- Typed queue boundary regressions: negative/zero/positive key ordering, snapshot independence from later wiring, deep-copy/move behaviour and use after Sink destruction; shared hoppers retain queued items and EoF after producer destruction. Compile-time admission checks reject extended alignment, throwing construction and unsupported payloads while accepting supported Safe values and fundamental alignment. Borrowed mutable/move-only selectors preserve original captures; explicit Safe selectors cover status/output, missing context, exceptions and provider-owned release. Notification teardown covers matching observers and concurrent notification.
- Independent and nested telemetry samples, including moving a sample to another thread. Exact-type `MaybeSafe` assertions include rejection of inherited certification. Throwing pipeline stages set error in Sync, Async, Parallel and Async|Parallel modes.
- Throwing IO `OriginOpen`, `OriginPull` and `OriginDevice` hooks become IO result failures or Buffer-domain exceptions rather than leaking foreign exceptions.

[2.0.0]: https://github.com/StormByte-Suite/StormByte-Buffer/compare/1.4.0...2.0.0

## [1.4.0] - 2026-09-23

### Added

- `StormByte::Buffer::IO`. Buffered binary sources and sinks, separate from FIFO / Ring / Hopper. Public surface: `Status`, `State`, `Result`, `ToString`, `BufferedReader`, `BufferedWriter`, `BufferedFileReader`, `BufferedFileWriter`. `IO::Backend` is the PIMPL and is not a public include.
- `Status` / `Result` / `State`. `Ok`, `End`, `Error`, `Failed`, `TryAgain` plus a byte `count`. `TryAgain` is backpressure or a bounded `MaxWait`. `State`: `Idle`, `Missing`, `Directory`, `Permission`, `NotWritable`, `Fault`, `Unavailable`. `constexpr ToString` for `Status` and `State`.
- `BufferedReader`. Public base for a binary origin. Leaves implement `OriginOpen`, `OriginClose`, `OriginPull`, `OriginCanSeek`, `OriginSeek`, `OriginHasSize` and `OriginSize`. Optional `Setup()` runs once from `Open` before `OriginOpen`. Construction is `Unavailable`; a successful `Open` is `Idle`. `Close` is idempotent; `Open` is not. `operator bool` is Idle and not `EoF`.
- Reader `Read` / `Peek` into a `FIFO` or a writable `std::span<std::byte>`. Destination overwritten only on `Ok` / `End` with a non-zero count. Empty span is `{Ok, 0}`. FIFO `n == 0` serves the cached span at `Tell`. `MaxWait` `0ms` waits without limit.
- Reader `Seek` / `Tell` / `IsSeekable` / `IsSized` / `Size`. Absolute or relative only. End-relative is `Seek(*Size() + off, Absolute)` when sized. Seekable `Seek` always calls `OriginSeek`, including a cache hit. Non-seekable `Seek` is `Failed` and does not call the hook. Seek is not O(1). Cache is a map of owned spans; overlap merges; `MaxMemory` evicts farthest from `Tell`; `0` stores nothing and still serves from the origin. Prefetch stops on `Seek` and on move (`Rebind`); the next `Read` / `Peek` requests it again.
- `BufferedFileReader`. `ifstream` leaf, seekable and sized. Path-only constructor probes device throughput at `Setup` and sets `ReadAhead` (window clamped 16 KiB–1 MiB) with `MaxMemory` 1 MiB. Explicit `(path, read_ahead, max_memory)` keeps those knobs. Does not open in the constructor.
- `BufferedWriter`. Public base for a binary sink. Leaves implement `OriginOpen`, `OriginClose`, `OriginPush`, `OriginFlush` and `OriginTruncate`. Optional `Setup()` and `WillWrite`. No `Seek`. `Tell` is bytes accepted since `Open` or `Truncate`. `Close` flushes then closes; a flush failure is `Fault`.
- Writer `Write(const FIFO&)`, `Write(FIFO&)` and `Write(std::span<const std::byte>)`. Atomic. `WriteChunk` and `BackPressure` (in chunks): either knob `0` is direct; both `> 0` use an SPSC `LockFreeRing` capped at `BackPressure * WriteChunk` bytes. Overflow is `TryAgain`. `Dirty()` is unread ring bytes. `Flush()` drains the ring and calls `OriginFlush`.
- `BufferedFileWriter`. `ofstream` leaf, binary append. Creates the file when the parent exists (no `mkdir -p`). Path-only constructor probes the device at `Setup` and sets `WriteChunk` plus `BackPressure` 4. Explicit `(path, write_chunk, backpressure)` keeps those knobs. `Truncate` overwrites.
- Device throughput probe (private): Linux / Windows / macOS classification (HDD, SATA SSD, NVMe gen, USB, network at 80 % of NIC). Nominal rates, not a benchmark. Device knobs have no setters; `MaxMemory` and `MaxWait` stay settable.
- `LockFreeRing::FrontSpan`, `Consume` and `Write(std::span<const std::byte>)`.
- `ExternalWriter::Occupied`.
- `Bridge` pumps any `ExternalReader` / `IO` reader into any `ExternalWriter` / `IO` writer. `Drain` respects sink backpressure. Worker auto-drains; public `Passthrough` is gone. `high_water == 0` means no extra occupancy cap. The worker starts, including when `high_water` is 0. Pause is only `Drainer(Toggle)`.
- Two-argument `Bridge` constructors for `BufferedWriter` sinks:
  `Bridge(const IO::BufferedReader&, IO::BufferedWriter&)` and
  `Bridge(ExternalReader&, IO::BufferedWriter&)`. No occupancy cap at
  the Bridge layer. Same pump path as `high_water == 0`. Intended for
  `BufferedFileWriter` (WriteChunk / BackPressure already cap Dirty).
  Pairings into FIFO / SharedFIFO / Ring / Producer keep the
  three-argument constructor.

### Removed

- `Sink::Bind` and `Sink::Bind(int, Sink&)`. Wire with `To(key)` / `>>` / `<<`.

### Tests

- `BufferedFileReaderTests`. Fixtures under `test/files/`. Span `Read` / `Peek`, `Tell`, `Seek` (absolute, relative, end via `Size`, cache hit, `MaxMemory` 0), path-only vs explicit constructors, move with prefetch stopped.
- `BufferedFileWriterTests`. Temp files via `StormByte::System::TempFileName`. Direct `(path, 0, 0)`, path-only device knobs, Dirty / Flush / BackPressure / Truncate / move.
- `BufferedMeteredFileTests`. Selective override example (`BytesRead` / `BytesWritten`).
- Bridge coverage for pipe close-while-started, `high_water` 0, and the two-argument writer ctors (`test_io_uncapped_ctor`, `test_buf_to_io_uncapped_ctor`).

[1.4.0]: https://github.com/StormByte-Suite/StormByte-Buffer/compare/1.3.0...1.4.0

## [1.3.0] - 2026-09-20

### Added

- `Sink::Keys`, `Sink::Buckets`, `Sink::Contains`, `Sink::Empty(key)`, `Sink::EoF(key)` and `Sink::Ready(key)`. Query only. Missing key: `Empty` is true, `EoF`/`Ready`/`Contains` are false, `Buckets` is the wired count.
- `Sink::Pop(int key)`. Reads that hopper only. Waits until the key is wired or the Sink is closed. Empty hopper returns default `T` (same as `Hopper::Pop`). Does not interpret the key.
- `Hopper::Writers`, `Hopper::Ready` and `Hopper::Front`. `Front` copies the next item and does not dequeue; requires `std::copy_constructible<T>` (`shared_ptr`). Not a deep copy of the payload. `Writers` is the live writer count (starts at 1).

### Tests

- `test_hopper_front_peek`, `test_hopper_writers_and_ready`.
- `test_sink_pop_key`, `test_sink_query_unwired`, `test_sink_query_wired`.
- Hopper and Sink test files ordered by section name, then by test name.

[1.3.0]: https://github.com/StormByte-Suite/StormByte-Buffer/compare/1.2.0...1.3.0

## [1.2.0] - 2026-09-17

### Added

- `Hopper::Unnotify` and `Sink::Unnotify`. `Notify(cv&)` does not own the
  condition variable. After wiring, the Hopper outlives the consumer; the
  consumer must `Unnotify` before that CV is destroyed so a later producer
  `Eof` does not signal a freed object. `SignalConsumer` is a no-op when
  the pointer is null.
- `Sink::To(key)`, `Sink::operator>>` and `Sink::operator<<`. Same wiring
  as `Bind` / `Bind(key)` (writer, reader, co-writer). `Bind` stays as a
  `[[deprecated]]` wrapper for one or two releases.
- `Hopper::operator<<` / `Hopper::operator>>` and `item >> hopper`. Same
  as `Push` / `Pop`. Those methods stay.
- `Pipeline::Process` scopes a non-null logger with `Scope("Buffer/Pipeline")`
  before handing it to stages. `%c` identifies this module without using the
  thread-local component stack. Nested `log->Scope("Decode")` inside a stage
  becomes `Buffer/Pipeline/Decode` (or `Multimedia/Buffer/Pipeline/Decode`
  if the caller already scoped a parent). Pass the application or parent-module
  logger; do not pre-scope `Buffer/Pipeline`.

### Changed

- Optional Logger pin is [1.2.0](https://github.com/StormByte-Suite/StormByte-Logger/releases/tag/1.2.0)
  (`Scope` and hierarchical components).

### Tests

- `test_hopper_unnotify_before_cv_dies`, `test_hopper_notify_after_unnotify`,
  `test_hopper_stream_members`, `test_hopper_stream_item_into`.
- `test_sink_unnotify_before_cv_dies`, `test_sink_stream_operators`.
  Existing Sink tests use `To` / `>>` / `<<` instead of `Bind`.

[1.2.0]: https://github.com/StormByte-Suite/StormByte-Buffer/compare/1.1.2...1.2.0

## [1.1.2] - 2026-09-16

### Deprecated

- `Sink::Bind` (both overloads). Removed in 2.0.0.

### Fixed

- `Sink::Bind(key)` of a hopper this Sink already holds attaches the other Sink as a co-writer. `Sink::Eof` then closes that hopper only when the last writer closes, so extra producers can still `Push`. No new public methods.
- `Sink::Bind(key)` does not add a writer if the other Sink already writes that hopper. A second Bind of the same producer no longer leaves the hopper open after one `Eof`. `test_sink_rebind_same_writer_eof` waits up to 1s for that EoF (the remuxer hang).

[1.1.2]: https://github.com/StormByte-Suite/StormByte-Buffer/compare/1.1.1...1.1.2

## [1.1.1] - 2026-09-15

### Changed

- Bundled StormByte Logger is [1.1.1](https://github.com/StormByte-Suite/StormByte-Logger/releases/tag/1.1.1) (and transitively [StormByte Base 1.1.1](https://github.com/StormByte-Suite/StormByte/releases/tag/1.1.1)). The declared requirement stays Logger [1.1.0](https://github.com/StormByte-Suite/StormByte-Logger/releases/tag/1.1.0) or newer.

[1.1.1]: https://github.com/StormByte-Suite/StormByte-Buffer/compare/1.1.0...1.1.1

## [1.1.0] - 2026-09-13

### Added

- `Hopper<T>` — single-producer single-consumer (SPSC) typed queue (`Type::MoveConstructible`) with optional capacity ceiling, non-blocking `Pop`, `Push` wait when full, `Eof` signaling, consumer condition variable notification (`Notify`), and automatic null item discarding for `Type::SmartPointer` types.
- `Sink<T>` — integer key map of `Hopper<T>` buckets supporting `Bind` hopper sharing, terminal producer `Drain` mode, `Ready` check, Round-Robin or custom `Select` index chooser popping, and per-key `Capacity`, `Size`, and `Full` queries.
- Header implementation files `hopper.txx` and `sink.txx` installed alongside public headers (`*.txx` in `cmake/install.cmake`).

### Changed

- Updated dependency requirement to [StormByte Logger 1.1.0](https://github.com/StormByte-Suite/StormByte-Logger/releases/tag/1.1.0) (and transitively [StormByte Base 1.1.0](https://github.com/StormByte-Suite/StormByte/releases/tag/1.1.0)).
- Routed range and iterator byte APIs through StormByte Base type concepts (`Type::ByteInputRange`, `Type::ByteInputIterator`, `Type::SentinelFor`, `Type::SameAs`) instead of local standard-library constraints.
- Limited `Hopper<T>` and `Sink<T>` null-item filtering to `Type::NullablePointer` so only pointer-like values that can be tested for emptiness use the `!item` path.
- Documented `Sink::EoF()` contract: with hoppers, evaluates `true` when all hoppers are empty and `Hopper::EoF()` is `true`, even if this `Sink` itself did not call `Eof()`; binding a new key after `EoF()` returned `true` may return `EoF()` to `false`.

### Fixed

- Ported Buffer exceptions to `StormByte::Component`, preventing format-string overload ambiguity and correctly prefixing `ReadError` and `WriteError` messages.
- Moved virtual override definitions and destructors to compiled translation units so shared-library builds export stable vtables, RTTI and non-virtual thunks for GCC consumers, with polymorphic consumer coverage in each owning class test.
- Closed `Sink` and marked hoppers `Eof` atomically under `m_mutex` in `Sink::Eof` and checked closed state and `consumer.m_consumer` under lock in `Sink::Bind` to prevent concurrent `Bind` calls from creating un-marked hoppers or skipping consumer `Notify`.
- Marked `Sink` closed in destructor to safely unblock threads waiting in `Push` and `Pop`.

[1.1.0]: https://github.com/StormByte-Suite/StormByte-Buffer/releases/tag/1.0.0..1.1.0

## [1.0.0] - 2026-09-05

Initial public release of StormByte Buffer.

### Added

- Hierarchical interfaces: `Generic`, `ReadOnly`, `WriteOnly`, `ReadWrite`
- `FIFO` — grow-on-demand byte buffer (single-threaded)
- `SharedFIFO` — thread-safe FIFO with blocking reads/extracts
- `Ring` — concurrent ring (`shared_mutex`, many-to-many)
- `Producer` / `Consumer` — write/read handles over `Ring`
- `ExternalReader` / `ExternalWriter` — I/O adapters
- `Bridge` — chunked passthrough with optional flush-on-destroy
- `Pipeline` with `ExecutionMode`: `Sync`, `Async`, `Parallel` (combinable)
- Private `LockFreeRing` — SPSC intermediates between pipeline stages
- Lifecycle: `Close()`, `SetError()`, `EoF()`, `IsReadable()`, `IsWritable()`
- Non-destructive `Read` / `Peek` and destructive `Extract`, plus `*UntilEoF`
- Seek, Drop, Clean, Clear, HexDump
- Unit tests (FIFO, SharedFIFO, Ring, Producer/Consumer, Bridge, Pipeline)
- Project version read from the `VERSION` file
- CMake 3.28 floor

### Notes

- `FIFO` is not thread-safe; use `SharedFIFO` or `Ring` for concurrent access.
- `LockFreeRing` is private and only safe under single-producer / single-consumer use.
- Pipeline stages must `out.Close()` or `out.SetError()` when finished.
- Needs a C++26 compiler and StormByte Base ≥ 1.0.0.

[1.0.0]: https://github.com/StormByte-Suite/StormByte-Buffer/releases/tag/1.0.0
