/*
 * Copyright (C) 2024-2026 David C. Manuelda (StormBytePP)
 *
 * This file is part of StormByte-Buffer.
 *
 * StormByte-Buffer original source is dual-licensed:
 *
 * 1. GNU Lesser General Public License v3.0 (or later)
 *    You may redistribute and/or modify this file under the terms of the
 *    GNU Lesser General Public License as published by the Free Software
 *    Foundation, either version 3 of the License, or (at your option)
 *    any later version.
 *
 * 2. Commercial license
 *    Alternatively, this file may be used under the terms of a commercial
 *    license agreement with the copyright holder
 *    (David C. Manuelda <StormByte@gmail.com>).
 *
 * Both licenses apply only to original StormByte-Buffer source in this
 * repository. They do not cover other StormByte modules or any third-party
 * material shipped with this repository (including everything under
 * thirdparty/, and in particular the bundled StormByte-Logger tree and
 * the rest of the StormByte suite it vendors), which remains under its own
 * license.
 *
 * Neither license grants any patent rights. Any patent licenses required
 * to use this software or third-party components must be obtained separately
 * from the patent holders.
 *
 * StormByte-Buffer is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU Lesser General Public License for more details.
 *
 * You should have received a copy of the GNU Lesser General Public License
 * version 3 along with StormByte-Buffer. If not, see
 * <https://www.gnu.org/licenses/lgpl-3.0.html>.
 *
 * SPDX-License-Identifier: LGPL-3.0-or-later OR LicenseRef-StormByte-Commercial
 */

#pragma once

#include <StormByte/type_traits/safe.hxx>

#include <StormByte/buffer/fifo.hxx>
#include <StormByte/buffer/io/parameters.hxx>
#include <StormByte/buffer/io/telemetry.hxx>
#include <StormByte/buffer/io/typedefs.hxx>
#include <StormByte/buffer/telemetry.hxx>
#include <StormByte/buffer/typedefs.hxx>
#include <StormByte/buffer/visibility.h>
#include <StormByte/safe/optional.hxx>
#include <StormByte/safe/pointers.hxx>
#include <StormByte/safe/string.hxx>
#include <StormByte/type_traits.hxx>

#include <chrono>
#include <cstddef>
#include <memory>
#include <span>
#include <utility>

/**
 * @namespace StormByte
 * @brief Root namespace of the StormByte C++ suite.
 */
namespace StormByte {
	/**
	 * @namespace StormByte::Buffer
	 * @brief Buffer module of the StormByte suite.
	 */
	namespace Buffer {
		/**
		 * @namespace StormByte::Buffer::Backend
		 * @brief PIMPL coordinators for public Buffer types that are not IO.
		 */
		namespace Backend {
			/**
			 * @namespace StormByte::Buffer::Backend::IO
			 * @brief PIMPL coordinators for the public IO types.
			 */
			namespace IO {
				/**
				 * @class BufferedReader
				 * @brief Private implementation of @ref StormByte::Buffer::IO::BufferedReader.
				 */
				class BufferedReader;
			}
		}

		/**
		 * @namespace StormByte::Buffer::IO
		 * @brief Buffered binary sources and sinks.
		 */
		namespace IO {
			/**
			 * @class BufferedReader
			 * @brief Coordinated binary read source with optional prefetch and cache.
			 *
			 * Public base for byte origins. Callers take
			 * @c const BufferedReader&. Leaves implement only the
			 * @c Origin* hooks and may override @ref Setup and
			 * @ref CreateTelemetry. They do not override @c Read,
			 * @c Peek, @c Seek, @c Open, @c Close or @c Rewind.
			 *
			 * @par Binary only
			 * Octets only (@ref StormByte::Safe::Binary / @ref FIFO / @c std::span<std::byte>). No text mode.
			 *
			 * @par Session
			 * Construction leaves @ref State::Unavailable. A successful
			 * @ref Open moves to @ref State::Idle (armed, ready to read
			 * until a pull proves otherwise). @ref Close returns to
			 * @ref State::Unavailable and is idempotent. @ref Open is not idempotent:
			 * a second @c Open while Idle fails and leaves the state Idle.
			 * @c Close then @c Open is a valid round-trip.
			 *
			 * @c operator bool is true only when the instance is prepared to
			 * read: @ref State is Idle and not @ref EoF.
			 *
			 * @par Available
			 * @ref Available is the contiguous cached run at @ref Tell.
			 * It does not call @ref OriginPull or @ref OriginSeek.
			 * Zero means the next @ref Read must hit the origin (or is EoF).
			 *
			 * @par Read / Peek
			 * Wait for @p n bytes or origin end. @ref MaxWait of @c 0ms waits
			 * without limit and never returns @ref IO::Status::TryAgain.
			 * A positive @ref MaxWait caps the wait; timeout yields
			 * @ref IO::Status::TryAgain, destination untouched, state Idle.
			 * Origin failure during a pull is @ref IO::Status::Error; the
			 * destination is not written; session state becomes
			 * @ref State::Fault or @ref State::Unavailable.
			 *
			 * FIFO overloads: @c n == 0 serves the current cached span from
			 * @ref Tell. Span overloads: @c dest.size() is the request;
			 * an empty span returns @ref IO::Status::Ok and count 0 without
			 * consuming or pulling. There is no @c Read(n, span).
			 *
			 * @par Destination
			 * FIFO: overwritten on @ref IO::Status::Ok or @ref IO::Status::End
			 * with a non-zero count. Span: the first @c count bytes of
			 * @p dest are written; the remainder of the span is left as-is.
			 * Untouched on @ref IO::Status::Failed, @ref IO::Status::Error,
			 * @ref IO::Status::TryAgain, or End with count 0.
			 *
			 * @par Read vs Peek vs cache
			 * @c Read advances @ref Tell. Served bytes stay in the map until
			 * @ref MaxMemory eviction. @c Peek does not move @ref Tell.
			 *
			 * @par Cache map
			 * A seekable origin stores owned spans keyed by stream offset.
			 * Overlap and abutment merge, even past @ref ReadAhead.
			 * @ref MaxMemory is an approximate cap: overflow evicts the
			 * spans farthest from @ref Tell, not the whole cache.
			 * History behind @ref Tell is kept as a fixed lookback, from
			 * 64 KiB up to 1 MiB. It leaves the configured @ref ReadAhead
			 * and at least one @ref ReadChunk for the next pull. There is
			 * no lookback when @ref MaxMemory is 64 KiB or less. A seek
			 * inside that lookback is a hit. The tail already cached at a
			 * known end of file stays.
			 * One earlier island, the bytes nearest the cursor of the last
			 * far seek, is kept when lookback and the live window leave
			 * room. The live window wins when they no longer fit.
			 * @ref MaxMemory of 0 stores no cache. A non-seekable origin
			 * keeps a single forward span.
			 *
			 * @par Delayed seek
			 * @ref Seek moves only @ref Tell. The device cursor is unchanged.
			 * @ref Tell after Seek(x) is x; callers (AVIO included) must be
			 * able to trust that. Bytes delivered by the next @ref Read are
			 * always stream[Tell, Tell+n), from the map and/or the origin.
			 *
			 * Prefetch is suspended while Tell differs from the device
			 * cursor (a "fake seek"). The worker must not pull or
			 * @ref OriginSeek in that window: that would either move the
			 * device (so a later catch-up is no longer sequential) or
			 * commit bytes at the wrong stream offset. Prefetch resumes
			 * when Tell meets the device again (the catch-up read is a
			 * plain @ref OriginPull, not a seek) or when a hole forces a
			 * real @ref OriginSeek.
			 *
			 * A jump back into resident pages, then one or many Reads
			 * that stay in those pages, never seeks the origin. Reading
			 * past that window onto the old device position is still
			 * not a seek. Reading past a page whose hole is not the
			 * device cursor performs one @ref OriginSeek to that hole.
			 *
			 * @c SeekSavedFull / @c SeekSavedPartial close on the next
			 * @ref Seek or @ref Close. Full: the epoch started on a cache
			 * hit and never called @ref OriginSeek. Partial: it did.
			 * Small Reads do not decide; the epoch does.
			 *
			 * A non-seekable origin rejects Seek without the hook.
			 * Seek may block on prefetch cancellation.
			 *
			 * @par ReadAhead
			 * Zero disables prefetch. Otherwise it is the floor. The live
			 * window starts there and doubles toward @ref MaxMemory only
			 * while the consumer lags: several reads in a row must find
			 * that window already full. A read that arrives with a hole
			 * drops the window back to the floor, so a consumer as fast as
			 * the origin does not fill the cache. A request larger than
			 * the live window stays one floor past itself and does not
			 * raise the steady target. @ref Seek, @ref Open and
			 * reconfiguration restore the floor. Prefetch uses
			 * @ref OriginPull. Leaves must not buffer inside the hook.
			 *
			 * @par Policy setters
			 * @ref ReadAhead, @ref MaxMemory and @ref MaxWait take effect
			 * immediately. They are not deferred to the next Read. Lowering
			 * ReadAhead or MaxMemory may drop cached bytes that no longer fit.
			 * The setter does not return until prefetch is cancelled and the
			 * cache is trimmed. That wait is blocking even though it is not
			 * an origin pull.
			 *
			 * @par Telemetry
			 * @ref Telemetry returns a const @c StormByte::Safe::Shared of
			 * @ref StormByte::Buffer::ReadTelemetry. The user cannot reseat
			 * the handle. The office updates the same object. The dynamic
			 * type is @ref IO::ReadTelemetry unless a leaf overrides
			 * @ref CreateTelemetry. Accumulators start at construction
			 * and do not reset on Close. @c MeanRate is the caller rate.
			 *
			 * @par Movable, not copyable
			 * Move transfers @c m_io. Moved-from is Unavailable.
			 *
			 * @see IO::Status, State, Result, FIFO
			 */
			class STORMBYTE_BUFFER_PUBLIC BufferedReader {
				friend class StormByte::Buffer::Backend::IO::BufferedReader;

				public:
					/**
					 * @class Parameters
					 * @brief Reader knobs. A missing field keeps the base default (0 / 0 ms).
					 *
					 * Header-only bag with Safe provider-owned optional values.
					 * @note Construction and copying may allocate and throw.
					 */
					class Parameters: public ReaderParameters {
						public:
							/**
							 * @brief Construct an empty Safe-owned parameter bag.
							 */
							Parameters() = default;

							/**
							 * @brief Store reader knobs in Safe-owned optional values.
							 * @tparam Knobs Supported reader knobs.
							 * @param knobs Values to store.
							 */
							template<typename... Knobs>
							Parameters(Knobs... knobs): ReaderParameters(std::move(knobs)...) {}

							/**
							 * @brief Copy Safe-owned knobs; may allocate and throw.
							 * @param other Source bag.
							 */
							Parameters(const Parameters& other) = default;

							/**
							 * @brief Transfer Safe-owned knobs.
							 * @param other Source bag.
							 */
							Parameters(Parameters&& other) noexcept = default;

							/**
							 * @brief Release knobs through provider callbacks.
							 */
							~Parameters() noexcept = default;

							/**
							 * @brief Copy Safe-owned knobs; may allocate and throw.
							 * @param other Source bag.
							 * @return This bag.
							 */
							Parameters& operator=(const Parameters& other) = default;

							/**
							 * @brief Transfer Safe-owned knobs.
							 * @param other Source bag.
							 * @return This bag.
							 */
							Parameters& operator=(Parameters&& other) noexcept = default;
					};

					/**
					 * @name Lifecycle
					 * @{
					 */

					/**
					 * @brief Copy constructor is deleted.
					 */
					BufferedReader(const BufferedReader&) = delete;

					/**
					 * @brief Move constructor.
					 * @param other Instance to take from. Left Unavailable.
					 */
					BufferedReader(BufferedReader&& other) noexcept;

					/**
					 * @brief Virtual destructor. Stops the worker. Does not call Origin*.
					 *
					 * Leaves must call @ref Close in their destructor so
					 * @ref OriginClose still runs on a live vtable.
					 */
					virtual ~BufferedReader() noexcept;

					/**
					 * @brief Copy assignment is deleted.
					 */
					BufferedReader& operator=(const BufferedReader&) = delete;

					/**
					 * @brief Move assignment.
					 * @param other Instance to take from. Left Unavailable.
					 * @return *this.
					 */
					BufferedReader& operator=(BufferedReader&& other) noexcept;

					/**
					 * @}
					 */

					/**
					 * @brief Locator stored at construction. Does not change.
					 *
					 * A file path, @c socket://… or @c http://… . A file leaf's
					 * path is always a local filesystem path.
					 *
					 * @return Owned text. Empty if moved-from.
					 */
					const StormByte::Safe::String& Path() const noexcept;

					/**
					 * @brief Where @ref Path points. Does not change.
					 * @return @ref Location::Local or @ref Location::Remote. @ref Location::Local if moved-from.
					 */
					enum Location Location() const noexcept;

					/**
					 * @brief Whether the source is prepared to read.
					 * @return @c true if @ref State is @ref State::Idle and not @ref EoF.
					 */
					virtual explicit operator bool() const noexcept final;

					/**
					 * @brief Session state.
					 * @return Current @ref State.
					 */
					virtual enum State State() const noexcept final;

					/**
					 * @name Session
					 * @{
					 */

					/**
					 * @brief Arm the origin.
					 * @return @c true if @ref State is @ref State::Idle afterwards.
					 *
					 * Calls @ref Setup then the backend @c Open.
					 * Not idempotent. A second call while Idle returns @c false
					 * and leaves the session Idle.
					 */
					virtual bool Open() final;

					/**
					 * @brief Stop prefetch, drop caches, close the origin.
					 * @return @ref IO::Status::Ok. Always succeeds at this layer.
					 *
					 * Idempotent. Sets session state to @ref State::Unavailable.
					 */
					virtual Result Close() final;

					/**
					 * @brief Re-arm an open source: @ref Close then @ref Open.
					 * @return @c true if session state is Idle afterwards.
					 *         @c false if not currently armed.
					 */
					virtual bool Rewind() final;

					/**
					 * @brief Whether @ref Open succeeded and @ref Close has not.
					 * @return @c true if the session is armed.
					 */
					virtual bool IsOpen() const noexcept final;

					/**
					 * @brief Whether reads may be attempted.
					 * @return Same as @c operator bool.
					 */
					virtual bool IsReadable() const noexcept final;

					/**
					 * @brief Whether no further bytes can be produced.
					 * @return @c true when no cached byte remains at @ref Tell
					 *         and the origin is exhausted, or after @ref Close.
					 */
					virtual bool EoF() const noexcept final;

					/**
					 * @brief Cached bytes readable at @ref Tell without touching the origin.
					 * @return Contiguous readahead at the logical cursor. 0 if moved-from or closed.
					 *
					 * Does not call @ref OriginPull or @ref OriginSeek.
					 * Does not wait for prefetch. Prefetch already in the map
					 * is counted; an in-flight pull is not.
					 */
					virtual StormByte::ByteSize Available() const noexcept final;

					/**
					 * @}
					 */

					/**
					 * @name Read
					 * @{
					 */

					/**
					 * @brief Read @p n bytes into @p dest, consuming cache / origin.
					 * @param n Byte count. Zero serves the current cached span from @ref Tell.
					 * @param dest Caller FIFO. Overwritten on Ok / End with count > 0.
					 * @return Status and byte count written to @p dest.
					 */
					virtual Result Read(StormByte::ByteSize n, FIFO& dest) const final;

					/**
					 * @brief Read into @p dest, consuming cache / origin.
					 * @param dest Caller span. Request size is @c dest.size().
					 * @return Status and byte count written to the front of @p dest.
					 *
					 * An empty span returns @ref IO::Status::Ok and count 0
					 * without consuming or pulling. The first @c count bytes of
					 * @p dest are written; the tail is left unchanged.
					 */
					virtual Result Read(std::span<std::byte> dest) const final;

					/**
					 * @brief Copy @p n bytes into @p dest without consuming cache.
					 * @param n Byte count. Zero copies the current span from @ref Tell.
					 * @param dest Caller FIFO. Overwritten on Ok / End with count > 0.
					 * @return Status and byte count written to @p dest.
					 */
					virtual Result Peek(StormByte::ByteSize n, FIFO& dest) const final;

					/**
					 * @brief Copy into @p dest without consuming cache.
					 * @param dest Caller span. Request size is @c dest.size().
					 * @return Status and byte count written to the front of @p dest.
					 *
					 * An empty span returns @ref IO::Status::Ok and count 0
					 * without pulling. The first @c count bytes of @p dest are
					 * written; the tail is left unchanged.
					 */
					virtual Result Peek(std::span<std::byte> dest) const final;

					/**
					 * @}
					 */

					/**
					 * @name Position
					 * @{
					 */

					/**
					 * @brief Move the logical read cursor.
					 * @param offset Byte offset.
					 * @param mode @ref Position::Absolute or @ref Position::Relative.
					 * @return @ref IO::Status::Ok or @ref IO::Status::Failed.
					 *
					 * Does not call @ref OriginSeek. The device is realigned
					 * on a later pull only if that pull's offset is not the
					 * current device cursor. Non-seekable origins return
					 * Failed without invoking the hook. Negative absolute
					 * offsets and relative steps before offset 0 fail.
					 * Not currently armed also fails.
					 *
					 * @par Latency
					 * Not O(1). May block on prefetch cancellation.
					 * Immediate return is not part of the contract.
					 */
					virtual Result Seek(std::ptrdiff_t offset, Position mode) const final;

					/**
					 * @brief Logical read offset in the stream.
					 * @return Bytes from the origin start (0 after Open / Rewind).
					 */
					virtual StormByte::ByteSize Tell() const noexcept final;

					/**
					 * @brief Whether this instance can reposition the origin.
					 * @return @ref OriginCanSeek.
					 */
					virtual bool IsSeekable() const noexcept final;

					/**
					 * @}
					 */

					/**
					 * @name Size
					 * @{
					 */

					/**
					 * @brief Whether the origin length is known.
					 * @return @ref OriginHasSize.
					 */
					virtual bool IsSized() const noexcept final;

					/**
					 * @brief Origin length in bytes when known.
					 * @return Length, or empty if @ref IsSized is false.
					 */
					virtual StormByte::Safe::Optional<StormByte::ByteSize> Size() const noexcept final;

					/**
					 * @}
					 */

					/**
					 * @name Telemetry
					 * @{
					 */

					/**
					 * @brief Shared read counters. Same instance for the life of this reader.
					 * @return Const handle. Empty if moved-from.
					 *
					 * The user cannot reseat the handle. The office updates
					 * the same object. Survivors keep the last values. A leaf
					 * may store a wider dynamic type via @ref CreateTelemetry.
					 */
					const StormByte::Safe::Shared<StormByte::Buffer::ReadTelemetry> Telemetry() const noexcept;

					/**
					 * @}
					 */

					/**
					 * @name Policy
					 * @{
					 */

					/**
					 * @brief Configured prefetch length in bytes.
					 * @return Current ReadAhead. 0 disables prefetch.
					 */
					StormByte::ByteSize ReadAhead() const noexcept;

					/**
					 * @brief Maximum request passed to the origin.
					 * @return Configured maximum; zero inputs select 64 KiB.
					 */
					StormByte::ByteSize ReadChunk() const noexcept;

					/**
					 * @brief Replace the read maximum after active reads finish.
					 * @param bytes Maximum request; zero selects 64 KiB.
					 * @throws Exception Configuration is invalid.
					 */
					void ReadChunk(StormByte::ByteSize bytes);

					/**
					 * @brief Read the complete policy without I/O.
					 * @return Coherent configured policy.
					 */
					ReaderConfiguration Configuration() const noexcept;

					/**
					 * @brief Cancel prefetch and apply a complete policy after active reads finish.
					 * @param configuration Replacement policy.
					 * @return Ok, or a failure leaving the policy unchanged.
					 */
					Result Configure(ReaderConfiguration configuration);

					/**
					 * @brief Read effective limits and real origin activity without I/O.
					 * @return Coherent transfer counters and capacities.
					 */
					TransferSnapshot Transfers() const noexcept;

					/**
					 * @brief Set prefetch length. Takes effect immediately.
					 * @param bytes Bytes to hold ahead of the cursor after a Read.
					 *
					 * Cancels in-flight prefetch and may trim the cache before
					 * returning. Does not pull from the origin. Still waits
					 * for the worker.
					 */
					void ReadAhead(StormByte::ByteSize bytes);

					/**
					 * @brief Configured cache memory cap in bytes.
					 * @return Current cap. 0 means no cache and no prefetch.
					 */
					StormByte::ByteSize MaxMemory() const noexcept;

					/**
					 * @brief Set cache memory cap. Takes effect immediately.
					 * @param bytes Approximate maximum resident cache. 0 drops all spans.
					 *
					 * Cancels prefetch and evicts farthest spans before
					 * returning. Waits for the worker; not an origin pull.
					 */
					void MaxMemory(StormByte::ByteSize bytes);

					/**
					 * @brief Configured read wait limit.
					 * @return Wait cap. @c 0ms waits forever (never @ref IO::Status::TryAgain).
					 */
					std::chrono::milliseconds MaxWait() const noexcept;

					/**
					 * @brief Replace the read wait limit after active operations finish.
					 * @param wait @c 0ms = unlimited. Positive = timeout then TryAgain.
					 *
					 * Cancels prefetch before publishing the replacement policy.
					 * Invalid configuration throws Buffer::Exception.
					 */
					void MaxWait(std::chrono::milliseconds wait);

					/**
					 * @}
					 */

				protected:
					/**
					 * @brief Construct an unopened coordinator (@ref State::Unavailable).
					 * @param path Locator. Stored once.
					 * @param location @ref Location::Local or @ref Location::Remote. Stored once.
					 * @param parameters Omitted knobs are 0 / 0 ms. Resolved in the caller.
					 */
					STORMBYTE_FORCE_INLINE BufferedReader(StormByte::Safe::String path, enum Location location,
							Parameters parameters = {}):
						BufferedReader(std::move(path), location, ReaderConfiguration{
							parameters.ReadChunk().value_or(StormByte::ByteSize{64 * 1024}),
							parameters.ReadAhead().value_or(StormByte::ByteSize{0}),
							parameters.MaxMemory().value_or(StormByte::ByteSize{0}),
							parameters.MaxWait().value_or(0)}) {}

					/**
					 * @brief Construct an unopened coordinator (@ref State::Unavailable).
					 * @param path Locator. Stored once.
					 * @param location @ref Location::Local or @ref Location::Remote. Stored once.
					 * @param configuration Complete initial reader policy.
					 *
					 * DLL boundary. Children that already resolved knobs call this.
					 */
					BufferedReader(StormByte::Safe::String path, enum Location location,
						ReaderConfiguration configuration);

					/**
					 * @brief Publish session state from a leaf hook.
					 * @param state New @ref State.
					 *
					 * Called from @ref OriginOpen, @ref OriginClose and
					 * @ref OriginPull. Not for user code.
					 */
					void SetState(enum State state) noexcept;

					/**
					 * @brief Leaf policy hook. Called from @ref Open before the origin.
					 *
					 * Default does nothing. File uses it for the path-only ctor.
					 * The most-derived vtable is live.
					 */
					virtual void Setup();

					/**
					 * @brief Allocate the telemetry object this instance will keep.
					 * @return Shared handle. Default is @ref IO::ReadTelemetry.
					 *
					 * Called once, after the most-derived constructor, the
					 * first time telemetry is needed. A remote leaf returns
					 * a further-derived type. Must not return empty.
					 */
					virtual StormByte::Safe::Shared<StormByte::Buffer::ReadTelemetry> CreateTelemetry() const;

					/**
					 * @name Origin hooks
					 * @{
					 */

					/**
					 * @brief Arm the underlying device and @ref SetState.
					 * @return @ref IO::Status::Ok or @ref IO::Status::Failed.
					 */
					virtual Result OriginOpen() = 0;

					/**
					 * @brief Release the underlying device and @ref SetState Unavailable.
					 * @return @ref IO::Status::Ok or @ref IO::Status::Failed.
					 */
					virtual Result OriginClose() = 0;

					/**
					 * @brief Read up to @p n bytes from the device into @p dest.
					 * @param n Maximum bytes to transfer.
					 * @param dest Implementation FIFO (not the user destination).
					 * @return @ref IO::Status::Ok, @ref IO::Status::End,
					 *         @ref IO::Status::Error or @ref IO::Status::Failed.
					 *
					 * On @ref IO::Status::Error call @ref SetState with
					 * @ref State::Fault or @ref State::Unavailable.
					 */
					virtual Result OriginPull(StormByte::ByteSize n, FIFO& dest) = 0;

					/**
					 * @brief Whether the device can seek.
					 * @return @c true if @ref OriginSeek is usable.
					 */
					virtual bool OriginCanSeek() const noexcept = 0;

					/**
					 * @brief Seek the device.
					 * @param offset Byte offset.
					 * @param mode Absolute or relative to the device cursor.
					 * @return @ref IO::Status::Ok or @ref IO::Status::Failed.
					 *
					 * May be slow. Called from a pull when the device
					 * cursor is not already at the requested offset.
					 */
					virtual Result OriginSeek(std::ptrdiff_t offset, Position mode) = 0;

					/**
					 * @brief Whether the device reports a length.
					 * @return @c true if @ref OriginSize has a value.
					 */
					virtual bool OriginHasSize() const noexcept = 0;

					/**
					 * @brief Device length in bytes.
					 * @return Length, or empty when unknown.
					 */
					virtual StormByte::Safe::Optional<StormByte::ByteSize> OriginSize() const noexcept = 0;

					/**
					 * @}
					 */

				private:
					/**
					 * @brief Private coordinator state created and destroyed in the provider module.
					 */
					std::unique_ptr<StormByte::Buffer::Backend::IO::BufferedReader> m_io;
			};
		}
	}
}

/**
 * @brief Moving a reader through Safe::Unique requires its leaf provider module to remain loaded.
 */
STORMBYTE_DECLARE_MAYBE_SAFE(StormByte::Buffer::IO::BufferedReader);
