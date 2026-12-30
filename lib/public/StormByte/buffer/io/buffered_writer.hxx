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
			 * @class Bridge
			 * @brief Private pump for @ref StormByte::Buffer::Bridge.
			 */
			class Bridge;

			/**
			 * @namespace StormByte::Buffer::Backend::IO
			 * @brief PIMPL coordinators for the public IO types.
			 */
			namespace IO {
				/**
				 * @class BufferedWriter
				 * @brief Private implementation of @ref StormByte::Buffer::IO::BufferedWriter.
				 */
				class BufferedWriter;
			}
		}

		/**
		 * @namespace StormByte::Buffer::IO
		 * @brief Buffered binary sources and sinks.
		 */
		namespace IO {
			/**
			 * @class BufferedWriter
			 * @brief Coordinated binary write sink with optional chunked write-behind
			 *        and a delayed-seek page map.
			 *
			 * Public base for byte destinations. Leaves implement the
			 * @c Origin* hooks and may override @ref Setup, @ref Seek,
			 * @ref Size, @ref WillWrite and @ref CreateTelemetry. They
			 * do not override @c Write, @c Flush, @c Open, @c Close,
			 * @c Rewind or @c Truncate.
			 *
			 * @par Binary only
			 * Octets only. No text mode.
			 *
			 * @par Session
			 * Construction is @ref State::Unavailable. A successful
			 * @ref Open moves to @ref State::Idle. @ref Close is
			 * idempotent, always @ref Flush then @ref OriginClose, and
			 * returns to @ref State::Unavailable on success or @ref State::Fault if
			 * Flush failed. @ref Open is not idempotent. @c Close then
			 * @c Open is a valid round-trip. Destructor of a leaf must
			 * call @ref Close while the leaf vtable is live.
			 *
			 * @c operator bool is true when @ref State is Idle.
			 *
			 * @par Write
			 * On success @c Write consumes the whole visible source.
			 * @c FIFO is read from the current read position
			 * (@c FIFO::Read is const; the cursor is mutable). The FIFO
			 * / span is left untouched on @ref Status::TryAgain,
			 * @ref Status::Failed and @ref Status::Error.
			 * An I/O error cannot undo accepted pages or origin progress:
			 * count can describe a partially accepted prefix and the session faults.
			 *
			 * @par Lazy write / MaxMemory
			 * Every @c Write is lazy until @ref MaxMemory.
			 * The origin is touched on memory pressure, WriteThreshold,
			 * live reconfiguration, or @ref Flush / @ref Close.
			 * @c MaxMemory == 0 stores no pages: each @c Write goes to
			 * the origin (and to the ring when both ring knobs are on).
			 *
			 * This is not magic RAM. Local seeks and seeks into a
			 * still-dirty past stay in the map. A far island stays
			 * cached while a sequential run can free the budget; it is
			 * written when nothing else can, or on @ref Flush /
			 * @ref Close. A jump far ahead is supported only while it
			 * fits.
			 *
			 * GC runs only when a write no longer fits, and then it blocks.
			 * It writes every dirty page except the one that holds @ref Tell
			 * and the page immediately before it, then accepts the waiting
			 * bytes. A short backward seek, such as a muxer patching a length
			 * or a timestamp, still hits. The write lookback is not kept
			 * across that burst: keeping it left the budget full and the disk
			 * trickled at the producer rate. Those two pages are written only
			 * when they alone still fill the budget. A group continues the device cursor when
			 * that island is dirty; otherwise it is the largest island at
			 * or after the cursor. A finished seek island is part of the same
			 * burst. Gaps are not
			 * written. @ref WriteThreshold may release one finished group
			 * that does not contain @ref Tell, and does nothing until such
			 * a group exists. When @ref WriteChunk and @ref BackPressure
			 * are both set, pages inside that many bytes behind @ref Tell
			 * stay resident until the budget is full. Pressure then keeps
			 * only the cursor page and the one before it. A backward
			 * seek inside that distance therefore still hits the map while
			 * the budget is not full. @ref Flush and
			 * @ref Close still materialise every island, in offset order.
			 *
			 * A durable-progress ratio is
			 * @c Materialized / HighWater when @c HighWater > 0.
			 * @c HighWater is the maximum logical cursor this session.
			 * @c Tell is the cursor and may sit behind HighWater.
			 * @c Materialized is what the origin already holds.
			 * Do not use @c Accepted or @c Tell as the denominator.
			 * After a sequential session Close,
			 * @c Materialized equals HighWater.
			 *
			 * @par WriteChunk / BackPressure
			 * Either ring knob @c 0 disables the drain pipe.
			 * With no page budget, both @c > 0 enable an internal SPSC
			 * ring. Page mode does not allocate a ring. Admission capacity is
			 * @c BackPressure * WriteChunk bytes. A @c Write that would
			 * exceed that cap returns @ref Status::TryAgain.
			 * The worker does not empty the page map just because the
			 * origin cursor is aligned.
			 *
			 * Setters apply a complete configuration and may block on Flush.
			 * Failure throws; Configure instead returns an explicit result.
			 *
			 * @par Flush / Truncate
			 * @ref Flush blocks, materialises every dirty page in
			 * offset order (with the @ref OriginSeek calls that need),
			 * drains the ring, calls @ref OriginFlush, and never
			 * returns @ref Status::TryAgain. Flush is not where seek
			 * elision happens.
			 * @ref Truncate drops the map and the ring without pushing
			 * and calls @ref OriginTruncate. @ref Tell, HighWater and
			 * Materialized become 0.
			 *
			 * Public @ref Flush and the Flush inside @ref Close count
			 * toward @c MeanRate. Internal worker / GC drains do not.
			 * A cache Write can look like GiB/s; that is the caller
			 * rate. The explicit Flush is what reflects the origin.
			 *
			 * @par Seek / Size
			 * @ref Seek moves only @ref Tell. It does not call
			 * @ref OriginSeek and does not Flush. Default @ref Seek
			 * fails when the leaf has no usable @ref OriginSeek
			 * (the base hook fails). A file leaf uses the base
			 * implementation.
			 *
			 * Typical correction inside resident dirty pages is O(1)
			 * with respect to the device. A @c Write / @c Seek that
			 * trips GC may block on origin I/O on purpose: random
			 * access on a slow device is more expensive than that wait.
			 *
			 * Default @ref Size is @ref Tell (includes dirty pages).
			 * A file leaf returns max(filesystem size, Tell).
			 *
			 * @par MaxWait
			 * Applies to the next @ref OriginPush (direct @c Write or worker).
			 * @c 0ms waits without limit. The ring itself is not timed.
			 * Setting @c MaxWait does not abort an in-flight push.
			 *
			 * @par WillWrite
			 * Protected probe used by @c StormByte::Buffer::Backend::Bridge.
			 * Default asks the ring cap. Leaves may tighten it (disk space, socket).
			 * The answer is indicative: another process, quotas or a
			 * network filesystem can still make the later @c Write fail.
			 *
			 * @par Telemetry
				 * @ref Telemetry returns a const @c StormByte::Safe::Shared of
			 * @ref StormByte::Buffer::WriteTelemetry. The user cannot
			 * reseat the handle. The office updates the same object.
			 * Default dynamic type is @ref IO::WriteTelemetry.
			 * Accumulators start at construction and do not reset on Close.
			 * @c Materialized and @c HighWater are levels, not accumulators.
			 * @c MeanRate is the caller rate, not disk throughput.
			 *
			 * @par Movable, not copyable
			 * Move transfers @c m_io. The worker is not stopped. Moved-from
			 * is Unavailable.
			 *
			 * @see Status, State, Result, FIFO, StormByte::Buffer::Backend::IO::BufferedWriter
			 */
			class STORMBYTE_BUFFER_PUBLIC BufferedWriter {
				friend class StormByte::Buffer::Backend::IO::BufferedWriter;
				friend class StormByte::Buffer::Backend::Bridge;

				public:
					/**
					 * @class Parameters
					 * @brief Writer knobs. A missing field keeps the base default (0 / 0 ms).
					 *
					 * Header-only bag with Safe provider-owned optional values.
					 * @note Construction and copying may allocate and throw.
					 */
					class Parameters: public WriterParameters {
						public:
							/**
							 * @brief Construct an empty Safe-owned parameter bag.
							 */
							Parameters() = default;

							/**
							 * @brief Store writer knobs in Safe-owned optional values.
							 * @tparam Knobs Supported writer knobs.
							 * @param knobs Values to store.
							 */
							template<typename... Knobs>
							Parameters(Knobs... knobs): WriterParameters(std::move(knobs)...) {}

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
					BufferedWriter(const BufferedWriter&) = delete;

					/**
					 * @brief Move constructor.
					 * @param other Instance to take from. Left Unavailable.
					 */
					BufferedWriter(BufferedWriter&& other) noexcept;

					/**
					 * @brief Virtual destructor. Stops the worker. Does not call Origin*.
					 *
					 * Leaves must call @ref Close in their destructor.
					 */
					virtual ~BufferedWriter() noexcept;

					/**
					 * @brief Copy assignment is deleted.
					 * @return *this.
					 */
					BufferedWriter& operator=(const BufferedWriter&) = delete;

					/**
					 * @brief Move assignment.
					 * @param other Instance to take from. Left Unavailable.
					 * @return *this.
					 */
					BufferedWriter& operator=(BufferedWriter&& other) noexcept;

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
					 * @brief Whether the sink is prepared to write.
					 * @return @c true if @ref State is @ref State::Idle.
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
					 * @return @c true if @ref State is Idle afterwards.
					 *
					 * Calls @ref Setup then the backend @c Open.
					 * Not idempotent.
					 */
					virtual bool Open() final;

					/**
					 * @brief Flush then close the origin.
					 * @return @c true if @ref State is Unavailable afterwards.
					 *
					 * Idempotent on an already closed instance. Blocking.
					 * Flush failure leaves @ref State::Fault and returns false.
					 * The Flush counts toward @c MeanRate.
					 */
					virtual bool Close() final;

					/**
					 * @brief Re-arm: @ref Close then @ref Open when currently armed.
					 * @return @c true if Idle afterwards.
					 */
					virtual bool Rewind() final;

					/**
					 * @brief Whether @ref Open succeeded and @ref Close has not.
					 * @return @c true if the session is armed.
					 */
					virtual bool IsOpen() const noexcept final;

					/**
					 * @brief Materialise every dirty page, drain the ring and @ref OriginFlush.
					 * @return @ref Status::Ok, @ref Status::Error or
					 *         @ref Status::Failed. Never @ref Status::TryAgain.
					 *
					 * Blocking. @ref Tell is unchanged. Counts toward
					 * @c MeanRate. Internal worker drains do not.
					 */
					virtual Result Flush() final;

					/**
					 * @brief Drop dirty pages and the ring, then truncate the origin.
					 * @return @ref Status::Ok or @ref Status::Failed.
					 *
					 * Does not push. Sets @ref Tell, HighWater and Materialized to 0.
					 */
					virtual Result Truncate() final;

					/**
					 * @}
					 */

					/**
					 * @name Write
					 * @{
					 */

					/**
					 * @brief Write every unread byte of @p src.
					 * @param src Source FIFO. Read from the current position.
					 * @return Status and bytes accepted. Source untouched unless Ok.
					 */
					virtual Result Write(const FIFO& src) final;

					/**
					 * @brief Write every unread byte of @p src.
					 * @param src Source FIFO. Read from the current position.
					 * @return Status and bytes accepted. Source untouched unless Ok.
					 */
					virtual Result Write(FIFO& src) final;

					/**
					 * @brief Write the whole span.
					 * @param src Octets to copy.
					 * @return Status and bytes accepted. Source untouched unless Ok.
					 */
					virtual Result Write(std::span<const std::byte> src) final;

					/**
					 * @}
					 */

					/**
					 * @name Position
					 * @{
					 */

					/**
					 * @brief Logical write offset.
					 * @return Cursor published to the caller. Includes unflushed pages.
					 */
					virtual StormByte::ByteSize Tell() const noexcept;

					/**
					 * @brief Bytes not yet on the origin.
					 * @return Page map plus drain pipe. 0 after a successful Flush.
					 */
					virtual StormByte::ByteSize Dirty() const noexcept;

					/**
					 * @brief Logical sink length in bytes.
					 * @return Length. Default is @ref Tell (includes dirty pages).
					 *
					 * Not optional. A file leaf returns
					 * max(filesystem size, Tell). A remote leaf overrides
					 * this.
					 */
					virtual StormByte::ByteSize Size() const noexcept;

					/**
					 * @brief Move the write cursor.
					 * @param offset Byte offset.
					 * @param mode @ref Position::Absolute or @ref Position::Relative.
					 * @return @ref Status::Ok or @ref Status::Failed.
					 *
					 * Updates @ref Tell only. Does not Flush. Does not call
					 * @ref OriginSeek. Fails when the leaf @ref OriginSeek
					 * cannot move the device (default hook). O(1) for a
					 * typical in-cache correction; may block later when a
					 * Write trips GC.
					 */
					virtual Result Seek(std::ptrdiff_t offset, Position mode);

					/**
					 * @}
					 */

					/**
					 * @name Telemetry
					 * @{
					 */

					/**
					 * @brief Shared write counters. Same instance for the life of this writer.
					 * @return Const handle. Empty if moved-from.
					 *
					 * The user cannot reseat the handle. The office updates
					 * the same object. Survivors keep the last values.
					 */
					const StormByte::Safe::Shared<StormByte::Buffer::WriteTelemetry> Telemetry() const noexcept;

					/**
					 * @}
					 */

					/**
					 * @name Policy
					 * @{
					 */

					/**
					 * @brief Configured ring unit and drain trigger, not a transfer maximum.
					 * @return Bytes. 0 disables the ring (with BackPressure 0).
					 */
					StormByte::ByteSize WriteChunk() const noexcept;

					/**
					 * @brief Maximum origin request in every mode.
					 * @return Configured maximum; zero is unlimited.
					 */
					StormByte::ByteSize WriteTransfer() const noexcept;

					/**
					 * @brief Flush the old policy and replace the origin maximum.
					 * @param bytes Maximum request; zero is unlimited.
					 * @throws Exception Flush or configuration failed.
					 */
					void WriteTransfer(StormByte::ByteSize bytes);

					/**
					 * @brief Page drain high watermark.
					 * @return Configured watermark; zero means memory pressure only.
					 */
					StormByte::ByteSize WriteThreshold() const noexcept;

					/**
					 * @brief Flush the old policy and replace the page watermark.
					 * @param bytes High watermark; zero disables threshold draining.
					 * @throws Exception Flush or configuration failed.
					 */
					void WriteThreshold(StormByte::ByteSize bytes);

					/**
					 * @brief Read the complete policy without I/O.
					 * @return Coherent configured policy.
					 */
					WriterConfiguration Configuration() const noexcept;

					/**
					 * @brief Flush old policy and atomically replace it, including ring capacity.
					 * @param configuration Replacement policy.
					 * @return Non-Ok leaves policy unchanged; origin progress cannot be rolled back.
					 * May block on active operations and I/O. Legacy setters throw on failure.
					 */
					Result Configure(WriterConfiguration configuration);

					/**
					 * @brief Read effective limits and real origin activity without I/O.
					 * @return Coherent transfer counters and capacities.
					 */
					TransferSnapshot Transfers() const noexcept;

					/**
					 * @brief Set origin push unit. Takes effect immediately.
					 * @param bytes Chunk size. 0 disables the ring.
					 *
					 * May block. A zero value or a smaller unit that now meets
					 * dirty bytes drains the ring through @ref Flush / the worker
					 * before the setter returns. Not deferred to the next Write.
					 */
					void WriteChunk(StormByte::ByteSize bytes);

					/**
					 * @brief Configured dirty cap in WriteChunk units.
					 * @return Chunk count. 0 disables the ring.
					 */
					std::size_t BackPressure() const noexcept;

					/**
					 * @brief Set dirty cap in WriteChunk units. Takes effect immediately.
					 * @param chunks 0 disables the ring. Otherwise cap is chunks * WriteChunk.
					 *
					 * May block. Zero, or a cap below @ref Dirty, flushes dirty
					 * bytes before the setter returns. Not deferred to the next Write.
					 */
					void BackPressure(std::size_t chunks);

					/**
					 * @brief Byte budget for dirty pages that are not yet on the origin.
					 * @return Bytes. 0 stores no page map (eager origin writes).
					 *
					 * Independent of @ref WriteChunk / @ref BackPressure.
					 */
					StormByte::ByteSize MaxMemory() const noexcept;

					/**
					 * @brief Set the dirty-page budget. Takes effect immediately.
					 * @param bytes 0 disables the page map.
					 *
					 * Flushes using the old configuration, then replaces the policy
					 * and ring together. May block; failure throws.
					 */
					void MaxMemory(StormByte::ByteSize bytes);

					/**
					 * @brief Wait cap for OriginPush.
					 * @return @c 0ms waits without limit.
					 */
					std::chrono::milliseconds MaxWait() const noexcept;

					/**
					 * @brief Set wait cap for OriginPush. Takes effect on the next push.
					 * @param wait @c 0ms = unlimited.
					 *
					 * Waits for active operations and Flushes with the old policy.
					 * Does not cancel an in-flight origin hook.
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
					STORMBYTE_FORCE_INLINE BufferedWriter(StormByte::Safe::String path, enum Location location,
							Parameters parameters = {}):
						BufferedWriter(std::move(path), location, WriterConfiguration{
							parameters.WriteChunk().value_or(StormByte::ByteSize{0}),
							parameters.BackPressure().value_or(0),
							parameters.MaxWait().value_or(0),
							parameters.MaxMemory().value_or(StormByte::ByteSize{0}),
							parameters.WriteTransfer().value_or(StormByte::ByteSize{0}),
							parameters.WriteThreshold().value_or(StormByte::ByteSize{0})}) {}

					/**
					 * @brief Construct an unopened coordinator (@ref State::Unavailable).
					 * @param path Locator. Stored once.
					 * @param location @ref Location::Local or @ref Location::Remote. Stored once.
					 * @param configuration Complete initial writer policy.
					 *
					 * DLL boundary. Children that already resolved knobs call this.
					 */
					BufferedWriter(StormByte::Safe::String path, enum Location location,
						WriterConfiguration configuration);

					/**
					 * @brief Publish session state from a leaf hook.
					 * @param state New @ref State.
					 */
					void SetState(enum State state) noexcept;

					/**
					 * @brief Publish the logical write offset from a leaf @ref Seek.
					 * @param offset New @ref Tell.
					 */
					void SetTell(StormByte::ByteSize offset) noexcept;

					/**
					 * @brief Leaf policy hook. Called from @ref Open before the origin.
					 *
					 * Default does nothing. File uses it for the path-only ctor.
					 * The most-derived vtable is live.
					 */
					virtual void Setup();

					/**
					 * @brief Allocate the telemetry object this instance will keep.
					 * @return Shared handle. Default is @ref IO::WriteTelemetry.
					 *
					 * Called once, after the most-derived constructor, the
					 * first time telemetry is needed. Must not return empty.
					 */
					virtual StormByte::Safe::Shared<StormByte::Buffer::WriteTelemetry> CreateTelemetry() const;

					/**
					 * @brief Whether @p n more bytes can be accepted now.
					 * @param n Byte count to probe.
					 * @return @c true if the ring (or direct mode) can take @p n.
					 *
					 * Indicative. Another writer, quotas or the filesystem can
					 * still reject the later @c Write. Override to tighten
					 * (disk space, socket window). Used by @c StormByte::Buffer::Backend::Bridge.
					 */
					virtual bool WillWrite(StormByte::ByteSize n) const;

					/**
					 * @name Origin hooks
					 * @{
					 */

					/**
					 * @brief Arm the device and @ref SetState.
					 * @return @ref Status::Ok or @ref Status::Failed.
					 */
					virtual Result OriginOpen() = 0;

					/**
					 * @brief Release the device and @ref SetState Unavailable.
					 * @return @ref Status::Ok or @ref Status::Failed.
					 */
					virtual Result OriginClose() = 0;

					/**
					 * @brief Write @p data to the device. Do not buffer in the hook.
					 * @param data Contiguous octets. May be a full WriteChunk or a tail.
					 * @return Ok with count == data.size(), Ok with a short count
					 *         (backend retries), Error or Failed.
					 */
					virtual Result OriginPush(std::span<const std::byte> data) = 0;

					/**
					 * @brief Make accepted bytes visible on the device.
					 * @return @ref Status::Ok, Error or Failed.
					 *
					 * The base calls this after a completed direct Write and after
					 * Flush has drained the ring. Do not buffer here.
					 */
					virtual Result OriginFlush() = 0;

					/**
					 * @brief Discard origin contents. Network may no-op Ok.
					 * @return @ref Status::Ok or @ref Status::Failed.
					 */
					virtual Result OriginTruncate() = 0;

					/**
					 * @brief Seek the origin to @p absolute.
					 * @param absolute Byte offset from the start.
					 * @return @ref Status::Ok or @ref Status::Failed.
					 *
					 * Default fails. File and remote leaves override this.
					 * Public @ref Seek does not call this; GC / Flush / Close do.
					 */
					virtual Result OriginSeek(StormByte::ByteSize absolute);

					/**
					 * @}
					 */

				private:
					/**
					 * @brief Private coordinator state created and destroyed in the provider module.
					 */
					std::unique_ptr<StormByte::Buffer::Backend::IO::BufferedWriter> m_io;
			};
		}
	}
}

/**
 * @brief Moving a writer through Safe::Unique requires its leaf provider module to remain loaded.
 */
STORMBYTE_DECLARE_MAYBE_SAFE(StormByte::Buffer::IO::BufferedWriter);
