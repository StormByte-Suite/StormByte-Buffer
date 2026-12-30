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

#include <StormByte/buffer/backend/io/buffered_reader.hxx>
#include <StormByte/buffer/backend/telemetry_counter.hxx>
#include <StormByte/buffer/exception.hxx>
#include <StormByte/safe/unique_lock.hxx>

#include <limits>
#include <optional>
#include <utility>
#include <vector>

using namespace StormByte::Buffer::Backend::IO;
using Result = StormByte::Buffer::IO::Result;
using Status = StormByte::Buffer::IO::Status;
using FIFO = StormByte::Buffer::FIFO;
using Position = StormByte::Buffer::Position;

namespace {
	template<typename Call>
	Result InvokeOrigin(Call&& call) noexcept {
		try {
			return call();
		}
		catch (...) {
			return { Status::Error, 0 };
		}
	}

	StormByte::ByteSize SpanEnd(const StormByte::ByteSize start, const StormByte::Buffer::FIFO& fifo) noexcept {
		return start + fifo.Available();
	}

	StormByte::ByteSize DistanceToTell(const StormByte::ByteSize start, const StormByte::Buffer::FIFO& fifo,
			const StormByte::ByteSize tell) noexcept {
		const StormByte::ByteSize end = SpanEnd(start, fifo);
		if (tell >= start && tell < end)
			return StormByte::ByteSize{0};
		if (tell < start)
			return start - tell;
		return tell - end;
	}

	constexpr std::size_t FullStreak = 3;

	bool OffsetFits(const StormByte::ByteSize value) noexcept {
		return value <= StormByte::ByteSize{static_cast<std::size_t>(std::numeric_limits<std::ptrdiff_t>::max())};
	}

	StormByte::ByteSize SpanOffset(const FIFO& span) noexcept {
		return span.Size() - span.Available();
	}

	bool SliceSpan(const FIFO& span, const StormByte::ByteSize skip, const StormByte::ByteSize n, FIFO& dest) {
		if (n == StormByte::ByteSize{0})
			return true;
		const StormByte::ByteSize base = SpanOffset(span);
		span.Seek(static_cast<std::ptrdiff_t>(base + skip), Position::Absolute);
		const bool copied = span.Peek(n, dest);
		span.Seek(static_cast<std::ptrdiff_t>(base), Position::Absolute);
		return copied;
	}

	void TrimFront(FIFO& span, const StormByte::ByteSize n) noexcept {
		span.Seek(static_cast<std::ptrdiff_t>(n), Position::Relative);
		// Compact only once the dead prefix reaches a quarter of the live bytes: amortized O(1) per trimmed byte.
		const StormByte::ByteSize dead = SpanOffset(span);
		if (dead > StormByte::ByteSize{0} && dead * 4 >= span.Available())
			span.Clean();
	}

	void AppendFifo(FIFO& dest, FIFO& piece) {
		const StormByte::ByteSize n = piece.Available();
		if (n == StormByte::ByteSize{0})
			return;
		static_cast<void>(dest.Write(n, std::move(piece)));
	}

	void SplitHit(const StormByte::ByteSize pos, const StormByte::ByteSize take, const StormByte::ByteSize max_tell,
			StormByte::ByteSize& ahead, StormByte::ByteSize& back) noexcept {
		if (take == StormByte::ByteSize{0})
			return;
		if (pos >= max_tell) {
			ahead = ahead + take;
			return;
		}
		if (pos + take <= max_tell) {
			back = back + take;
			return;
		}
		const StormByte::ByteSize replay = max_tell - pos;
		back = back + replay;
		ahead = ahead + (take - replay);
	}
}

BufferedReader::BufferedReader(StormByte::Buffer::IO::BufferedReader& owner, StormByte::Safe::String path,
		const StormByte::Buffer::IO::Location location, const StormByte::Buffer::IO::ReaderConfiguration configuration):
	m_owner(&owner),
	m_path(std::move(path)),
	m_location(location),
	m_state(StormByte::Buffer::IO::State::Unavailable) {
	if (Configure(configuration).status != Status::Ok)
		throw StormByte::Buffer::Exception("Invalid reader configuration");
	StartWorker();
}

BufferedReader::~BufferedReader() {
	Shutdown();
}

void BufferedReader::Rebind(StormByte::Buffer::IO::BufferedReader& owner) noexcept {
	m_owner = &owner;
}

const StormByte::Safe::String& BufferedReader::Path() const noexcept {
	return m_path;
}

StormByte::Buffer::IO::Location BufferedReader::Location() const noexcept {
	return m_location;
}

BufferedReader::operator bool() const noexcept {
	return IsReadable();
}

StormByte::Buffer::IO::State BufferedReader::State() const noexcept {
	StormByte::Safe::UniqueLock lock(m_mutex);
	return m_state;
}

void BufferedReader::SetState(const StormByte::Buffer::IO::State state) noexcept {
	StormByte::Safe::UniqueLock lock(m_mutex);
	m_state = state;
}

bool BufferedReader::Open() {
	std::lock_guard operation(m_operations);
	if (!m_owner)
		return false;

	bool already = false;
	{
		StormByte::Safe::UniqueLock lock(m_mutex);
		already = m_open;
	}

	const Result opened = InvokeOrigin([this] { return m_owner->OriginOpen(); });

	StormByte::Safe::UniqueLock lock(m_mutex);
	if (already)
		return false;

	if (opened.status != Status::Ok) {
		m_failed = true;
		m_open = false;
		return false;
	}

	m_open = true;
	m_failed = false;
	m_origin_exhausted = false;
	m_tell = StormByte::ByteSize{0};
	m_max_tell = StormByte::ByteSize{0};
	m_origin_pos = StormByte::ByteSize{0};
	m_origin_valid = true;
	m_hold_prefetch = false;
	DropCache();
	m_replay = FIFO{};
	ResetAhead();
	return m_state == StormByte::Buffer::IO::State::Idle;
}

Result BufferedReader::Close() {
	std::lock_guard operation(m_operations);
	FlushPrefetch();

	bool was_open = false;
	{
		StormByte::Safe::UniqueLock lock(m_mutex);
		was_open = m_open;
		CloseSeekEpoch();
	}

	Result closed{ Status::Ok, 0 };
	{
		StormByte::Safe::UniqueLock origin(m_origin_io);
		if (was_open && m_owner)
			closed = InvokeOrigin([this] { return m_owner->OriginClose(); });
		StormByte::Safe::UniqueLock lock(m_mutex);
		m_open = false;
		m_cv.notify_all();
	}

	StormByte::Safe::UniqueLock lock(m_mutex);
	m_failed = false;
	m_origin_exhausted = true;
	m_origin_valid = false;
	m_hold_prefetch = false;
	m_state = StormByte::Buffer::IO::State::Unavailable;
	DropCache();
	m_replay = FIFO{};
	return { closed.status, 0 };
}

void BufferedReader::Shutdown() {
	std::lock_guard operation(m_operations);
	FlushPrefetch();
	StopWorker();
	StormByte::Safe::UniqueLock lock(m_mutex);
	CloseSeekEpoch();
	m_open = false;
	m_state = StormByte::Buffer::IO::State::Unavailable;
	m_origin_exhausted = true;
	m_origin_valid = false;
	m_hold_prefetch = false;
	DropCache();
	m_replay = FIFO{};
}

bool BufferedReader::Rewind() {
	std::lock_guard operation(m_operations);
	bool seekable = false;
	{
		StormByte::Safe::UniqueLock lock(m_mutex);
		if (!m_open)
			return false;
		// A faulted session, or a pipe, still needs a new origin.
		seekable = m_owner && m_owner->OriginCanSeek()
			&& !m_failed && m_state == StormByte::Buffer::IO::State::Idle;
	}
	if (seekable) {
		const Result seeked = Seek(0, Position::Absolute);
		return seeked.status == Status::Ok;
	}
	static_cast<void>(Close());
	return Open();
}

bool BufferedReader::IsOpen() const noexcept {
	StormByte::Safe::UniqueLock lock(m_mutex);
	return m_open;
}

bool BufferedReader::IsReadable() const noexcept {
	StormByte::Safe::UniqueLock lock(m_mutex);
	if (m_state != StormByte::Buffer::IO::State::Idle || !m_open || m_failed)
		return false;
	return !(m_origin_exhausted && CoverageFrom(m_tell) == StormByte::ByteSize{0});
}

bool BufferedReader::EoF() const noexcept {
	StormByte::Safe::UniqueLock lock(m_mutex);
	if (!m_open)
		return true;
	return m_origin_exhausted && CoverageFrom(m_tell) == StormByte::ByteSize{0};
}

StormByte::ByteSize BufferedReader::Available() const noexcept {
	StormByte::Safe::UniqueLock lock(m_mutex);
	if (!m_open)
		return StormByte::ByteSize{0};
	return CoverageFrom(m_tell);
}

Result BufferedReader::Read(const StormByte::ByteSize n, FIFO& dest) const {
	return Serve(n, dest, true);
}

Result BufferedReader::Peek(const StormByte::ByteSize n, FIFO& dest) const {
	return Serve(n, dest, false);
}

Result BufferedReader::Seek(const std::ptrdiff_t offset, const Position mode) const {
	std::lock_guard operation(m_operations);
	FlushPrefetch();

	StormByte::Safe::UniqueLock lock(m_mutex);
	if (!m_open || m_failed || m_state != StormByte::Buffer::IO::State::Idle || !m_owner)
		return { Status::Failed, 0 };
	if (!m_owner->OriginCanSeek())
		return { Status::Failed, 0 };

	StormByte::ByteSize target = m_tell;
	if (mode == Position::Absolute) {
		if (offset < 0)
			return { Status::Failed, 0 };
		target = StormByte::ByteSize{static_cast<std::size_t>(offset)};
	}
	else {
		if (offset < 0) {
			const StormByte::ByteSize back{static_cast<std::size_t>(-(offset + 1)) + 1};
			if (back > m_tell)
				return { Status::Failed, 0 };
			target = m_tell - back;
		}
		else {
			const auto step = StormByte::ByteSize{static_cast<std::size_t>(offset)};
			const auto limit = StormByte::ByteSize{static_cast<std::size_t>(std::numeric_limits<std::ptrdiff_t>::max())};
			if (step > limit - m_tell)
				return {Status::Failed, 0};
			target = m_tell + step;
		}
	}

	if (!OffsetFits(target))
		return { Status::Failed, 0 };

	CloseSeekEpoch();
	RememberIsland();
	m_tell = target;
	m_origin_exhausted = false;
	++m_seek_logical;
	m_seek_epoch = true;
	m_seek_had_cache = CoverageFrom(target) > StormByte::ByteSize{0};
	m_seek_did_origin = false;
	m_hold_prefetch = !m_origin_valid || target != m_origin_pos;
	ResetAhead();
	if (StormByte::Buffer::IO::ReadTelemetry* io = IoTelemetry())
		StormByte::Buffer::Backend::StoreTelemetryCounter(io->m_seek_logical, m_seek_logical);
	return { Status::Ok, 0 };
}

StormByte::ByteSize BufferedReader::Tell() const noexcept {
	StormByte::Safe::UniqueLock lock(m_mutex);
	return m_tell;
}

bool BufferedReader::IsSeekable() const noexcept {
	return m_owner && m_owner->OriginCanSeek();
}

bool BufferedReader::IsSized() const noexcept {
	return m_owner && m_owner->OriginHasSize();
}

StormByte::Safe::Optional<StormByte::ByteSize> BufferedReader::Size() const noexcept {
	if (!m_owner)
		return std::nullopt;
	return m_owner->OriginSize();
}

void BufferedReader::BindTelemetry(StormByte::Safe::Shared<StormByte::Buffer::ReadTelemetry> telemetry) noexcept {
	m_telemetry = std::move(telemetry);
}

const StormByte::Safe::Shared<StormByte::Buffer::ReadTelemetry> BufferedReader::Telemetry() const noexcept {
	return m_telemetry;
}

StormByte::Buffer::IO::ReadTelemetry* BufferedReader::IoTelemetry() const noexcept {
	if (!m_telemetry)
		return nullptr;
	return dynamic_cast<StormByte::Buffer::IO::ReadTelemetry*>(&*m_telemetry);
}

void BufferedReader::NoteWait(const std::chrono::nanoseconds elapsed) const noexcept {
	if (m_wait_samples == 0) {
		m_wait_min = elapsed;
		m_wait_max = elapsed;
	}
	else {
		if (elapsed < m_wait_min)
			m_wait_min = elapsed;
		if (elapsed > m_wait_max)
			m_wait_max = elapsed;
	}
	m_wait_total += elapsed;
	++m_wait_samples;
	if (StormByte::Buffer::IO::ReadTelemetry* io = IoTelemetry()) {
		StormByte::Buffer::Backend::StoreTelemetryCounter(io->m_wait_min, m_wait_min);
		StormByte::Buffer::Backend::StoreTelemetryCounter(io->m_wait_max, m_wait_max);
		StormByte::Buffer::Backend::StoreTelemetryCounter(io->m_wait_total, m_wait_total);
		StormByte::Buffer::Backend::StoreTelemetryCounter(io->m_wait_samples, m_wait_samples);
	}
}

void BufferedReader::NoteResident() const noexcept {
	const StormByte::ByteSize now = CachedBytes();
	if (now > m_cached_peak)
		m_cached_peak = now;
	if (m_max_memory > StormByte::ByteSize{0} && now >= m_max_memory)
		++m_saturated;
	if (StormByte::Buffer::IO::ReadTelemetry* io = IoTelemetry()) {
		StormByte::Buffer::Backend::StoreTelemetryCounter(io->m_cached, now);
		StormByte::Buffer::Backend::StoreTelemetryCounter(io->m_cached_peak, m_cached_peak);
		StormByte::Buffer::Backend::StoreTelemetryCounter(io->m_cap, m_max_memory);
		StormByte::Buffer::Backend::StoreTelemetryCounter(io->m_saturated, m_saturated);
	}
}

void BufferedReader::ResetAhead() const noexcept {
	m_full_streak = 0;
	if (m_read_ahead == StormByte::ByteSize{0} || m_max_memory == StormByte::ByteSize{0})
		m_grown_ahead = StormByte::ByteSize{0};
	else
		m_grown_ahead = m_read_ahead < m_max_memory ? m_read_ahead : m_max_memory;
}

void BufferedReader::NoteSlack(const StormByte::ByteSize covered, const StormByte::ByteSize n) const noexcept {
	if (n == StormByte::ByteSize{0} || m_read_ahead == StormByte::ByteSize{0} || m_max_memory == StormByte::ByteSize{0})
		return;
	const StormByte::ByteSize floor = m_read_ahead < m_max_memory ? m_read_ahead : m_max_memory;
	if (m_grown_ahead < floor)
		m_grown_ahead = floor;
	if (covered < n) {
		m_full_streak = 0;
		m_grown_ahead = floor;
		return;
	}
	if (covered < m_grown_ahead)
		return;
	++m_full_streak;
	if (m_full_streak < FullStreak)
		return;
	const StormByte::ByteSize doubled = m_grown_ahead + m_grown_ahead;
	StormByte::ByteSize next = doubled < m_grown_ahead ? m_max_memory : doubled;
	if (next < floor)
		next = floor;
	if (next > m_max_memory)
		next = m_max_memory;
	m_grown_ahead = next;
}

StormByte::ByteSize BufferedReader::CoverageGoal(const StormByte::ByteSize n) const noexcept {
	if (m_max_memory == StormByte::ByteSize{0})
		return n;
	StormByte::ByteSize floor = m_read_ahead;
	if (floor > m_max_memory)
		floor = m_max_memory;
	StormByte::ByteSize goal = m_grown_ahead > n ? m_grown_ahead : n;
	if (n >= m_grown_ahead && floor > StormByte::ByteSize{0}) {
		if (n <= m_max_memory - floor)
			goal = n + floor;
		else if (n <= m_max_memory)
			goal = m_max_memory;
		else
			goal = n;
	}
	if (goal > m_max_memory && n <= m_max_memory)
		goal = m_max_memory;
	return goal;
}

bool BufferedReader::DeviceSynced() const noexcept {
	return m_origin_valid && m_tell == m_origin_pos;
}

void BufferedReader::CloseSeekEpoch() const noexcept {
	if (!m_seek_epoch)
		return;
	if (m_seek_had_cache) {
		if (m_seek_did_origin)
			++m_seek_saved_partial;
		else
			++m_seek_saved_full;
	}
	m_seek_epoch = false;
	if (StormByte::Buffer::IO::ReadTelemetry* io = IoTelemetry()) {
		StormByte::Buffer::Backend::StoreTelemetryCounter(io->m_seek_saved_full, m_seek_saved_full);
		StormByte::Buffer::Backend::StoreTelemetryCounter(io->m_seek_saved_partial, m_seek_saved_partial);
	}
}

StormByte::ByteSize BufferedReader::ReadAhead() const noexcept {
	StormByte::Safe::UniqueLock lock(m_mutex);
	return m_read_ahead;
}

void BufferedReader::ReadAhead(const StormByte::ByteSize bytes) {
	std::lock_guard operation(m_operations);
	auto configuration = Configuration();
	configuration.ReadAhead = bytes;
	if (Configure(configuration).status != Status::Ok)
		throw StormByte::Buffer::Exception("Invalid reader configuration");
}

StormByte::ByteSize BufferedReader::MaxMemory() const noexcept {
	StormByte::Safe::UniqueLock lock(m_mutex);
	return m_max_memory;
}

void BufferedReader::MaxMemory(const StormByte::ByteSize bytes) {
	std::lock_guard operation(m_operations);
	auto configuration = Configuration();
	configuration.MaxMemory = bytes;
	if (Configure(configuration).status != Status::Ok)
		throw StormByte::Buffer::Exception("Invalid reader configuration");
}

std::chrono::milliseconds BufferedReader::MaxWait() const noexcept {
	StormByte::Safe::UniqueLock lock(m_mutex);
	return m_max_wait;
}

void BufferedReader::MaxWait(const std::chrono::milliseconds wait) {
	std::lock_guard operation(m_operations);
	auto configuration = Configuration();
	configuration.MaxWaitMilliseconds = wait.count();
	if (Configure(configuration).status != Status::Ok)
		throw StormByte::Buffer::Exception("Invalid reader configuration");
}

StormByte::ByteSize BufferedReader::ReadChunk() const noexcept {
	StormByte::Safe::UniqueLock lock(m_mutex);
	return m_read_chunk;
}

void BufferedReader::ReadChunk(const StormByte::ByteSize bytes) {
	std::lock_guard operation(m_operations);
	auto configuration = Configuration();
	configuration.ReadChunk = bytes;
	if (Configure(configuration).status != Status::Ok)
		throw StormByte::Buffer::Exception("Invalid reader configuration");
}

StormByte::Buffer::IO::ReaderConfiguration BufferedReader::Configuration() const noexcept {
	StormByte::Safe::UniqueLock lock(m_mutex);
	return {m_read_chunk, m_read_ahead, m_max_memory, m_max_wait.count()};
}

Result BufferedReader::Configure(StormByte::Buffer::IO::ReaderConfiguration configuration) {
	std::lock_guard operation(m_operations);
	if (configuration.ReadChunk == StormByte::ByteSize{0})
		configuration.ReadChunk = StormByte::ByteSize{64 * 1024};
	if (!OffsetFits(configuration.ReadChunk) || !OffsetFits(configuration.ReadAhead)
			|| !OffsetFits(configuration.MaxMemory) || configuration.MaxWaitMilliseconds < 0
			|| std::chrono::milliseconds{configuration.MaxWaitMilliseconds} > std::chrono::duration_cast<std::chrono::milliseconds>(
				std::chrono::steady_clock::time_point::max() - std::chrono::steady_clock::now()))
		return {Status::Failed, 0};
	FlushPrefetch();
	StormByte::Safe::UniqueLock lock(m_mutex);
	m_read_chunk = configuration.ReadChunk;
	m_read_ahead = configuration.ReadAhead;
	m_max_memory = configuration.MaxMemory;
	m_max_wait = std::chrono::milliseconds{configuration.MaxWaitMilliseconds};
	ResetAhead();
	CollectGarbage();
	NoteResident();
	return {Status::Ok, 0};
}

StormByte::Buffer::IO::TransferSnapshot BufferedReader::Transfers() const noexcept {
	StormByte::Safe::UniqueLock lock(m_mutex);
	auto snapshot = m_transfers;
	snapshot.TransferLimit = m_max_memory > StormByte::ByteSize{0}
		? std::min(m_read_chunk, m_max_memory) : m_read_chunk;
	snapshot.PageCapacity = m_max_memory;
	snapshot.Pending = CachedBytes();
	snapshot.Retained = m_replay.Available();
	return snapshot;
}

void BufferedReader::StartWorker() {
	if (m_worker.joinable())
		return;
	m_stop.store(false);
	m_worker = StormByte::Safe::Thread([this] { Worker(); });
}

void BufferedReader::StopWorker() {
	{
		StormByte::Safe::UniqueLock lock(m_mutex);
		m_stop.store(true);
		m_cancel_prefetch.store(true);
	}
	m_cv.notify_all();
	if (m_worker.joinable())
		m_worker.join();
}

void BufferedReader::RequestPrefetch() const {
	StormByte::Safe::UniqueLock lock(m_mutex);
	if (m_hold_prefetch)
		return;
	if (!m_open || m_failed || m_state != StormByte::Buffer::IO::State::Idle || m_origin_exhausted)
		return;
	if (m_grown_ahead == StormByte::ByteSize{0} || m_max_memory == StormByte::ByteSize{0})
		return;
	const StormByte::ByteSize covered = CoverageFrom(m_tell);
	const StormByte::ByteSize target = AheadTarget();
	// Drain until half the window is left, then fill it again. Topping up on
	// every read keeps the disk locked to the consumer.
	if (target == StormByte::ByteSize{0} || covered >= target || covered > AheadLow())
		return;
	m_prefetch_target = target;
	m_prefetch_run = true;
	m_cancel_prefetch.store(false);
	m_cv.notify_all();
}

void BufferedReader::FlushPrefetch() const {
	m_cancel_prefetch.store(true);
	m_cv.notify_all();
	StormByte::Safe::UniqueLock lock(m_mutex);
	m_cv.wait(lock, [this] {
		return m_stop.load() || !m_prefetch_run;
	});
}

void BufferedReader::Worker() {
	for (;;) {
		StormByte::Safe::UniqueLock lock(m_mutex);
		m_cv.wait(lock, [this] {
			return m_stop.load() || m_prefetch_run;
		});
		if (m_stop.load()) {
			m_prefetch_run = false;
			m_cv.notify_all();
			return;
		}

		lock.unlock();

		while (!m_stop.load() && !m_cancel_prefetch.load()) {
			StormByte::ByteSize pull_at{0};
			StormByte::ByteSize need{0};
			{
				StormByte::Safe::UniqueLock inner(m_mutex);
				if (m_hold_prefetch)
					break;
				if (!m_open || m_origin_exhausted || m_state != StormByte::Buffer::IO::State::Idle)
					break;
				const StormByte::ByteSize covered = CoverageFrom(m_tell);
				// Re-read: Tell moves while this pull is in flight.
				const StormByte::ByteSize goal = m_prefetch_target;
				if (covered >= goal)
					break;
				pull_at = m_tell + covered;
				need = goal - covered;
				if (need > m_read_chunk)
					need = m_read_chunk;
				if (m_max_memory > StormByte::ByteSize{0}) {
					// Lookback is freed from history when this pull would not fit.
					// Do not reserve it up front: a cold fill of MaxMemory must stay
					// whole read-chunks, or the last chunk is split into an extra pull.
					if (covered >= m_max_memory)
						break;
					if (need > m_max_memory - covered)
						need = m_max_memory - covered;
					if (CachedBytes() + need > m_max_memory) {
						EvictForPrefetch(need);
						if (CachedBytes() + need > m_max_memory) {
							const auto free = m_max_memory > CachedBytes()
								? m_max_memory - CachedBytes()
								: StormByte::ByteSize{0};
							if (free == StormByte::ByteSize{0})
								break;
							if (need > free)
								need = free;
						}
					}
				}
			}
			if (!m_owner)
				break;

			FIFO chunk;
			const Result pulled = PullAt(pull_at, need, chunk);
			StormByte::Safe::UniqueLock inner(m_mutex);
			if (!m_open)
				break;
			if (pulled.status == Status::Failed || pulled.status == Status::Error) {
				m_failed = true;
				m_prefetch_run = false;
				m_cv.notify_all();
				break;
			}
			m_cv.notify_all();
			if (pulled.status != Status::Ok)
				break;
		}

		lock.lock();
		m_prefetch_run = false;
		m_cancel_prefetch.store(false);
		m_cv.notify_all();
	}
}

void BufferedReader::DropCache() const {
	m_spans.clear();
	m_kept_valid = false;
}

StormByte::ByteSize BufferedReader::CachedBytes() const noexcept {
	StormByte::ByteSize total{0};
	for (const auto& [start, fifo] : m_spans)
		total = total + fifo.Available();
	return total;
}

StormByte::ByteSize BufferedReader::CoverageFrom(const StormByte::ByteSize pos) const noexcept {
	if (pos >= m_replay_start && pos < m_replay_start + m_replay.Available())
		return m_replay_start + m_replay.Available() - pos;
	const auto it = FindSpan(pos);
	if (it == m_spans.end())
		return StormByte::ByteSize{0};
	return SpanEnd(it->first, it->second) - pos;
}

StormByte::Safe::Map<StormByte::ByteSize, FIFO>::iterator BufferedReader::FindSpan(const StormByte::ByteSize pos) const noexcept {
	auto it = m_spans.upper_bound(pos);
	if (it == m_spans.begin())
		return m_spans.end();
	--it;
	if (pos < SpanEnd(it->first, it->second))
		return it;
	return m_spans.end();
}

bool BufferedReader::CopyFromCache(const StormByte::ByteSize pos, const StormByte::ByteSize n, FIFO& dest) const {
	if (pos >= m_replay_start && pos < m_replay_start + m_replay.Available())
		return SliceSpan(m_replay, pos - m_replay_start, n, dest);
	const auto it = FindSpan(pos);
	if (it == m_spans.end())
		return false;
	if (n > SpanEnd(it->first, it->second) - pos)
		return false;
	return SliceSpan(it->second, pos - it->first, n, dest);
}

void BufferedReader::EraseRange(const StormByte::ByteSize from, const StormByte::ByteSize to) const {
	if (from >= to)
		return;

	auto it = m_spans.upper_bound(from);
	if (it != m_spans.begin()) {
		const auto prev = std::prev(it);
		if (SpanEnd(prev->first, prev->second) > from)
			it = prev;
	}

	while (it != m_spans.end() && it->first < to) {
		const StormByte::ByteSize start = it->first;
		const StormByte::ByteSize end = SpanEnd(start, it->second);

		if (start >= from && end > to) {
			FIFO kept = std::move(it->second);
			TrimFront(kept, to - start);
			m_spans.erase(it);
			m_spans.emplace(to, std::move(kept));
			return;
		}

		FIFO left;
		FIFO right;
		if (start < from)
			static_cast<void>(SliceSpan(it->second, StormByte::ByteSize{0}, from - start, left));
		if (end > to)
			static_cast<void>(SliceSpan(it->second, to - start, end - to, right));

		it = m_spans.erase(it);
		if (left.Available() > StormByte::ByteSize{0})
			m_spans.emplace(start, std::move(left));
		if (right.Available() > StormByte::ByteSize{0}) {
			m_spans.emplace(to, std::move(right));
			return;
		}
	}
}

void BufferedReader::CommitSpan(const StormByte::ByteSize start, FIFO&& piece) const {
	if (m_max_memory == StormByte::ByteSize{0} || piece.Available() == StormByte::ByteSize{0})
		return;
	if (CachedBytes() + piece.Available() > m_max_memory)
		EvictForPrefetch(piece.Available());

	const StormByte::ByteSize piece_end = SpanEnd(start, piece);
	auto it = m_spans.upper_bound(start);
	if (it != m_spans.begin()) {
		auto prev = std::prev(it);
		if (SpanEnd(prev->first, prev->second) >= start)
			it = prev;
	}

	StormByte::ByteSize merged_start = start;
	StormByte::ByteSize merged_end = piece_end;
	std::vector<std::pair<StormByte::ByteSize, FIFO>> parts;
	parts.emplace_back(start, std::move(piece));

	while (it != m_spans.end() && it->first <= merged_end) {
		const StormByte::ByteSize end = SpanEnd(it->first, it->second);
		if (end < merged_start)
			break;
		merged_start = merged_start < it->first ? merged_start : it->first;
		merged_end = merged_end > end ? merged_end : end;
		parts.emplace_back(it->first, std::move(it->second));
		it = m_spans.erase(it);
	}

	// The part opening the merged range is reused in place, so contiguous appends only copy new bytes.
	FIFO merged;
	StormByte::ByteSize cursor = merged_start;
	for (auto& [part_start, part] : parts) {
		if (part_start == merged_start) {
			cursor = SpanEnd(part_start, part);
			merged = std::move(part);
			break;
		}
	}
	while (cursor < merged_end) {
		bool progressed = false;
		for (auto& [part_start, part] : parts) {
			const StormByte::ByteSize part_end = SpanEnd(part_start, part);
			if (cursor < part_start || cursor >= part_end)
				continue;
			static_cast<void>(SliceSpan(part, cursor - part_start, part_end - cursor, merged));
			cursor = part_end;
			progressed = true;
			break;
		}
		if (!progressed)
			break;
	}

	if (merged.Available() > StormByte::ByteSize{0})
		m_spans.insert_or_assign(merged_start, std::move(merged));
	CollectGarbage();
	NoteResident();
}

StormByte::ByteSize BufferedReader::Lookback() const noexcept {
	// 64 KiB is the smallest seek that reaches this cache. 1 MiB covers a
	// packet-sized correction. The configured window stays: a 1 MiB cap must
	// not turn into one chunk of readahead and a short refill on every read.
	constexpr StormByte::ByteSize Minimum{64 * 1024};
	constexpr StormByte::ByteSize Maximum{1024 * 1024};
	if (m_max_memory <= Minimum)
		return StormByte::ByteSize{0};
	auto reserve = m_read_chunk > StormByte::ByteSize{0} ? m_read_chunk : Minimum;
	if (m_read_ahead > reserve)
		reserve = m_read_ahead;
	if (reserve >= m_max_memory)
		return StormByte::ByteSize{0};
	const auto room = m_max_memory - reserve;
	if (room < Minimum)
		return StormByte::ByteSize{0};
	return room < Maximum ? room : Maximum;
}

void BufferedReader::RememberIsland() const noexcept {
	auto it = FindSpan(m_tell);
	if (it == m_spans.end()) {
		for (auto candidate = m_spans.begin(); candidate != m_spans.end(); ++candidate)
			if (SpanEnd(candidate->first, candidate->second) == m_tell)
				it = candidate;
	}
	if (it == m_spans.end())
		return;
	m_kept_at = m_tell;
	m_kept_valid = true;
}

StormByte::ByteSize BufferedReader::IslandRoom() const noexcept {
	if (m_max_memory == StormByte::ByteSize{0})
		return StormByte::ByteSize{0};
	const auto back = Lookback();
	if (back >= m_max_memory)
		return StormByte::ByteSize{0};
	const auto ahead = AheadTarget();
	if (ahead > m_max_memory - back)
		return StormByte::ByteSize{0};
	return m_max_memory - back - ahead;
}

bool BufferedReader::KeptSpan(const StormByte::ByteSize start, const StormByte::ByteSize end) const noexcept {
	if (!m_kept_valid || start >= end)
		return false;
	return (m_kept_at >= start && m_kept_at < end) || end == m_kept_at;
}

void BufferedReader::ReleaseHistory(const StormByte::ByteSize history) const {
	if (history == StormByte::ByteSize{0})
		return;
	const auto before = CachedBytes();
	const auto room = IslandRoom();
	StormByte::ByteSize kept_start{0};
	StormByte::ByteSize kept_end{0};
	bool spare = false;
	if (m_kept_valid && room > StormByte::ByteSize{0}) {
		auto it = FindSpan(m_kept_at);
		if (it == m_spans.end()) {
			for (auto candidate = m_spans.begin(); candidate != m_spans.end(); ++candidate)
				if (SpanEnd(candidate->first, candidate->second) == m_kept_at)
					it = candidate;
		}
		if (it != m_spans.end()) {
			const auto start = it->first;
			const auto end = SpanEnd(start, it->second);
			const bool live = (m_tell >= start && m_tell < end) || end == m_tell;
			if (!live && KeptSpan(start, end)) {
				// Prefer the bytes a backward seek rereads, then whatever was
				// already prefetched past the cursor we left.
				const auto near = m_kept_at < end ? m_kept_at : end;
				auto keep_to = near < start ? start : near;
				auto keep_from = start;
				if (keep_to > start) {
					const auto behind = keep_to - start;
					if (behind > room)
						keep_from = keep_to - room;
				}
				const auto kept = keep_to > keep_from ? keep_to - keep_from : StormByte::ByteSize{0};
				auto leftover = room > kept ? room - kept : StormByte::ByteSize{0};
				if (end > keep_to && leftover > StormByte::ByteSize{0}) {
					const auto extra = end - keep_to;
					if (extra < leftover)
						leftover = extra;
					keep_to = keep_to + leftover;
				}
				if (keep_from > start)
					EraseRange(start, keep_from);
				if (keep_to < end)
					EraseRange(keep_to, end);
				kept_start = keep_from;
				kept_end = keep_to;
				spare = kept_end > kept_start;
			}
		}
	}
	if (!spare)
		EraseRange(StormByte::ByteSize{0}, history);
	else {
		const auto left = kept_start < history ? kept_start : history;
		if (left > StormByte::ByteSize{0})
			EraseRange(StormByte::ByteSize{0}, left);
		if (kept_end < history)
			EraseRange(kept_end, history);
	}
	if (CachedBytes() < before)
		++m_evicted;
}

StormByte::ByteSize BufferedReader::AheadTarget() const noexcept {
	auto goal = m_grown_ahead;
	if (m_max_memory == StormByte::ByteSize{0})
		return goal;
	const auto back = Lookback();
	if (back < m_max_memory) {
		const auto room = m_max_memory - back;
		if (goal > room)
			goal = room;
	}
	else if (goal > m_max_memory)
		goal = m_max_memory;
	return goal;
}

StormByte::ByteSize BufferedReader::AheadLow() const noexcept {
	return AheadTarget() / 2;
}

void BufferedReader::EvictForPrefetch(const StormByte::ByteSize need) const {
	if (m_max_memory == StormByte::ByteSize{0} || need == StormByte::ByteSize{0})
		return;
	if (m_owner && m_owner->OriginHasSize()) {
		const auto size = m_owner->OriginSize();
		if (size.has_value() && m_tell + CoverageFrom(m_tell) >= *size)
			return;
	}

	const auto back = Lookback();
	const auto history = m_tell > back ? m_tell - back : StormByte::ByteSize{0};
	ReleaseHistory(history);

	while (CachedBytes() + need > m_max_memory && !m_spans.empty()) {
		const auto pull_at = m_tell + CoverageFrom(m_tell);
		auto victim = m_spans.end();
		StormByte::ByteSize farthest{0};
		// The earlier island goes only when nothing else can make the pull fit.
		for (int pass = 0; pass < 2 && victim == m_spans.end(); ++pass) {
			for (auto it = m_spans.begin(); it != m_spans.end(); ++it) {
				const auto end = SpanEnd(it->first, it->second);
				const bool live = (m_tell >= it->first && m_tell < end) || end == m_tell
					|| (pull_at >= it->first && pull_at < end);
				if (live)
					continue;
				if (pass == 0 && KeptSpan(it->first, end))
					continue;
				const auto distance = DistanceToTell(it->first, it->second, m_tell);
				if (victim == m_spans.end() || distance > farthest) {
					victim = it;
					farthest = distance;
				}
			}
		}
		if (victim != m_spans.end()) {
			if (KeptSpan(victim->first, SpanEnd(victim->first, victim->second)))
				m_kept_valid = false;
			m_spans.erase(victim);
			++m_evicted;
			continue;
		}

		auto it = FindSpan(m_tell);
		if (it == m_spans.end()) {
			for (auto candidate = m_spans.begin(); candidate != m_spans.end(); ++candidate)
				if (SpanEnd(candidate->first, candidate->second) == m_tell)
					it = candidate;
		}
		if (it == m_spans.end() || it->first >= m_tell)
			break;
		const auto overflow = CachedBytes() + need - m_max_memory;
		const auto behind = m_tell - it->first;
		const auto drop = overflow < behind ? overflow : behind;
		if (drop == StormByte::ByteSize{0})
			break;
		EraseRange(it->first, it->first + drop);
		++m_evicted;
	}
	if (StormByte::Buffer::IO::ReadTelemetry* io = IoTelemetry())
		StormByte::Buffer::Backend::StoreTelemetryCounter(io->m_evicted, m_evicted);
}

void BufferedReader::CollectGarbage() const {
	if (m_max_memory == StormByte::ByteSize{0}) {
		m_evicted += m_spans.size();
		DropCache();
		if (StormByte::Buffer::IO::ReadTelemetry* io = IoTelemetry())
			StormByte::Buffer::Backend::StoreTelemetryCounter(io->m_evicted, m_evicted);
		return;
	}

	while (CachedBytes() > m_max_memory && !m_spans.empty()) {
		auto victim = m_spans.end();
		StormByte::ByteSize farthest{0};
		for (int pass = 0; pass < 2 && victim == m_spans.end(); ++pass) {
			for (auto it = m_spans.begin(); it != m_spans.end(); ++it) {
				const StormByte::ByteSize distance = DistanceToTell(it->first, it->second, m_tell);
				if (distance == StormByte::ByteSize{0})
					continue;
				if (pass == 0 && KeptSpan(it->first, SpanEnd(it->first, it->second)))
					continue;
				if (victim == m_spans.end() || distance > farthest) {
					victim = it;
					farthest = distance;
				}
			}
		}

		if (victim != m_spans.end()) {
			if (KeptSpan(victim->first, SpanEnd(victim->first, victim->second)))
				m_kept_valid = false;
			m_spans.erase(victim);
			++m_evicted;
			continue;
		}

		auto it = FindSpan(m_tell);
		if (it == m_spans.end()) {
			// Half-open spans: Tell on the last byte is not "inside", but that
			// page is the lookback window. Windows hits this when the prefetcher
			// commits the final pull after the cursor has already reached EOF.
			for (auto candidate = m_spans.begin(); candidate != m_spans.end(); ++candidate) {
				if (SpanEnd(candidate->first, candidate->second) == m_tell)
					it = candidate;
			}
		}
		if (it == m_spans.end()) {
			m_spans.erase(std::prev(m_spans.end()));
			++m_evicted;
			continue;
		}

		const StormByte::ByteSize start = it->first;
		const StormByte::ByteSize end = SpanEnd(start, it->second);
		const StormByte::ByteSize others = CachedBytes() - it->second.Available();
		const StormByte::ByteSize budget = m_max_memory > others ? m_max_memory - others : StormByte::ByteSize{0};
		if (budget == StormByte::ByteSize{0}) {
			// A pure lookback span must not push out the bytes at Tell.
			auto history = m_spans.end();
			for (auto candidate = m_spans.begin(); candidate != m_spans.end(); ++candidate) {
				if (candidate == it)
					continue;
				if (SpanEnd(candidate->first, candidate->second) <= m_tell) {
					history = candidate;
					break;
				}
			}
			if (history != m_spans.end()) {
				m_spans.erase(history);
				++m_evicted;
				continue;
			}
			m_spans.erase(it);
			++m_evicted;
			break;
		}

		const StormByte::ByteSize near = m_tell < start ? start : (m_tell > end ? end : m_tell);
		StormByte::ByteSize keep_to = near + budget;
		if (keep_to > end)
			keep_to = end;
		StormByte::ByteSize keep_from = start;
		if (keep_to > budget) {
			const StormByte::ByteSize back = keep_to - budget;
			if (back > start)
				keep_from = back;
		}
		if (keep_from > start || keep_to < end) {
			FIFO kept = std::move(it->second);
			m_spans.erase(it);
			if (keep_from > start)
				TrimFront(kept, keep_from - start);
			if (kept.Available() > StormByte::ByteSize{0})
				m_spans.emplace(keep_from, std::move(kept));
			if (keep_to < end)
				EraseRange(keep_to, end);
		}
		++m_evicted;
		break;
	}
	if (StormByte::Buffer::IO::ReadTelemetry* io = IoTelemetry())
		StormByte::Buffer::Backend::StoreTelemetryCounter(io->m_evicted, m_evicted);
}

Result BufferedReader::EnsureOrigin(const StormByte::ByteSize pos) const {
	if (!m_owner)
		return { Status::Failed, 0 };

	bool valid = false;
	StormByte::ByteSize origin{0};
	bool seekable = false;
	bool exhausted = false;
	{
		StormByte::Safe::UniqueLock lock(m_mutex);
		valid = m_origin_valid;
		origin = m_origin_pos;
		exhausted = m_origin_exhausted;
		seekable = m_owner->OriginCanSeek();
	}

	if (valid && origin == pos && !exhausted)
		return { Status::Ok, 0 };
	if (!seekable)
		return { Status::Failed, 0 };
	if (!OffsetFits(pos))
		return { Status::Failed, 0 };

	const Result seeked = InvokeOrigin([this, pos] {
		return m_owner->OriginSeek(static_cast<std::ptrdiff_t>(pos), Position::Absolute);
	});
	if (seeked.status != Status::Ok)
		return { Status::Failed, 0 };

	StormByte::Safe::UniqueLock lock(m_mutex);
	m_origin_pos = pos;
	m_origin_valid = true;
	m_origin_exhausted = false;
	m_hold_prefetch = false;
	++m_seek_origin;
	if (m_seek_epoch)
		m_seek_did_origin = true;
	if (StormByte::Buffer::IO::ReadTelemetry* io = IoTelemetry())
		StormByte::Buffer::Backend::StoreTelemetryCounter(io->m_seek_origin, m_seek_origin);
	return { Status::Ok, 0 };
}

Result BufferedReader::PullAt(const StormByte::ByteSize at, const StormByte::ByteSize n, FIFO& dest) const {
	if (!m_owner)
		return { Status::Failed, 0 };
	if (n == StormByte::ByteSize{0})
		return { Status::Ok, 0 };

	StormByte::Safe::UniqueLock origin(m_origin_io);
	StormByte::ByteSize request = n;
	{
		StormByte::Safe::UniqueLock lock(m_mutex);
		if (!m_open || m_failed)
			return { Status::Failed, 0 };
		request = std::min(request, m_read_chunk);
		if (m_max_memory > StormByte::ByteSize{0})
			request = std::min(request, m_max_memory);
	}

	const Result aligned = EnsureOrigin(at);
	if (aligned.status != Status::Ok)
		return aligned;

	FIFO chunk;
	{
		StormByte::Safe::UniqueLock lock(m_mutex);
		++m_transfers.Calls;
		m_transfers.LastRequest = request;
		m_transfers.MaxRequest = std::max(m_transfers.MaxRequest, request);
		m_transfers.InFlight = request;
	}
	const Result pulled = InvokeOrigin([this, request, &chunk] { return m_owner->OriginPull(request, chunk); });

	StormByte::Safe::UniqueLock lock(m_mutex);
	m_transfers.InFlight = StormByte::ByteSize{0};
	if (pulled.count > request || pulled.count > chunk.Available())
		return {Status::Error, 0};
	m_transfers.Bytes = m_transfers.Bytes + pulled.count;
	if (pulled.status == Status::Failed || pulled.status == Status::Error)
		return { pulled.status, 0 };
	if (pulled.count > StormByte::ByteSize{0}) {
		m_origin = m_origin + pulled.count;
		m_origin_pos = at + pulled.count;
		m_origin_valid = true;
		FIFO stored;
		static_cast<void>(chunk.Peek(pulled.count, stored));
		static_cast<void>(dest.Write(pulled.count, chunk));
		CommitSpan(at, std::move(stored));
		if (StormByte::Buffer::IO::ReadTelemetry* io = IoTelemetry())
			StormByte::Buffer::Backend::StoreTelemetryCounter(io->m_origin, m_origin);
	}
	if (pulled.status == Status::End)
		m_origin_exhausted = true;
	return { pulled.status, pulled.count };
}

Result BufferedReader::Serve(const StormByte::ByteSize n, FIFO& dest, const bool consume) const {
	std::lock_guard operation(m_operations);
	const auto started = std::chrono::steady_clock::now();
	std::optional<StormByte::Buffer::Telemetry::OperationSample> telemetry_sample;
	if (consume) {
		if (StormByte::Buffer::IO::ReadTelemetry* io = IoTelemetry())
			telemetry_sample.emplace(io->MeasureOperation());
	}

	std::chrono::milliseconds wait{0};
	bool can_prefetch = false;
	{
		StormByte::Safe::UniqueLock lock(m_mutex);
		if (!m_open || m_failed || m_state != StormByte::Buffer::IO::State::Idle || !m_owner)
			return { Status::Failed, 0 };
		wait = m_max_wait;
		can_prefetch = !m_hold_prefetch
			&& m_read_ahead > StormByte::ByteSize{0}
			&& m_max_memory > StormByte::ByteSize{0};
	}

	if (n == StormByte::ByteSize{0}) {
		FIFO out;
		StormByte::ByteSize count{0};
		{
			StormByte::Safe::UniqueLock lock(m_mutex);
			count = CoverageFrom(m_tell);
			if (count > StormByte::ByteSize{0})
				static_cast<void>(CopyFromCache(m_tell, count, out));
			if (consume && count > StormByte::ByteSize{0}) {
				StormByte::ByteSize ahead{0};
				StormByte::ByteSize back{0};
				SplitHit(m_tell, count, m_max_tell, ahead, back);
				m_tell = m_tell + count;
				if (m_tell >= m_replay_start + m_replay.Available())
					m_replay = FIFO{};
				if (m_tell > m_max_tell)
					m_max_tell = m_tell;
				if (DeviceSynced())
					m_hold_prefetch = false;
				CollectGarbage();
				m_delivered = m_delivered + count;
				m_hit_ahead = m_hit_ahead + ahead;
				m_hit_back = m_hit_back + back;
				NoteWait(std::chrono::steady_clock::now() - started);
				if (StormByte::Buffer::IO::ReadTelemetry* io = IoTelemetry()) {
					StormByte::Buffer::Backend::StoreTelemetryCounter(io->m_delivered, m_delivered);
					StormByte::Buffer::Backend::StoreTelemetryCounter(io->m_hit_ahead, m_hit_ahead);
					StormByte::Buffer::Backend::StoreTelemetryCounter(io->m_hit_back, m_hit_back);
					if (telemetry_sample)
						telemetry_sample->Commit(count);
				}
			}
		}
		if (count > StormByte::ByteSize{0})
			dest = std::move(out);
		bool ended = false;
		{
			StormByte::Safe::UniqueLock lock(m_mutex);
			ended = count == StormByte::ByteSize{0} && m_origin_exhausted;
		}
		RequestPrefetch();
		if (ended)
			return { Status::End, 0 };
		return { Status::Ok, count };
	}

	if (can_prefetch) {
		StormByte::Safe::UniqueLock lock(m_mutex);
		if (!m_open)
			return { Status::Failed, 0 };
		if (consume)
			NoteSlack(CoverageFrom(m_tell), n);
		if (CoverageFrom(m_tell) < n && !m_origin_exhausted && !m_failed && !m_hold_prefetch) {
			auto goal = CoverageGoal(n);
			const auto ahead = AheadTarget();
			if (ahead > goal)
				goal = ahead;
			m_prefetch_target = goal;
			m_prefetch_run = true;
			m_cancel_prefetch.store(false);
			m_cv.notify_all();
			if (wait.count() == 0) {
				m_cv.wait(lock, [this, n] {
					return m_stop.load()
						|| m_failed
						|| m_origin_exhausted
						|| CoverageFrom(m_tell) >= n
						|| !m_prefetch_run
						|| m_hold_prefetch;
				});
			}
			else {
				const auto deadline = std::chrono::steady_clock::now() + wait;
				while (CoverageFrom(m_tell) < n && !m_origin_exhausted && !m_failed
						&& !m_stop.load() && m_prefetch_run && !m_hold_prefetch) {
					if (m_cv.wait_until(lock, deadline) == StormByte::Safe::CvStatus::Timeout)
						break;
				}
				if (CoverageFrom(m_tell) < n && !m_origin_exhausted && !m_failed
						&& m_prefetch_run && !m_hold_prefetch) {
					++m_try_again;
					NoteWait(std::chrono::steady_clock::now() - started);
					if (StormByte::Buffer::IO::ReadTelemetry* io = IoTelemetry())
						StormByte::Buffer::Backend::StoreTelemetryCounter(io->m_try_again, m_try_again);
					return { Status::TryAgain, 0 };
				}
			}
		}
		else if (consume && !m_hold_prefetch && AheadTarget() > StormByte::ByteSize{0}
				&& CoverageFrom(m_tell) <= AheadLow()) {
			m_prefetch_target = AheadTarget();
			m_prefetch_run = true;
			m_cancel_prefetch.store(false);
			m_cv.notify_all();
		}
	}

	FIFO assembled;
	StormByte::ByteSize hit_ahead{0};
	StormByte::ByteSize hit_back{0};
	StormByte::ByteSize miss_bytes{0};
	for (;;) {
		StormByte::ByteSize have = assembled.Available();
		if (have >= n)
			break;

		StormByte::ByteSize pos{0};
		StormByte::ByteSize cached{0};
		StormByte::ByteSize max_tell{0};
		bool exhausted = false;
		bool failed = false;
		FIFO from_cache;
		{
			StormByte::Safe::UniqueLock lock(m_mutex);
			if (!m_open)
				return { Status::Failed, 0 };
			pos = m_tell + have;
			cached = CoverageFrom(pos);
			max_tell = m_max_tell;
			exhausted = m_origin_exhausted;
			failed = m_failed;
			if (cached > StormByte::ByteSize{0}) {
				const StormByte::ByteSize take = cached < (n - have) ? cached : (n - have);
				if (!CopyFromCache(pos, take, from_cache))
					return { Status::Failed, 0 };
				cached = take;
			}
		}
		if (failed)
			return { Status::Failed, 0 };

		if (from_cache.Available() > StormByte::ByteSize{0}) {
			SplitHit(pos, cached, max_tell, hit_ahead, hit_back);
			AppendFifo(assembled, from_cache);
			continue;
		}

		if (exhausted) {
			bool seekable = false;
			{
				StormByte::Safe::UniqueLock lock(m_mutex);
				seekable = m_owner && m_owner->OriginCanSeek();
			}
			if (!seekable)
				break;
		}

		FlushPrefetch();
		{
			// The worker may have committed this offset while FlushPrefetch waited.
			// Pulling it again would count the same origin bytes twice.
			StormByte::Safe::UniqueLock lock(m_mutex);
			if (CoverageFrom(pos) > StormByte::ByteSize{0})
				continue;
		}
		// The caller only needs the hole in front of it. Asking the origin for
		// that alone is one disk read per Read on a machine where the worker
		// loses the race. Pull a chunk and leave the surplus in the cache.
		const StormByte::ByteSize want = n - have;
		StormByte::ByteSize ask = want;
		{
			StormByte::Safe::UniqueLock lock(m_mutex);
			if (m_max_memory > StormByte::ByteSize{0} && m_read_chunk > ask)
				ask = m_read_chunk;
		}
		FIFO piece;
		const Result pulled = PullAt(pos, ask, piece);
		if (pulled.status == Status::Failed || pulled.status == Status::Error) {
			StormByte::Safe::UniqueLock lock(m_mutex);
			m_failed = true;
			return { pulled.status, 0 };
		}
		const StormByte::ByteSize filled = piece.Available() < want ? piece.Available() : want;
		miss_bytes = miss_bytes + filled;
		if (piece.Available() > want) {
			FIFO head;
			if (!piece.Read(want, head))
				return { Status::Failed, 0 };
			AppendFifo(assembled, head);
		}
		else
			AppendFifo(assembled, piece);
		if (pulled.status == Status::TryAgain || (pulled.status == Status::Ok
				&& pulled.count == StormByte::ByteSize{0})) {
			StormByte::Safe::UniqueLock lock(m_mutex);
			if (!m_owner->OriginCanSeek() && assembled.Available() > m_replay.Available()) {
				m_replay_start = m_tell;
				m_replay = std::move(assembled);
			}
			++m_try_again;
			NoteWait(std::chrono::steady_clock::now() - started);
			if (StormByte::Buffer::IO::ReadTelemetry* io = IoTelemetry())
				StormByte::Buffer::Backend::StoreTelemetryCounter(io->m_try_again, m_try_again);
			return {Status::TryAgain, 0};
		}
		if (pulled.count == StormByte::ByteSize{0})
			break;
	}

	const StormByte::ByteSize take = assembled.Available();
	bool exhausted = false;
	bool failed = false;
	{
		StormByte::Safe::UniqueLock lock(m_mutex);
		exhausted = m_origin_exhausted;
		failed = m_failed;
		if (take < n && !exhausted && !failed)
			return { Status::Failed, 0 };
		if (consume && take > StormByte::ByteSize{0}) {
			m_tell = m_tell + take;
			if (m_tell >= m_replay_start + m_replay.Available())
				m_replay = FIFO{};
			else if (m_tell > m_replay_start) {
				TrimFront(m_replay, m_tell - m_replay_start);
				m_replay_start = m_tell;
			}
			if (m_tell > m_max_tell)
				m_max_tell = m_tell;
			if (DeviceSynced())
				m_hold_prefetch = false;
			CollectGarbage();
			m_prefetch_target = m_grown_ahead;
			m_delivered = m_delivered + take;
			m_hit_ahead = m_hit_ahead + hit_ahead;
			m_hit_back = m_hit_back + hit_back;
			m_miss = m_miss + miss_bytes;
			if (StormByte::Buffer::IO::ReadTelemetry* io = IoTelemetry()) {
				StormByte::Buffer::Backend::StoreTelemetryCounter(io->m_delivered, m_delivered);
				StormByte::Buffer::Backend::StoreTelemetryCounter(io->m_hit_ahead, m_hit_ahead);
				StormByte::Buffer::Backend::StoreTelemetryCounter(io->m_hit_back, m_hit_back);
				StormByte::Buffer::Backend::StoreTelemetryCounter(io->m_miss, m_miss);
				if (telemetry_sample)
					telemetry_sample->Commit(take);
			}
		}
		if (take > StormByte::ByteSize{0} || consume)
			NoteWait(std::chrono::steady_clock::now() - started);
		if (!consume && !m_owner->OriginCanSeek() && take > m_replay.Available()) {
			m_replay_start = m_tell;
			m_replay = FIFO{};
			static_cast<void>(assembled.Peek(take, m_replay));
		}
	}

	if (take > StormByte::ByteSize{0})
		dest = std::move(assembled);
	RequestPrefetch();
	const bool end = take < n || (take == StormByte::ByteSize{0} && exhausted);
	return { end ? Status::End : Status::Ok, take };
}
