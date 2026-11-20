//===----------------------------------------------------------------------===//
// wire-transport: one TCP connection between two nodes
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/wire/codec.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/mutex.hpp"

#include <condition_variable>

namespace skein {

//! What writing one frame cost
struct LinkWriteStats {
	FrameEncodeStats encode;
	//! Bytes written, header included
	idx_t wire_bytes = 0;
	//! Time until the connection was free for this frame
	int64_t wait_ns = 0;
	//! Time in the socket write; includes the time a slow reader holds the writer back
	int64_t send_ns = 0;
};

//! One connection. Any thread may write; frames go out whole, and a control frame never waits behind more than the
//! data frame being written. One thread reads.
class Link {
public:
	//! Takes ownership of a connected socket
	explicit Link(int fd);
	~Link();
	Link(const Link &) = delete;
	Link &operator=(const Link &) = delete;

	//! Connects to host:port. Throws IOException when that fails within the timeout.
	static unique_ptr<Link> Connect(const string &host, int port, int timeout_ms);

	//! Returns false when the connection is gone.
	bool Write(FrameType type, const string &payload = string(), LinkWriteStats *stats = nullptr, bool compress = true);
	template <class T>
	bool Write(FrameType type, const T &value) {
		return Write(type, EncodePayload(value));
	}
	//! Blocks until a frame arrives. Returns false when the peer closed the connection or it failed; throws
	//! IOException on a corrupt frame.
	bool Read(WireFrame &frame);
	//! Read gives up after this long without data (0 = wait forever)
	void SetReadTimeout(int timeout_ms);
	//! Unblocks readers and writers on both ends; the link is unusable afterwards
	void Shutdown();
	//! Shutdown, after a last frame when it can go out without waiting: no other frame is being written and the
	//! socket takes it whole at once. Returns whether it went out. Never blocks, so another thread may call it while
	//! the link's reader waits in Read: a frame that does not fit at once is cut short, and the peer reads a
	//! connection that closed.
	bool ShutdownAfter(FrameType type, const string &payload);
	//! Whether a link nobody reads is still open with nothing to read: the peer has not closed it and has not sent
	//! anything. Does not block.
	bool IsQuiet();

private:
	int fd;
	duckdb::mutex write_lock;
	std::condition_variable write_turn;
	bool writing = false;
	idx_t control_waiting = 0;
	duckdb::atomic<bool> shut {false};
};

//! A listening socket
class Listener {
public:
	//! Binds address:port (port 0 picks a free one). Throws IOException on failure.
	Listener(const string &address, int port);
	~Listener();

	int Port() const {
		return port;
	}
	//! Waits for a connection; nullptr once Close was called
	unique_ptr<Link> Accept();
	void Close();

private:
	int fd;
	int port;
	//! Close writes a byte to wake[1]: Accept polls wake[0] next to fd and returns at once
	int wake[2] = {-1, -1};
	duckdb::atomic<bool> closed {false};
};

} // namespace skein
