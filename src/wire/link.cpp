#include "skein/wire/link.hpp"

#include "duckdb/common/exception.hpp"

#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

namespace skein {

using namespace duckdb;

#ifdef MSG_NOSIGNAL
static constexpr int SEND_FLAGS = MSG_NOSIGNAL;
#else
static constexpr int SEND_FLAGS = 0;
#endif

//! Keepalive probes on an idle connection: they keep firewalls and NAT from dropping it silently, and close it
//! within about half a minute when the peer is gone without a word
static constexpr int KEEPALIVE_IDLE_S = 15;
static constexpr int KEEPALIVE_INTERVAL_S = 5;
static constexpr int KEEPALIVE_COUNT = 3;

static void ConfigureSocket(int fd) {
	int one = 1;
	setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
	setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &one, sizeof(one));
	int idle = KEEPALIVE_IDLE_S, interval = KEEPALIVE_INTERVAL_S, count = KEEPALIVE_COUNT;
#ifdef TCP_KEEPIDLE
	setsockopt(fd, IPPROTO_TCP, TCP_KEEPIDLE, &idle, sizeof(idle));
#elif defined(TCP_KEEPALIVE)
	setsockopt(fd, IPPROTO_TCP, TCP_KEEPALIVE, &idle, sizeof(idle));
#endif
#ifdef TCP_KEEPINTVL
	setsockopt(fd, IPPROTO_TCP, TCP_KEEPINTVL, &interval, sizeof(interval));
#endif
#ifdef TCP_KEEPCNT
	setsockopt(fd, IPPROTO_TCP, TCP_KEEPCNT, &count, sizeof(count));
#endif
#ifdef SO_NOSIGPIPE
	setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
#endif
}

Link::Link(int fd_p) : fd(fd_p) {
	ConfigureSocket(fd);
}

Link::~Link() {
	close(fd);
}

unique_ptr<Link> Link::Connect(const string &host, int port, int timeout_ms) {
	addrinfo hints {};
	hints.ai_family = AF_UNSPEC;
	hints.ai_socktype = SOCK_STREAM;
	addrinfo *addresses = nullptr;
	auto service = std::to_string(port);
	auto rc = getaddrinfo(host.c_str(), service.c_str(), &hints, &addresses);
	if (rc != 0) {
		throw IOException("skein: cannot resolve %s: %s", host, gai_strerror(rc));
	}
	string last_error = "no address";
	for (auto address = addresses; address; address = address->ai_next) {
		int fd = socket(address->ai_family, address->ai_socktype, address->ai_protocol);
		if (fd < 0) {
			last_error = strerror(errno);
			continue;
		}
		// Non-blocking for the connect only, so an unreachable node costs the timeout and not the OS default.
		auto flags = fcntl(fd, F_GETFL, 0);
		fcntl(fd, F_SETFL, flags | O_NONBLOCK);
		auto connected = connect(fd, address->ai_addr, address->ai_addrlen) == 0;
		if (!connected && errno == EINPROGRESS) {
			pollfd waiter {fd, POLLOUT, 0};
			if (poll(&waiter, 1, timeout_ms) > 0) {
				int error = 0;
				socklen_t length = sizeof(error);
				getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &length);
				connected = error == 0;
				errno = error;
			} else {
				errno = ETIMEDOUT;
			}
		}
		if (connected) {
			fcntl(fd, F_SETFL, flags);
			freeaddrinfo(addresses);
			return make_uniq<Link>(fd);
		}
		last_error = strerror(errno);
		close(fd);
	}
	freeaddrinfo(addresses);
	throw IOException("skein: cannot connect to %s:%d: %s", host, port, last_error);
}

static int64_t NanosSince(std::chrono::steady_clock::time_point start) {
	return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - start).count();
}

bool Link::Write(FrameType type, const string &payload, LinkWriteStats *stats, bool compress) {
	auto frame = EncodeFrame(type, payload, stats ? &stats->encode : nullptr, compress);
	auto control = IsControlFrame(type);
	auto started = std::chrono::steady_clock::now();
	{
		unique_lock<mutex> guard(write_lock);
		if (control) {
			control_waiting++;
			write_turn.wait(guard, [&]() { return !writing; });
			control_waiting--;
		} else {
			write_turn.wait(guard, [&]() { return !writing && control_waiting == 0; });
		}
		writing = true;
	}
	if (stats) {
		stats->wire_bytes = frame.size();
		stats->wait_ns = NanosSince(started);
		started = std::chrono::steady_clock::now();
	}
	bool ok = !shut;
	idx_t done = 0;
	while (ok && done < frame.size()) {
		auto sent = ::send(fd, frame.data() + done, frame.size() - done, SEND_FLAGS);
		if (sent < 0) {
			if (errno == EINTR) {
				continue;
			}
			ok = false;
			break;
		}
		done += NumericCast<idx_t>(sent);
	}
	if (stats) {
		stats->send_ns = NanosSince(started);
	}
	{
		lock_guard<mutex> guard(write_lock);
		writing = false;
	}
	write_turn.notify_all();
	return ok;
}

static bool ReadExactly(int fd, char *buffer, idx_t length) {
	while (length > 0) {
		auto received = ::recv(fd, buffer, length, 0);
		if (received == 0) {
			return false;
		}
		if (received < 0) {
			if (errno == EINTR) {
				continue;
			}
			return false;
		}
		buffer += received;
		length -= NumericCast<idx_t>(received);
	}
	return true;
}

bool Link::Read(WireFrame &frame) {
	char raw[WIRE_HEADER_BYTES];
	if (!ReadExactly(fd, raw, WIRE_HEADER_BYTES)) {
		return false;
	}
	auto header = DecodeHeader(const_data_ptr_cast(raw));
	string body(header.wire_bytes, '\0');
	if (header.wire_bytes > 0 && !ReadExactly(fd, &body[0], header.wire_bytes)) {
		return false;
	}
	frame.type = header.type;
	frame.payload = DecodePayload(header, body);
	return true;
}

void Link::SetReadTimeout(int timeout_ms) {
	timeval timeout {};
	timeout.tv_sec = timeout_ms / 1000;
	timeout.tv_usec = (timeout_ms % 1000) * 1000;
	setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
}

void Link::Shutdown() {
	shut = true;
	shutdown(fd, SHUT_RDWR);
}

bool Link::ShutdownAfter(FrameType type, const string &payload) {
	auto frame = EncodeFrame(type, payload, nullptr, false);
	bool turn = false;
	{
		lock_guard<mutex> guard(write_lock);
		if (!writing && !shut) {
			writing = true;
			turn = true;
		}
	}
	idx_t done = 0;
	while (turn && done < frame.size()) {
		auto sent = ::send(fd, frame.data() + done, frame.size() - done, SEND_FLAGS | MSG_DONTWAIT);
		if (sent < 0) {
			if (errno == EINTR) {
				continue;
			}
			break;
		}
		done += NumericCast<idx_t>(sent);
	}
	// (what was sent goes out before the close: the shutdown of the writing side follows the data)
	Shutdown();
	if (turn) {
		{
			lock_guard<mutex> guard(write_lock);
			writing = false;
		}
		write_turn.notify_all();
	}
	return turn && done == frame.size();
}

bool Link::IsQuiet() {
	if (shut) {
		return false;
	}
	char byte;
	auto got = recv(fd, &byte, 1, MSG_PEEK | MSG_DONTWAIT);
	return got < 0 && (errno == EAGAIN || errno == EWOULDBLOCK);
}

Listener::Listener(const string &address, int port_p) : fd(-1), port(port_p) {
	sockaddr_in addr {};
	addr.sin_family = AF_INET;
	addr.sin_port = htons(NumericCast<uint16_t>(port_p));
	if (inet_pton(AF_INET, address.c_str(), &addr.sin_addr) != 1) {
		throw IOException("skein: '%s' is not an IPv4 address to listen on", address);
	}
	if (addr.sin_addr.s_addr == htonl(INADDR_ANY)) {
		// The address is also what the other nodes are told to connect to.
		throw InvalidInputException("skein: a node cannot listen on %s: skein_listen_address has to be an address of "
		                            "this node that every other node of the cluster can connect to",
		                            address);
	}
	fd = socket(AF_INET, SOCK_STREAM, 0);
	if (fd < 0) {
		throw IOException("skein: cannot create a socket: %s", strerror(errno));
	}
	int one = 1;
	setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
	if (bind(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) != 0 || listen(fd, 128) != 0) {
		string error = strerror(errno);
		close(fd);
		throw IOException("skein: cannot listen on %s:%d: %s", address, port_p, error);
	}
	socklen_t length = sizeof(addr);
	getsockname(fd, reinterpret_cast<sockaddr *>(&addr), &length);
	port = ntohs(addr.sin_port);
	if (pipe(wake) != 0) {
		string error = strerror(errno);
		close(fd);
		throw IOException("skein: cannot create a pipe: %s", error);
	}
	fcntl(wake[1], F_SETFL, fcntl(wake[1], F_GETFL) | O_NONBLOCK);
}

Listener::~Listener() {
	Close();
	close(fd);
	close(wake[0]);
	close(wake[1]);
}

unique_ptr<Link> Listener::Accept() {
	while (!closed) {
		// Closing a socket does not reliably wake a blocked accept: Close wakes the poll through the pipe instead.
		pollfd waiters[2] = {{fd, POLLIN, 0}, {wake[0], POLLIN, 0}};
		if (poll(waiters, 2, -1) <= 0 || waiters[1].revents != 0) {
			continue;
		}
		int peer = accept(fd, nullptr, nullptr);
		if (peer >= 0) {
			return make_uniq<Link>(peer);
		}
	}
	return nullptr;
}

void Listener::Close() {
	if (closed.exchange(true)) {
		return;
	}
	char byte = 0;
	// The pipe is non-blocking and only ever holds this one byte
	(void)!write(wake[1], &byte, 1);
}

} // namespace skein
