// epoll_server.cpp
//
// PHASE 1: single-threaded, event-driven echo server using epoll.
//
// ONE thread handles every connection. Compare against naive_server.cpp,
// which spawns one OS thread per connection.
//
// Level-triggered (the default, no EPOLLET). Level-triggered means epoll
// keeps reporting a fd as ready for as long as data remains unread -- so it
// is safe to do one read per event and return to the loop. Edge-triggered
// only notifies on the TRANSITION to ready, which means you MUST drain until
// EAGAIN or you silently lose data. We switch to edge-triggered later and
// measure the difference.
//
// Build:  cmake --build build
// Run:    ./build/epoll_server 9000

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/timerfd.h>
#include <unistd.h>

#include <cerrno>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <vector>

namespace {

constexpr int kMaxEvents = 512;
constexpr int kReadChunk = 4096;

long g_active   = 0;   // plain longs: single-threaded, no atomics needed
long g_accepted = 0;
long g_rejected = 0;

// Per-connection state. In a blocking thread-per-connection server this
// lives implicitly on the thread's stack; in an event loop we must store it
// explicitly, because we return to the loop between every I/O operation.
struct Conn {
    int fd = -1;
    std::vector<char> out;       // bytes echoed back but not yet written
    size_t out_off = 0;          // how much of `out` has been written
    bool want_write = false;     // is EPOLLOUT currently registered?
};

// Indexed directly by fd. File descriptors are small dense integers, so this
// is an O(1) lookup with no hashing. Phase 3 replaces the new/delete here
// with a free-list object pool.
std::vector<Conn*> g_conns;

Conn* get_conn(int fd) {
    if (fd < 0 || static_cast<size_t>(fd) >= g_conns.size()) return nullptr;
    return g_conns[static_cast<size_t>(fd)];
}

void put_conn(int fd, Conn* c) {
    if (static_cast<size_t>(fd) >= g_conns.size()) {
        g_conns.resize(static_cast<size_t>(fd) + 1, nullptr);
    }
    g_conns[static_cast<size_t>(fd)] = c;
}

int set_nonblocking(int fd) {
    int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0) return -1;
    return ::fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

void close_conn(int ep, int fd) {
    Conn* c = get_conn(fd);
    if (!c) return;
    ::epoll_ctl(ep, EPOLL_CTL_DEL, fd, nullptr);   // implicit on close(), but explicit is clearer
    ::close(fd);
    delete c;
    put_conn(fd, nullptr);
    --g_active;
}

// Register or deregister EPOLLOUT depending on whether we still owe the
// peer any bytes. Staying subscribed to EPOLLOUT with nothing to write is
// the classic busy-loop bug: the socket is almost always writable, so epoll
// would wake us continuously and burn 100% CPU.
void update_write_interest(int ep, Conn* c) {
    bool need = c->out_off < c->out.size();
    if (need == c->want_write) return;

    epoll_event ev{};
    ev.events  = static_cast<uint32_t>(EPOLLIN) |
                 (need ? static_cast<uint32_t>(EPOLLOUT) : 0u);
    ev.data.fd = c->fd;
    if (::epoll_ctl(ep, EPOLL_CTL_MOD, c->fd, &ev) == 0) {
        c->want_write = need;
    }
}

// Write as much of c->out as the kernel will take. Returns false if the
// connection is dead and should be closed.
bool flush_out(int ep, Conn* c) {
    while (c->out_off < c->out.size()) {
        ssize_t n = ::send(c->fd, c->out.data() + c->out_off,
                           c->out.size() - c->out_off, 0);
        if (n > 0) {
            c->out_off += static_cast<size_t>(n);
            continue;
        }
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            // Socket buffer full. Keep the remainder and wait for EPOLLOUT.
            break;
        }
        return false;   // real error, e.g. EPIPE
    }

    if (c->out_off >= c->out.size()) {
        c->out.clear();
        c->out_off = 0;
    }
    update_write_interest(ep, c);
    return true;
}

void handle_readable(int ep, int fd) {
    Conn* c = get_conn(fd);
    if (!c) return;

    char buf[kReadChunk];
    ssize_t n = ::recv(fd, buf, sizeof(buf), 0);

    if (n == 0) { close_conn(ep, fd); return; }        // peer closed
    if (n < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) return;
        close_conn(ep, fd);
        return;
    }

    // Echo: append to the output buffer, then try to write immediately.
    // The common case is that send() takes it all and `out` never grows.
    c->out.insert(c->out.end(), buf, buf + n);
    if (!flush_out(ep, c)) close_conn(ep, fd);

    // Level-triggered: if more data is already buffered in the kernel,
    // epoll_wait will report this fd again on the next iteration. One read
    // per event keeps a single busy connection from starving the others.
}

void handle_accept(int ep, int listen_fd) {
    // Loop: one epoll notification may cover several pending connections.
    for (;;) {
        sockaddr_in cli{};
        socklen_t len = sizeof(cli);
        int fd = ::accept(listen_fd, reinterpret_cast<sockaddr*>(&cli), &len);

        if (fd < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) return;   // drained
            if (errno == EINTR) continue;
            ++g_rejected;
            if (errno == EMFILE || errno == ENFILE) {
                std::fprintf(stderr, "[epoll] accept: out of fds\n");
                return;
            }
            std::perror("accept");
            return;
        }

        if (set_nonblocking(fd) < 0) { ::close(fd); ++g_rejected; continue; }

        int yes = 1;
        ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes));

        Conn* c = new Conn();
        c->fd = fd;
        put_conn(fd, c);

        epoll_event ev{};
        ev.events  = EPOLLIN;          // level-triggered: no EPOLLET
        ev.data.fd = fd;
        if (::epoll_ctl(ep, EPOLL_CTL_ADD, fd, &ev) < 0) {
            std::perror("epoll_ctl ADD");
            ::close(fd);
            delete c;
            put_conn(fd, nullptr);
            ++g_rejected;
            continue;
        }

        ++g_accepted;
        ++g_active;
    }
}

} // namespace

int main(int argc, char** argv) {
    int port = (argc > 1) ? std::atoi(argv[1]) : 9000;

    // Writing to a socket the peer already closed raises SIGPIPE, which by
    // default kills the process. Ignore it and handle EPIPE from send().
    std::signal(SIGPIPE, SIG_IGN);

    int listen_fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) { std::perror("socket"); return 1; }

    int yes = 1;
    ::setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));

    // The LISTENING socket must be non-blocking too. Otherwise accept() can
    // block the entire event loop when a client aborts between the SYN and
    // our accept() call -- a real, if rare, source of total server stalls.
    if (set_nonblocking(listen_fd) < 0) { std::perror("fcntl"); return 1; }

    sockaddr_in addr{};
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port        = htons(static_cast<uint16_t>(port));

    if (::bind(listen_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        std::perror("bind"); return 1;
    }
    if (::listen(listen_fd, 4096) < 0) { std::perror("listen"); return 1; }

    int ep = ::epoll_create1(0);
    if (ep < 0) { std::perror("epoll_create1"); return 1; }

    epoll_event ev{};
    ev.events  = EPOLLIN;
    ev.data.fd = listen_fd;
    if (::epoll_ctl(ep, EPOLL_CTL_ADD, listen_fd, &ev) < 0) {
        std::perror("epoll_ctl listen"); return 1;
    }

    // Stats via timerfd rather than a background thread, so this server is
    // genuinely single-threaded and the comparison against naive_server is
    // not muddied by a helper thread.
    int tfd = ::timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK);
    itimerspec its{};
    its.it_interval.tv_sec = 1;
    its.it_value.tv_sec    = 1;
    ::timerfd_settime(tfd, 0, &its, nullptr);
    ev.events  = EPOLLIN;
    ev.data.fd = tfd;
    ::epoll_ctl(ep, EPOLL_CTL_ADD, tfd, &ev);

    g_conns.resize(1024, nullptr);

    std::fprintf(stderr, "[epoll] single-threaded level-triggered server on port %d\n", port);

    std::vector<epoll_event> events(kMaxEvents);
    long last_accepted = 0;

    for (;;) {
        int n = ::epoll_wait(ep, events.data(), kMaxEvents, -1);
        if (n < 0) {
            if (errno == EINTR) continue;
            std::perror("epoll_wait");
            break;
        }

        for (int i = 0; i < n; ++i) {
            int fd = events[i].data.fd;
            uint32_t e = events[i].events;

            if (fd == listen_fd) {
                handle_accept(ep, listen_fd);
                continue;
            }

            if (fd == tfd) {
                uint64_t expirations;
                ssize_t r = ::read(tfd, &expirations, sizeof(expirations));
                (void)r;
                std::fprintf(stderr,
                             "[epoll] active=%-6ld accepted=%-8ld (+%ld/s) rejected=%ld\n",
                             g_active, g_accepted, g_accepted - last_accepted, g_rejected);
                last_accepted = g_accepted;
                continue;
            }

            // Errors and hangups first -- no point reading a dead socket.
            if (e & (EPOLLHUP | EPOLLERR)) { close_conn(ep, fd); continue; }

            if (e & EPOLLOUT) {
                Conn* c = get_conn(fd);
                if (c && !flush_out(ep, c)) { close_conn(ep, fd); continue; }
            }

            if (e & EPOLLIN) {
                handle_readable(ep, fd);
            }
        }
    }

    ::close(listen_fd);
    ::close(ep);
    return 0;
}
