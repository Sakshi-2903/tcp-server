// naive_server.cpp
//
// PHASE 0 BASELINE: one OS thread per connection.
//
// This is intentionally the "wrong" design. Keep it forever -- every
// performance claim you make in Phase 5 is measured against this file.
//
// Build:  cmake -B build && cmake --build build
// Run:    ./build/naive_server 9000

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <exception>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>

namespace {

std::atomic<long> g_active{0};   // connections currently open
std::atomic<long> g_accepted{0}; // connections accepted since start
std::atomic<long> g_rejected{0}; // accept() failures (usually EMFILE)
std::atomic<bool> g_running{true};

constexpr int kBufSize = 4096;

} // namespace

// One of these runs on its own OS thread, for every single client.
// Each thread costs ~8 MB of virtual address space for its stack plus a
// kernel task struct, and every read/write blocks that whole thread.
void handle_client(int fd) {
    g_active.fetch_add(1, std::memory_order_relaxed);

    // Disable Nagle so small echo replies are not delayed ~40ms.
    // Without this your latency numbers are measuring Nagle, not your server.
    int yes = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes));

    char buf[kBufSize];
    bool alive = true;

    while (alive) {
        ssize_t n = ::recv(fd, buf, sizeof(buf), 0);

        if (n == 0) break;                       // peer closed cleanly
        if (n < 0) {
            if (errno == EINTR) continue;        // interrupted by a signal
            break;                               // real error
        }

        // Echo it back. send() may accept FEWER bytes than we gave it,
        // so we must loop. Forgetting this is the #1 silent data-corruption
        // bug in hand-written socket code.
        ssize_t off = 0;
        while (off < n) {
            ssize_t w = ::send(fd, buf + off, static_cast<size_t>(n - off), 0);
            if (w < 0) {
                if (errno == EINTR) continue;
                alive = false;
                break;
            }
            off += w;
        }
    }

    ::close(fd);
    g_active.fetch_sub(1, std::memory_order_relaxed);
}

void stats_loop() {
    long last_accepted = 0;
    while (g_running.load(std::memory_order_relaxed)) {
        std::this_thread::sleep_for(std::chrono::seconds(1));
        long acc = g_accepted.load(std::memory_order_relaxed);
        std::fprintf(stderr,
                     "[naive] active=%-6ld accepted=%-8ld (+%ld/s) rejected=%ld\n",
                     g_active.load(std::memory_order_relaxed),
                     acc,
                     acc - last_accepted,
                     g_rejected.load(std::memory_order_relaxed));
        last_accepted = acc;
    }
}

int main(int argc, char** argv) {
    int port = (argc > 1) ? std::atoi(argv[1]) : 9000;

    // If we write to a socket the peer already closed, the kernel raises
    // SIGPIPE, whose default action is to KILL the process. Servers must
    // always ignore it and handle the EPIPE error from send() instead.
    ::signal(SIGPIPE, SIG_IGN);

    int listen_fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) { std::perror("socket"); return 1; }

    // Lets you restart the server immediately instead of waiting out
    // TIME_WAIT on the listening address.
    int yes = 1;
    ::setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));

    sockaddr_in addr{};
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port        = htons(static_cast<uint16_t>(port));

    if (::bind(listen_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        std::perror("bind");
        return 1;
    }

    // Backlog = how many completed-handshake connections the kernel will
    // queue before we accept() them. Capped by net.core.somaxconn.
    if (::listen(listen_fd, 4096) < 0) { std::perror("listen"); return 1; }

    std::fprintf(stderr, "[naive] thread-per-connection server on port %d\n", port);
    std::thread(stats_loop).detach();

    while (true) {
        sockaddr_in cli{};
        socklen_t len = sizeof(cli);
        int fd = ::accept(listen_fd, reinterpret_cast<sockaddr*>(&cli), &len);

        if (fd < 0) {
            if (errno == EINTR) continue;
            g_rejected.fetch_add(1, std::memory_order_relaxed);
            if (errno == EMFILE || errno == ENFILE) {
                // Out of file descriptors. This is the wall you will hit.
                // Raise it with: ulimit -n 65535
                std::fprintf(stderr, "[naive] accept: out of fds (raise ulimit -n)\n");
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
                continue;
            }
            std::perror("accept");
            continue;
        }

        g_accepted.fetch_add(1, std::memory_order_relaxed);

        // THE naive part: spawn a whole OS thread and abandon it.
        try {
            std::thread(handle_client, fd).detach();
        } catch (const std::exception& e) {
            // pthread_create failed -- typically hit the thread limit.
            std::fprintf(stderr, "[naive] thread spawn failed: %s\n", e.what());
            ::close(fd);
        }
    }
}