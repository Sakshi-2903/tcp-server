// bench_client.cpp  (v2)
//
// Closed-loop load generator for the echo server.
//
// v2 changes -- all three fix measurement bugs found in the v1 naive run:
//   1. Connection setup is timed SEPARATELY and excluded from throughput.
//      (v1 counted connect time in elapsed, penalising high connection counts.)
//   2. A warmup window runs before measurement, so thread-spawn storms and
//      cold-cache effects do not pollute the steady-state histogram.
//   3. All threads sync at a barrier after connecting, so measurement starts
//      at the same instant everywhere.
//
// Also reports connection ESTABLISHMENT RATE, which is a first-class metric:
// it is where thread-per-connection pays for pthread_create and epoll does not.
//
// Run:  ./build/bench_client -c 2000 -t 4 -d 10 -w 3

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

using Clock = std::chrono::steady_clock;

struct Config {
    std::string host = "127.0.0.1";
    int  port       = 9000;
    int  conns      = 100;
    int  threads    = 4;
    int  duration_s = 10;
    int  warmup_s   = 3;
    int  payload    = 64;
};

struct ThreadResult {
    std::vector<double> latencies_us;
    long   requests   = 0;
    long   errors     = 0;
    int    connected  = 0;
    double connect_ms = 0.0;   // wall time this thread spent connecting
};

// Simple spin barrier -- std::barrier is C++20, we are on C++17.
struct Barrier {
    std::atomic<int> arrived{0};
    std::atomic<bool> go{false};
    int total;
    explicit Barrier(int n) : total(n) {}
    void wait() {
        if (arrived.fetch_add(1, std::memory_order_acq_rel) + 1 == total) {
            go.store(true, std::memory_order_release);
        }
        while (!go.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }
};

static bool recv_exact(int fd, char* buf, size_t want) {
    size_t got = 0;
    while (got < want) {
        ssize_t n = ::recv(fd, buf + got, want - got, 0);
        if (n == 0) return false;
        if (n < 0) { if (errno == EINTR) continue; return false; }
        got += static_cast<size_t>(n);
    }
    return true;
}

static bool send_exact(int fd, const char* buf, size_t want) {
    size_t sent = 0;
    while (sent < want) {
        ssize_t n = ::send(fd, buf + sent, want - sent, 0);
        if (n < 0) { if (errno == EINTR) continue; return false; }
        sent += static_cast<size_t>(n);
    }
    return true;
}

static int connect_one(const Config& cfg) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port   = htons(static_cast<uint16_t>(cfg.port));
    if (::inet_pton(AF_INET, cfg.host.c_str(), &addr.sin_addr) != 1) {
        ::close(fd); return -1;
    }
    if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        ::close(fd); return -1;
    }
    int yes = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes));
    return fd;
}

// One ping-pong on fd. Returns latency in us, or -1 on failure.
static double ping(int fd, const std::string& payload, std::vector<char>& reply) {
    auto t0 = Clock::now();
    if (!send_exact(fd, payload.data(), payload.size())) return -1.0;
    if (!recv_exact(fd, reply.data(), reply.size()))     return -1.0;
    auto t1 = Clock::now();
    return std::chrono::duration<double, std::micro>(t1 - t0).count();
}

static void worker(const Config& cfg, int my_conns, ThreadResult* out, Barrier* bar) {
    std::vector<int> fds;
    fds.reserve(static_cast<size_t>(my_conns));

    // ---- PHASE 1: connect (timed separately) ----------------------------
    auto c0 = Clock::now();
    for (int i = 0; i < my_conns; ++i) {
        int fd = connect_one(cfg);
        if (fd < 0) { out->errors++; continue; }
        fds.push_back(fd);
    }
    auto c1 = Clock::now();
    out->connect_ms = std::chrono::duration<double, std::milli>(c1 - c0).count();
    out->connected  = static_cast<int>(fds.size());

    std::string payload(static_cast<size_t>(cfg.payload), 'x');
    std::vector<char> reply(static_cast<size_t>(cfg.payload));

    // Everyone waits until all threads have finished connecting.
    bar->wait();

    if (fds.empty()) return;

    // ---- PHASE 2: warmup (NOT recorded) ---------------------------------
    auto warm_end = Clock::now() + std::chrono::seconds(cfg.warmup_s);
    while (Clock::now() < warm_end && !fds.empty()) {
        for (size_t i = 0; i < fds.size();) {
            if (Clock::now() >= warm_end) break;
            if (ping(fds[i], payload, reply) < 0) {
                ::close(fds[i]); fds[i] = fds.back(); fds.pop_back();
                out->errors++;
                continue;
            }
            ++i;
        }
    }

    // ---- PHASE 3: measure -----------------------------------------------
    out->latencies_us.reserve(400000);
    auto deadline = Clock::now() + std::chrono::seconds(cfg.duration_s);
    while (Clock::now() < deadline && !fds.empty()) {
        for (size_t i = 0; i < fds.size();) {
            if (Clock::now() >= deadline) break;
            double us = ping(fds[i], payload, reply);
            if (us < 0) {
                ::close(fds[i]); fds[i] = fds.back(); fds.pop_back();
                out->errors++;
                continue;
            }
            out->latencies_us.push_back(us);
            out->requests++;
            ++i;
        }
    }

    for (int fd : fds) ::close(fd);
}

static double percentile(const std::vector<double>& sorted, double p) {
    if (sorted.empty()) return 0.0;
    size_t idx = static_cast<size_t>(p / 100.0 * (sorted.size() - 1));
    return sorted[idx];
}

int main(int argc, char** argv) {
    ::signal(SIGPIPE, SIG_IGN);

    Config cfg;
    for (int i = 1; i < argc - 1; i += 2) {
        std::string k = argv[i], v = argv[i + 1];
        if      (k == "-h") cfg.host       = v;
        else if (k == "-p") cfg.port       = std::stoi(v);
        else if (k == "-c") cfg.conns      = std::stoi(v);
        else if (k == "-t") cfg.threads    = std::stoi(v);
        else if (k == "-d") cfg.duration_s = std::stoi(v);
        else if (k == "-w") cfg.warmup_s   = std::stoi(v);
        else if (k == "-s") cfg.payload    = std::stoi(v);
    }
    if (cfg.threads > cfg.conns) cfg.threads = cfg.conns;

    std::fprintf(stderr,
                 "%d conns / %d threads -> %s:%d | warmup %ds, measure %ds, %dB\n",
                 cfg.conns, cfg.threads, cfg.host.c_str(), cfg.port,
                 cfg.warmup_s, cfg.duration_s, cfg.payload);

    std::vector<ThreadResult> results(static_cast<size_t>(cfg.threads));
    std::vector<std::thread>  pool;
    Barrier bar(cfg.threads);

    int base = cfg.conns / cfg.threads;
    int rem  = cfg.conns % cfg.threads;

    auto t_start = Clock::now();
    for (int i = 0; i < cfg.threads; ++i) {
        int n = base + (i < rem ? 1 : 0);
        pool.emplace_back(worker, std::cref(cfg), n,
                          &results[static_cast<size_t>(i)], &bar);
    }
    for (auto& t : pool) t.join();
    double total_s = std::chrono::duration<double>(Clock::now() - t_start).count();

    std::vector<double> all;
    long requests = 0, errors = 0;
    int  connected = 0;
    double connect_ms_max = 0.0;
    for (auto& r : results) {
        all.insert(all.end(), r.latencies_us.begin(), r.latencies_us.end());
        requests  += r.requests;
        errors    += r.errors;
        connected += r.connected;
        connect_ms_max = std::max(connect_ms_max, r.connect_ms);
    }
    std::sort(all.begin(), all.end());

    // Throughput over the MEASUREMENT window only, not the whole run.
    double thr = requests / static_cast<double>(cfg.duration_s);
    double conn_rate = connect_ms_max > 0.0
                     ? connected / (connect_ms_max / 1000.0) : 0.0;

    std::printf("\n--- results ---------------------------------\n");
    std::printf("connections established : %d / %d\n", connected, cfg.conns);
    std::printf("connect phase           : %.1f ms  (%.0f conns/s)\n",
                connect_ms_max, conn_rate);
    std::printf("requests (measured)     : %ld\n", requests);
    std::printf("errors / drops          : %ld\n", errors);
    std::printf("measure window          : %d s   (total run %.1f s)\n",
                cfg.duration_s, total_s);
    std::printf("throughput              : %.0f req/s\n", thr);
    std::printf("latency p50             : %8.1f us\n", percentile(all, 50));
    std::printf("latency p95             : %8.1f us\n", percentile(all, 95));
    std::printf("latency p99             : %8.1f us\n", percentile(all, 99));
    std::printf("latency p999            : %8.1f us\n", percentile(all, 99.9));
    std::printf("latency max             : %8.1f us\n", all.empty() ? 0.0 : all.back());
    std::printf("---------------------------------------------\n");
    return 0;
}