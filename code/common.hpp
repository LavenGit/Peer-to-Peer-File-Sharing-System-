// Shared networking, message framing and SHA-256 (Linux and Windows).
#pragma once
#include <array>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <stdexcept>
#include <string>
#include <vector>
#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
using socket_t = SOCKET;
#else
#include <arpa/inet.h>
#include <csignal>
#include <netdb.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>
using socket_t = int;
constexpr socket_t INVALID_SOCKET = -1;
inline int closesocket(socket_t s) { return close(s); }
#endif

constexpr std::size_t CHUNK_SIZE = 512;
constexpr std::uint32_t MAX_MESSAGE = 64u << 20;
using Message = std::vector<std::string>;  // a list of binary-safe fields

inline void net_init() {
#ifdef _WIN32
    WSADATA d;
    if (WSAStartup(MAKEWORD(2, 2), &d)) throw std::runtime_error("WSAStartup failed");
#else
    std::signal(SIGPIPE, SIG_IGN);
#endif
}

class Socket {
public:
    explicit Socket(socket_t s = INVALID_SOCKET) : s_(s) {}
    Socket(Socket&& o) noexcept : s_(o.s_) { o.s_ = INVALID_SOCKET; }
    Socket(const Socket&) = delete;
    ~Socket() { if (s_ != INVALID_SOCKET) closesocket(s_); }
    socket_t get() const { return s_; }
    void timeout(int seconds) {
#ifdef _WIN32
        DWORD t = seconds * 1000;
#else
        timeval t{seconds, 0};
#endif
        setsockopt(s_, SOL_SOCKET, SO_RCVTIMEO, reinterpret_cast<const char*>(&t), sizeof t);
        setsockopt(s_, SOL_SOCKET, SO_SNDTIMEO, reinterpret_cast<const char*>(&t), sizeof t);
    }
private:
    socket_t s_;
};

// Listens on any free port and reports which one was chosen.
inline Socket listen_any(int& port) {
    Socket s(socket(AF_INET, SOCK_STREAM, 0));
    sockaddr_in a{};
    a.sin_family = AF_INET;
    socklen_t len = sizeof a;
    if (s.get() == INVALID_SOCKET || bind(s.get(), reinterpret_cast<sockaddr*>(&a), len) ||
        listen(s.get(), 64) || getsockname(s.get(), reinterpret_cast<sockaddr*>(&a), &len))
        throw std::runtime_error("cannot listen");
    port = ntohs(a.sin_port);
    return s;
}

inline Socket connect_to(const std::string& host, int port) {
    addrinfo hints{}, *res = nullptr;
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    if (getaddrinfo(host.c_str(), std::to_string(port).c_str(), &hints, &res))
        throw std::runtime_error("cannot resolve " + host);
    Socket s(socket(res->ai_family, res->ai_socktype, res->ai_protocol));
    s.timeout(5);
    bool ok = s.get() != INVALID_SOCKET &&
              connect(s.get(), res->ai_addr, static_cast<int>(res->ai_addrlen)) == 0;
    freeaddrinfo(res);
    if (!ok) throw std::runtime_error("cannot connect to " + host);
    return s;
}

inline void send_all(const Socket& s, const char* p, std::size_t n) {
    while (n) {
        auto k = send(s.get(), p, static_cast<int>(n), 0);
        if (k <= 0) throw std::runtime_error("send failed");
        p += k;
        n -= k;
    }
}

inline std::string recv_exact(const Socket& s, std::size_t n) {
    std::string out(n, '\0');
    for (std::size_t got = 0; got < n;) {
        auto k = recv(s.get(), &out[got], static_cast<int>(n - got), 0);
        if (k <= 0) throw std::runtime_error("connection closed");
        got += k;
    }
    return out;
}

inline void put_u32(std::string& out, std::size_t v) {
    std::uint32_t n = htonl(static_cast<std::uint32_t>(v));
    out.append(reinterpret_cast<char*>(&n), 4);
}
inline std::uint32_t get_u32(const char* p) {
    std::uint32_t n;
    std::memcpy(&n, p, 4);
    return ntohl(n);
}

// Frame: [body length][field length][field]...  (all lengths are 4-byte big-endian)
inline void send_message(const Socket& s, const Message& m) {
    std::string body;
    for (const auto& f : m) { put_u32(body, f.size()); body += f; }
    if (body.size() > MAX_MESSAGE) throw std::runtime_error("message too large");
    std::string frame;
    put_u32(frame, body.size());
    frame += body;
    send_all(s, frame.data(), frame.size());
}

inline Message recv_message(const Socket& s) {
    std::uint32_t size = get_u32(recv_exact(s, 4).data());
    if (size > MAX_MESSAGE) throw std::runtime_error("message too large");
    std::string body = recv_exact(s, size);
    Message m;
    for (std::size_t i = 0; i < body.size();) {
        if (body.size() - i < 4) throw std::runtime_error("bad frame");
        std::size_t len = get_u32(&body[i]);
        i += 4;
        if (len > body.size() - i) throw std::runtime_error("bad frame");
        m.push_back(body.substr(i, len));
        i += len;
    }
    return m;
}

// Sequential field reader that rejects truncated messages and bad numbers.
struct Reader {
    const Message& m;
    std::size_t i = 0;
    const std::string& str() {
        if (i >= m.size()) throw std::runtime_error("missing field");
        return m[i++];
    }
    long long num() {
        long long v = std::stoll(str());
        if (v < 0) throw std::runtime_error("negative number");
        return v;
    }
};

inline bool safe_name(const std::string& n) {
    if (n.empty() || n[0] == '.') return false;
    for (unsigned char c : n)
        if (c < 32 || c == '/' || c == '\\' || c == ':') return false;
    return true;
}

inline std::string sha256(const std::string& in) {
    static const std::uint32_t K[64] = {
        0x428a2f98,0x71374491,0xb5c0fbcf,0xe9b5dba5,0x3956c25b,0x59f111f1,0x923f82a4,0xab1c5ed5,
        0xd807aa98,0x12835b01,0x243185be,0x550c7dc3,0x72be5d74,0x80deb1fe,0x9bdc06a7,0xc19bf174,
        0xe49b69c1,0xefbe4786,0x0fc19dc6,0x240ca1cc,0x2de92c6f,0x4a7484aa,0x5cb0a9dc,0x76f988da,
        0x983e5152,0xa831c66d,0xb00327c8,0xbf597fc7,0xc6e00bf3,0xd5a79147,0x06ca6351,0x14292967,
        0x27b70a85,0x2e1b2138,0x4d2c6dfc,0x53380d13,0x650a7354,0x766a0abb,0x81c2c92e,0x92722c85,
        0xa2bfe8a1,0xa81a664b,0xc24b8b70,0xc76c51a3,0xd192e819,0xd6990624,0xf40e3585,0x106aa070,
        0x19a4c116,0x1e376c08,0x2748774c,0x34b0bcb5,0x391c0cb3,0x4ed8aa4a,0x5b9cca4f,0x682e6ff3,
        0x748f82ee,0x78a5636f,0x84c87814,0x8cc70208,0x90befffa,0xa4506ceb,0xbef9a3f7,0xc67178f2};
    std::array<std::uint32_t, 8> h = {0x6a09e667,0xbb67ae85,0x3c6ef372,0xa54ff53a,
                                      0x510e527f,0x9b05688c,0x1f83d9ab,0x5be0cd19};
    auto rot = [](std::uint32_t x, int n) { return (x >> n) | (x << (32 - n)); };
    std::string d = in;
    d += '\x80';
    while (d.size() % 64 != 56) d += '\0';
    std::uint64_t bits = static_cast<std::uint64_t>(in.size()) * 8;
    for (int i = 7; i >= 0; --i) d += static_cast<char>(bits >> (i * 8));
    for (std::size_t off = 0; off < d.size(); off += 64) {
        std::uint32_t w[64];
        for (int i = 0; i < 16; ++i) w[i] = get_u32(&d[off + 4 * i]);
        for (int i = 16; i < 64; ++i)
            w[i] = w[i-16] + w[i-7] + (rot(w[i-15],7) ^ rot(w[i-15],18) ^ (w[i-15] >> 3))
                 + (rot(w[i-2],17) ^ rot(w[i-2],19) ^ (w[i-2] >> 10));
        auto v = h;
        for (int i = 0; i < 64; ++i) {
            auto [a, b, c, dd, e, f, g, hh] = v;
            std::uint32_t t1 = hh + (rot(e,6) ^ rot(e,11) ^ rot(e,25)) + ((e & f) ^ (~e & g)) + K[i] + w[i];
            std::uint32_t t2 = (rot(a,2) ^ rot(a,13) ^ rot(a,22)) + ((a & b) ^ (a & c) ^ (b & c));
            v = {t1 + t2, a, b, c, dd + t1, e, f, g};
        }
        for (int i = 0; i < 8; ++i) h[i] += v[i];
    }
    std::string out;
    for (auto x : h) put_u32(out, x);
    return out;  // 32 raw bytes
}
