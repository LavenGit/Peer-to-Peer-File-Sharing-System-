// Metadata-only tracker: file bytes never pass through it.
#include <chrono>
#include <fstream>
#include <iostream>
#include <map>
#include <mutex>
#include <set>
#include <thread>
#include "common.hpp"

using Clock = std::chrono::steady_clock;
using Chunk = std::pair<std::string, std::size_t>;
constexpr auto PEER_TIMEOUT = std::chrono::seconds(15);

struct File { long long size; std::vector<std::string> hashes; };
struct PeerInfo {
    std::string ip;
    int port;
    std::set<Chunk> owned;
    std::vector<std::string> initial;
    Clock::time_point seen;
};

static std::mutex lock_;
static std::map<std::string, File> files;
static std::map<int, PeerInfo> peers;
static int next_id = 0;

// Forget files that can no longer be completed because no living peer has some chunk.
static void prune_files() {
    for (auto it = files.begin(); it != files.end();) {
        bool available = true;
        for (std::size_t i = 0; i < it->second.hashes.size() && available; ++i) {
            available = false;
            for (auto& [id, p] : peers)
                if (p.owned.count({it->first, i})) { available = true; break; }
        }
        if (it->second.hashes.empty()) available = !peers.empty();
        if (available) { ++it; continue; }
        for (auto& [id, p] : peers)
            for (std::size_t i = 0; i < it->second.hashes.size(); ++i) p.owned.erase({it->first, i});
        it = files.erase(it);
    }
}

static void expire_dead() {
    bool removed = false;
    for (auto it = peers.begin(); it != peers.end();) {
        if (Clock::now() - it->second.seen > PEER_TIMEOUT) {
            std::cout << "PEER " << it->first << " TIMEOUT" << std::endl;
            it = peers.erase(it);
            removed = true;
        } else ++it;
    }
    if (removed) prune_files();
}

static Message register_peer(Reader& r, const std::string& ip) {
    long long port = r.num(), count = r.num();
    if (port < 1 || port > 65535) throw std::runtime_error("invalid port");
    std::map<std::string, File> offered;  // validate everything before changing state
    for (long long f = 0; f < count; ++f) {
        std::string name = r.str();
        File file{r.num(), {}};
        long long chunks = r.num();
        if (!safe_name(name) || chunks != (file.size + (long long)CHUNK_SIZE - 1) / (long long)CHUNK_SIZE)
            throw std::runtime_error("invalid file " + name);
        for (long long i = 0; i < chunks; ++i) file.hashes.push_back(r.str());
        auto old = files.find(name);
        if (old != files.end() && (old->second.size != file.size || old->second.hashes != file.hashes))
            throw std::runtime_error("a different file named " + name + " is already shared");
        offered[name] = std::move(file);
    }
    int id = next_id++;
    PeerInfo& p = peers[id];
    p.ip = ip;
    p.port = static_cast<int>(port);
    p.seen = Clock::now();
    std::cout << "PEER " << id << " CONNECT: OFFERS " << offered.size() << '\n';
    for (auto& [name, file] : offered) {
        std::cout << id << "    " << name << ' ' << file.hashes.size() << '\n';
        for (std::size_t i = 0; i < file.hashes.size(); ++i) p.owned.insert({name, i});
        p.initial.push_back(name);
        files.emplace(name, file);
    }
    std::cout.flush();
    return {"ok", std::to_string(id)};
}

static Message snapshot() {
    Message out{"ok", std::to_string(files.size())};
    for (auto& [name, file] : files) {
        out.insert(out.end(), {name, std::to_string(file.size), std::to_string(file.hashes.size())});
        for (std::size_t i = 0; i < file.hashes.size(); ++i) {
            Message owners;
            for (auto& [id, p] : peers)
                if (p.owned.count({name, i}))
                    owners.insert(owners.end(), {std::to_string(id), p.ip, std::to_string(p.port)});
            out.push_back(file.hashes[i]);
            out.push_back(std::to_string(owners.size() / 3));
            out.insert(out.end(), owners.begin(), owners.end());
        }
    }
    return out;
}

// Check and removal happen under one lock, so nothing can change in between.
static Message goodbye(int id) {
    PeerInfo& me = peers.at(id);
    for (auto& [name, file] : files)
        for (std::size_t i = 0; i < file.hashes.size(); ++i) {
            if (!me.owned.count({name, i})) return {"wait"};
        }
    for (auto& name : me.initial) {
        auto f = files.find(name);
        if (f == files.end()) continue;
        for (std::size_t i = 0; i < f->second.hashes.size(); ++i)
            for (auto& [other, p] : peers)
                if (!p.owned.count({name, i})) return {"wait"};
    }
    std::cout << "PEER " << id << " DISCONNECT: RECEIVED " << files.size() << '\n';
    for (auto& [name, file] : files) std::cout << id << "    " << name << '\n';
    std::cout.flush();
    peers.erase(id);
    prune_files();
    return {"ok"};
}

static Message dispatch(const Message& msg, const std::string& ip) {
    Reader r{msg};
    std::string action = r.str();
    std::lock_guard<std::mutex> guard(lock_);
    expire_dead();
    if (action == "register") return register_peer(r, ip);
    int id = static_cast<int>(r.num());
    if (!peers.count(id)) throw std::runtime_error("unknown peer");
    peers[id].seen = Clock::now();
    if (action == "ping") return {"ok"};
    if (action == "snapshot") return snapshot();
    if (action == "goodbye") return goodbye(id);
    if (action == "acquired") {
        std::string name = r.str();
        std::size_t index = r.num();
        auto f = files.find(name);
        if (f == files.end() || index >= f->second.hashes.size())
            throw std::runtime_error("invalid acquisition");
        if (peers[id].owned.insert({name, index}).second)
            std::cout << "PEER " << id << " ACQUIRED: CHUNK " << index << '/'
                      << f->second.hashes.size() << ' ' << name << std::endl;
        return {"ok"};
    }
    throw std::runtime_error("unknown action");
}

int main(int argc, char** argv) {
    try {
        net_init();
        int port = 0;
        Socket server = listen_any(port);
        {
            std::ofstream out(argc > 1 ? argv[1] : "port.txt");
            out << port << '\n';
            if (!out) throw std::runtime_error("cannot write port file");
        }
        for (;;) {
            sockaddr_in from{};
            socklen_t len = sizeof from;
            socket_t c = accept(server.get(), reinterpret_cast<sockaddr*>(&from), &len);
            if (c == INVALID_SOCKET) continue;
            char ip[INET_ADDRSTRLEN] = {};
            inet_ntop(AF_INET, &from.sin_addr, ip, sizeof ip);
            std::thread([conn = Socket(c), addr = std::string(ip)]() mutable {
                conn.timeout(15);
                try {
                    Message reply;
                    Message request = recv_message(conn);
                    try { reply = dispatch(request, addr); }
                    catch (const std::exception& e) { reply = {"error", e.what()}; }
                    send_message(conn, reply);
                } catch (const std::exception&) {}
            }).detach();
        }
    } catch (const std::exception& e) {
        std::cerr << "tracker: " << e.what() << std::endl;
        return 1;
    }
}
