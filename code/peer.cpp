// Peer: serves chunks and downloads missing ones in parallel. Run inside its own directory.
#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <mutex>
#include <set>
#include <thread>
#include "common.hpp"

namespace fs = std::filesystem;
using Clock = std::chrono::steady_clock;
constexpr int WORKERS = 8;

struct Owner { int id; std::string ip; int port; };
struct Job { std::string name, hash; std::size_t index, size; std::vector<Owner> owners; };
struct Local { std::set<std::size_t> have; bool complete = false; };

static const fs::path SHARED = "Shared";
static std::mutex lock_;  // guards local files
static std::map<std::string, Local> local;
static std::atomic<bool> stopping{false};
static std::atomic<int> uploads{0};
static std::string tracker_host;
static int tracker_port, my_id;

static fs::path path_of(const std::string& name) {
    return SHARED / (local[name].complete ? name : "." + name + ".part");
}

static Message rpc(const std::string& host, int port, const Message& request) {
    Socket s = connect_to(host, port);
    send_message(s, request);
    Message reply = recv_message(s);
    if (reply.empty() || reply[0] == "error")
        throw std::runtime_error(reply.size() > 1 ? reply[1] : "request failed");
    return reply;
}
static Message tracker(Message request) { return rpc(tracker_host, tracker_port, request); }

static std::string read_chunk(const fs::path& p, std::size_t index) {
    std::ifstream in(p, std::ios::binary);
    if (!in) throw std::runtime_error("cannot read " + p.string());
    in.seekg(index * CHUNK_SIZE);
    std::string data(CHUNK_SIZE, '\0');
    in.read(&data[0], CHUNK_SIZE);
    data.resize(in.gcount());
    return data;
}

static void serve(Socket conn) {
    conn.timeout(5);
    try {
        Message m = recv_message(conn);
        Reader r{m};
        if (r.str() != "chunk") return;
        std::string name = r.str(), data;
        std::size_t index = r.num();
        {
            std::lock_guard<std::mutex> guard(lock_);
            auto f = local.find(name);
            if (f == local.end() || !f->second.have.count(index)) return;
            data = read_chunk(path_of(name), index);
        }
        send_message(conn, {"ok", data});
    } catch (const std::exception&) {}
}

// Tries each owner until one sends data matching the expected hash.
static void download(const Job& job) {
    std::size_t n = job.owners.size();
    for (std::size_t k = 0; k < n; ++k) {
        const Owner& o = job.owners[(k + job.index + my_id) % n];  // spread the load
        if (o.id == my_id) continue;
        try {
            Message reply = rpc(o.ip, o.port, {"chunk", job.name, std::to_string(job.index)});
            if (reply.size() != 2 || reply[1].size() != job.size || sha256(reply[1]) != job.hash)
                continue;
            {
                std::lock_guard<std::mutex> guard(lock_);
                fs::path p = path_of(job.name);
                if (!fs::exists(p)) std::ofstream(p, std::ios::binary);
                std::fstream out(p, std::ios::binary | std::ios::in | std::ios::out);
                out.seekp(job.index * CHUNK_SIZE);
                out.write(reply[1].data(), reply[1].size());
                out.close();
                if (!out) throw std::runtime_error("write failed: " + p.string());
                local[job.name].have.insert(job.index);
            }
            tracker({"acquired", std::to_string(my_id), job.name, std::to_string(job.index)});
            return;
        } catch (const std::exception&) {}
    }
}

// Reads a snapshot, downloads what is missing (rarest first) and finishes complete files.
static std::vector<std::string> sync_files() {
    Message m = tracker({"snapshot", std::to_string(my_id)});
    Reader r{m, 1};
    std::vector<std::string> names;
    std::map<std::string, std::size_t> counts;
    std::vector<Job> jobs;
    for (long long f = r.num(); f > 0; --f) {
        std::string name = r.str();
        if (!safe_name(name)) throw std::runtime_error("unsafe file name from tracker");
        std::size_t size = r.num(), count = r.num();
        names.push_back(name);
        counts[name] = count;
        std::lock_guard<std::mutex> guard(lock_);
        Local& file = local[name];
        for (std::size_t i = 0; i < count; ++i) {
            Job job{name, r.str(), i, std::min(CHUNK_SIZE, size - i * CHUNK_SIZE), {}};
            for (long long o = r.num(); o > 0; --o) {
                int id = static_cast<int>(r.num());
                std::string ip = r.str();
                job.owners.push_back({id, ip, static_cast<int>(r.num())});
            }
            if (!file.have.count(i)) jobs.push_back(std::move(job));
        }
    }
    std::stable_sort(jobs.begin(), jobs.end(),
                     [](const Job& a, const Job& b) { return a.owners.size() < b.owners.size(); });
    std::atomic<std::size_t> next{0};
    std::vector<std::thread> workers;
    for (std::size_t w = 0; w < std::min<std::size_t>(WORKERS, jobs.size()); ++w)
        workers.emplace_back([&] {
            for (std::size_t i; (i = next++) < jobs.size();) download(jobs[i]);
        });
    for (auto& t : workers) t.join();

    std::lock_guard<std::mutex> guard(lock_);
    for (auto it = local.begin(); it != local.end();) {
        auto& [name, file] = *it;
        if (!counts.count(name) && !file.complete) {  // source vanished: drop the partial
            fs::remove(path_of(name));
            it = local.erase(it);
            continue;
        }
        if (!file.complete && file.have.size() == counts[name]) {
            if (counts[name] == 0) std::ofstream(path_of(name), std::ios::binary);
            fs::rename(path_of(name), SHARED / name);
            file.complete = true;
        }
        ++it;
    }
    return names;
}

static Message offer(int port) {
    Message m{"register", std::to_string(port), ""};
    std::size_t count = 0;
    fs::create_directories(SHARED);
    for (const auto& e : fs::directory_iterator(SHARED)) {
        std::string name = e.path().filename().string();
        if (!e.is_regular_file() || !safe_name(name)) continue;
        std::size_t size = e.file_size(), chunks = (size + CHUNK_SIZE - 1) / CHUNK_SIZE;
        m.insert(m.end(), {name, std::to_string(size), std::to_string(chunks)});
        Local& file = local[name];
        file.complete = true;
        for (std::size_t i = 0; i < chunks; ++i) {
            m.push_back(sha256(read_chunk(e.path(), i)));
            file.have.insert(i);
        }
        ++count;
    }
    m[2] = std::to_string(count);
    return m;
}

int main(int argc, char** argv) {
    if (argc != 4) {
        std::cerr << "usage: peer <TRACKER IP> <TRACKER PORT> <MIN ALIVE TIME>\n";
        return 2;
    }
    try {
        net_init();
        auto start = Clock::now();
        tracker_host = argv[1];
        tracker_port = std::stoi(argv[2]);
        double alive = std::stod(argv[3]);
        if (!(alive >= 0)) throw std::runtime_error("MIN ALIVE TIME must be nonnegative");

        int port = 0;
        Socket server = listen_any(port);
        my_id = std::stoi(tracker(offer(port)).at(1));

        std::thread uploader([&] {
            while (!stopping) {
                fd_set set;
                FD_ZERO(&set);
                FD_SET(server.get(), &set);
                timeval wait{0, 200000};
                if (select(static_cast<int>(server.get()) + 1, &set, nullptr, nullptr, &wait) <= 0) continue;
                socket_t c = accept(server.get(), nullptr, nullptr);
                if (c == INVALID_SOCKET) continue;
                ++uploads;
                std::thread([conn = Socket(c)]() mutable { serve(std::move(conn)); --uploads; }).detach();
            }
        });
        std::thread heartbeat([] {  // tells the tracker we are still alive
            for (int tick = 0; !stopping; ++tick) {
                if (tick % 20 == 0)
                    try { tracker({"ping", std::to_string(my_id)}); } catch (const std::exception&) {}
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
            }
        });
        auto shutdown = [&] {
            stopping = true;
            uploader.join();
            heartbeat.join();
            while (uploads) std::this_thread::sleep_for(std::chrono::milliseconds(20));
        };

        try {
            std::set<std::string> known;
            for (auto& [name, f] : local) known.insert(name);
            auto last_new = Clock::now();
            for (;;) {
                std::vector<std::string> names = sync_files();
                for (auto& n : names)
                    if (known.insert(n).second) last_new = Clock::now();
                std::chrono::duration<double> up = Clock::now() - start, quiet = Clock::now() - last_new;
                if (up.count() >= alive && quiet.count() >= alive &&
                    tracker({"goodbye", std::to_string(my_id)}).at(0) == "ok") {
                    std::cout << "PEER " << my_id << " SHUTDOWN: HAS " << names.size() << '\n';
                    for (auto& n : names) std::cout << my_id << "    " << n << '\n';
                    std::cout.flush();
                    break;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(300));
            }
        } catch (...) {
            shutdown();
            throw;
        }
        shutdown();
    } catch (const std::exception& e) {
        std::cerr << "peer: " << e.what() << std::endl;
        return 1;
    }
}
