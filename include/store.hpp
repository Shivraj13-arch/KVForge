#pragma once
#include <cstdint>
#include <list>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>

namespace kv {
struct Stats { size_t keys; uint64_t hits, misses, evictions, expirations, writes; bool wal_healthy; };
class Store {
public:
    // Empty WAL path selects volatile mode. sync=true fsyncs each mutation.
    Store(size_t capacity, const std::string& wal_path, bool sync);
    ~Store();
    Store(const Store&) = delete;
    Store& operator=(const Store&) = delete;
    void set(const std::string& key, const std::string& value, int64_t ttl_ms = 0);
    std::optional<std::string> get(const std::string& key);
    bool del(const std::string& key);
    int64_t pttl(const std::string& key);
    Stats stats();
    void expire();
    std::pair<uint64_t,uint64_t> compact();
private:
    struct Entry { std::string value; int64_t expiry; std::list<std::string>::iterator lru; };
    size_t capacity_;
    bool sync_, healthy_ = true;
    int fd_ = -1;
    std::string wal_path_;
    std::mutex mu_;
    std::unordered_map<std::string, Entry> entries_;
    std::list<std::string> lru_; // front = most recently used
    std::set<std::pair<int64_t, std::string>> expiry_;
    uint64_t hits_=0, misses_=0, evictions_=0, expirations_=0, writes_=0;
    static int64_t now();
    void remove(const std::string& key);
    void insert(const std::string& key, const std::string& value, int64_t expiry);
    void purge(int64_t time);
    void append(const std::string& record);
    void recover();
};
}
