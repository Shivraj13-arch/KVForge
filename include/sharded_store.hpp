#pragma once
#include "store.hpp"
#include <functional>
#include <memory>
#include <stdexcept>
#include <vector>

namespace kv {
// Each shard owns its own hash map, mutex, LRU and expiry index.
// Multi-shard mode is intentionally volatile; the original WAL remains compatible.
class ShardedStore {
    std::vector<std::unique_ptr<Store>> shards_;
    Store& shard(const std::string& key) {
        return *shards_[shards_.size() == 1 ? 0 : std::hash<std::string>{}(key) % shards_.size()];
    }
public:
    ShardedStore(size_t capacity, const std::string& wal, bool sync, size_t count) {
        if (!count || count > capacity) throw std::invalid_argument("shards must be between 1 and max-keys");
        if (count > 1 && !wal.empty()) throw std::invalid_argument("multiple shards require --volatile; use --shards 1 for WAL");
        shards_.reserve(count);
        for (size_t i=0; i<count; ++i)
            shards_.push_back(std::make_unique<Store>(capacity/count + (i<capacity%count), wal, sync));
    }
    void set(const std::string& key, const std::string& value, int64_t ttl=0) { shard(key).set(key,value,ttl); }
    std::optional<std::string> get(const std::string& key) { return shard(key).get(key); }
    bool del(const std::string& key) { return shard(key).del(key); }
    int64_t pttl(const std::string& key) { return shard(key).pttl(key); }
    std::pair<uint64_t,uint64_t> compact() {
        if(shards_.size()!=1) throw std::invalid_argument("COMPACT requires single-shard WAL mode");
        return shards_[0]->compact();
    }
    void expire() { for(auto& s:shards_) s->expire(); }
    // Aggregate is not a globally atomic snapshot while clients mutate shards.
    Stats stats() {
        Stats total{0,0,0,0,0,0,true};
        for(auto& s:shards_) {
            auto v=s->stats();
            total.keys+=v.keys; total.hits+=v.hits; total.misses+=v.misses;
            total.evictions+=v.evictions; total.expirations+=v.expirations;
            total.writes+=v.writes; total.wal_healthy=total.wal_healthy&&v.wal_healthy;
        }
        return total;
    }
};
}
