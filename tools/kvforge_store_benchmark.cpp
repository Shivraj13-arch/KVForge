// Direct in-process KVForge V2 benchmark: no TCP, Python, or WAL.
#include "sharded_store.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <iomanip>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

struct Result { double rate; unsigned long long errors; };
Result run(size_t shards, size_t threads, size_t operations) {
    kv::ShardedStore store(10000, "", false, shards);
    std::vector<std::vector<std::string>> keys(threads);
    for (size_t t=0;t<threads;++t) for(size_t k=0;k<32;++k) {
        keys[t].push_back("bench:"+std::to_string(t)+":"+std::to_string(k));
        store.set(keys[t].back(), "value");
    }
    std::atomic<size_t> ready{0}; std::atomic<bool> go{false};
    std::vector<std::thread> workers; std::vector<unsigned long long> errors(threads,0);
    const std::string value="value";
    for(size_t t=0;t<threads;++t) workers.emplace_back([&,t]{
        ready.fetch_add(1); while(!go.load(std::memory_order_acquire)) std::this_thread::yield();
        for(size_t i=0;i<operations;++i) {
            const auto& key=keys[t][(i/2)%32];
            if(i%2==0) store.set(key,value);
            else { auto v=store.get(key); if(!v||*v!=value) ++errors[t]; }
        }
    });
    while(ready.load()!=threads) std::this_thread::yield();
    auto begin=std::chrono::steady_clock::now(); go.store(true,std::memory_order_release);
    for(auto& worker:workers) worker.join();
    auto elapsed=std::chrono::duration<double>(std::chrono::steady_clock::now()-begin).count();
    unsigned long long n=0; for(auto e:errors)n+=e;
    return {static_cast<double>(threads*operations-n)/elapsed,n};
}
int main(int argc,char** argv){
    size_t operations=argc>1?std::stoull(argv[1]):100000;
    if(!operations||operations%2||operations>10000000){std::cerr<<"Use an even operation count between 2 and 10000000\n";return 2;}
    constexpr size_t threads=8; std::vector<double> a,b; unsigned long long errors=0;
    std::cout<<std::fixed<<std::setprecision(2);
    for(int r=0;r<3;++r) for(int j=0;j<2;++j){
        size_t shards=(r+j)%2?16:1; auto v=run(shards,threads,operations); errors+=v.errors;
        (shards==1?a:b).push_back(v.rate);
        std::cout<<"run="<<r+1<<" shards="<<shards<<" threads="<<threads<<" ops="<<threads*operations<<" ops/sec="<<v.rate<<" errors="<<v.errors<<std::endl;
    }
    std::sort(a.begin(),a.end());std::sort(b.begin(),b.end());
    std::cout<<"median_1_shard="<<a[1]<<"\nmedian_16_shards="<<b[1]<<"\nspeedup="<<b[1]/a[1]<<"x\ntotal_errors="<<errors<<'\n';
    return errors?1:0;
}
