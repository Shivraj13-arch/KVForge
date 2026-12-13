#include "store.hpp"
#include <chrono>
#include <iostream>
#include <stdexcept>
#include <thread>
#include <vector>
#define CHECK(x) do { if(!(x)) throw std::runtime_error("failed: " #x); } while(false)
int main(){try{
    kv::Store s(2,"",false);
    s.set("a","1");s.set("b","2");CHECK(s.get("a")=="1");s.set("c","3");CHECK(!s.get("b"));CHECK(s.stats().evictions==1);
    CHECK(s.pttl("a")==-1);CHECK(s.del("a"));CHECK(!s.del("a"));CHECK(s.pttl("a")==-2);
    s.set("ttl","old",20);s.set("ttl","new");std::this_thread::sleep_for(std::chrono::milliseconds(35));CHECK(s.get("ttl")=="new");
    s.set("ttl","new",20);std::this_thread::sleep_for(std::chrono::milliseconds(35));CHECK(!s.get("ttl"));CHECK(s.stats().expirations==1);
    kv::Store concurrent(2000,"",false);std::vector<std::thread> ts;
    for(int i=0;i<8;i++)ts.emplace_back([&,i]{for(int j=0;j<200;j++){auto k=std::to_string(i)+":"+std::to_string(j);concurrent.set(k,"v");CHECK(concurrent.get(k)=="v");}});
    for(auto& t:ts)t.join();CHECK(concurrent.stats().keys==1600);CHECK(concurrent.stats().writes==1600);
    std::cout<<"Store tests passed: LRU, TTL, overwrite, delete, counters, concurrent access\n";
}catch(const std::exception& e){std::cerr<<e.what()<<'\n';return 1;}}
