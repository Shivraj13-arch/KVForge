#include "store.hpp"
#include <chrono>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <cstdio>
#include <cstdlib>
#include <unistd.h>
#include <sstream>
#include <stdexcept>
#include <vector>
#include <limits>
#include <charconv>

namespace {
std::string hex(const std::string& s) {
    static const char* digits="0123456789abcdef";
    std::string out; out.reserve(s.size()*2);
    for (unsigned char c:s) { out+=digits[c>>4]; out+=digits[c&15]; }
    return out.empty()?"-":out;
}
std::string unhex(const std::string& s) {
    if(s=="-") return "";
    if(s.empty() || s.size()%2) throw std::runtime_error("invalid WAL hex");
    auto nib=[](char c)->int { if(c>='0'&&c<='9') return c-'0'; if(c>='a'&&c<='f') return c-'a'+10; throw std::runtime_error("invalid WAL hex"); };
    std::string out; for(size_t i=0;i<s.size();i+=2) out+=static_cast<char>(nib(s[i])*16+nib(s[i+1])); return out;
}
// Detect accidental WAL corruption; not a cryptographic checksum.
uint32_t checksum(const std::string& s) { uint32_t h=2166136261u; for(unsigned char c:s){h^=c; h*=16777619u;} return h; }
std::runtime_error ioerror(const char* op){return std::runtime_error(std::string(op)+": "+std::strerror(errno));}
}
void same_file(int fd, const std::string& path) {
    struct stat a{}, b{};
    if(fstat(fd,&a)<0 || lstat(path.c_str(),&b)<0) throw ioerror("stat WAL");
    if(!S_ISREG(a.st_mode) || a.st_dev!=b.st_dev || a.st_ino!=b.st_ino)
        throw std::runtime_error("WAL path changed or is not a regular file");
}
namespace kv {
int64_t Store::now(){return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();}
Store::Store(size_t capacity,const std::string& path,bool sync):capacity_(capacity),sync_(sync),wal_path_(path){
    if(!capacity) throw std::invalid_argument("capacity must be positive");
    if(!path.empty()) {
        fd_=::open(path.c_str(),O_CREAT|O_RDWR|O_APPEND,0600);
        if(fd_<0) throw ioerror("open WAL");
        try { if(flock(fd_,LOCK_EX|LOCK_NB)<0) throw ioerror("lock WAL"); same_file(fd_,wal_path_); recover(); }
        catch(...) {::close(fd_);fd_=-1;throw;}
    }
}
Store::~Store(){if(fd_>=0)::close(fd_);}
void Store::remove(const std::string& key){
    auto it=entries_.find(key);if(it==entries_.end())return;
    if(it->second.expiry)expiry_.erase({it->second.expiry,it->first});
    lru_.erase(it->second.lru);entries_.erase(it);
}
void Store::insert(const std::string& key,const std::string& value,int64_t expiry){
    remove(key);lru_.push_front(key);entries_.emplace(key,Entry{value,expiry,lru_.begin()});
    if(expiry)expiry_.emplace(expiry,key);
}
void Store::purge(int64_t time){
    while(!expiry_.empty()&&expiry_.begin()->first<=time){auto key=expiry_.begin()->second;remove(key);++expirations_;}
}
void Store::append(const std::string& record){
    if(!healthy_)throw std::runtime_error("WAL unhealthy; restart required");
    if(fd_<0)return;
    std::string line=std::to_string(checksum(record))+" "+record+"\n";
    size_t pos=0;
    while(pos<line.size()){
        ssize_t n=::write(fd_,line.data()+pos,line.size()-pos);
        if(n<0&&errno==EINTR)continue;
        if(n<=0){healthy_=false;throw ioerror("write WAL");}pos+=static_cast<size_t>(n);
    }
    if(sync_&&::fsync(fd_)<0){healthy_=false;throw ioerror("sync WAL");}
}
// Stop-the-world compaction: write a complete replacement in the same directory.
std::pair<uint64_t,uint64_t> Store::compact(){
    std::lock_guard<std::mutex> g(mu_);
    if(fd_<0) throw std::invalid_argument("COMPACT requires WAL mode");
    if(!healthy_) throw std::runtime_error("WAL unhealthy; restart required");
    same_file(fd_,wal_path_);
    purge(now());
    struct stat before{};
    if(fstat(fd_,&before)<0) throw ioerror("stat WAL");
    const auto slash=wal_path_.find_last_of('/');
    const std::string parent=slash==std::string::npos?".":(slash==0?"/":wal_path_.substr(0,slash));
    int dir=::open(parent.c_str(),O_RDONLY|O_DIRECTORY);
    if(dir<0) throw ioerror("open WAL directory");
    std::string pattern=wal_path_+".compact.XXXXXX";
    std::vector<char> temp(pattern.begin(),pattern.end());temp.push_back(0);
    int out=mkstemp(temp.data());
    if(out<0){auto err=ioerror("create compact WAL");::close(dir);throw err;}
    bool installed=false;
    uint64_t bytes=0;
    try {
        if(flock(out,LOCK_EX|LOCK_NB)<0) throw ioerror("lock compact WAL");
        int flags=fcntl(out,F_GETFL);
        if(flags<0 || fcntl(out,F_SETFL,flags|O_APPEND)<0) throw ioerror("set append mode");
        // Oldest to newest preserves the current LRU order at snapshot time.
        for(auto it=lru_.rbegin();it!=lru_.rend();++it){
            const auto& e=entries_.at(*it);
            std::string record="S "+hex(*it)+" "+hex(e.value)+" "+std::to_string(e.expiry)+" -";
            std::string line=std::to_string(checksum(record))+" "+record+"\n";
            size_t pos=0;
            while(pos<line.size()){
                auto n=::write(out,line.data()+pos,line.size()-pos);
                if(n<0&&errno==EINTR)continue;
                if(n<=0)throw ioerror("write compact WAL");
                pos+=static_cast<size_t>(n);
            }
            bytes+=line.size();
        }
        // Always sync the replacement before publishing it, even in buffered mode.
        if(::fsync(out)<0)throw ioerror("sync compact WAL");
        same_file(fd_,wal_path_);
        if(::rename(temp.data(),wal_path_.c_str())<0)throw ioerror("replace WAL");
        installed=true;
        // New inode is already locked; never keep appending to the replaced inode.
        int old=fd_;fd_=out;out=-1;::close(old);
        if(::fsync(dir)<0){healthy_=false;throw ioerror("sync WAL directory");}
    }catch(...){
        if(out>=0)::close(out);
        if(!installed)::unlink(temp.data());
        ::close(dir);throw;
    }
    ::close(dir);
    return {static_cast<uint64_t>(before.st_size),bytes};
}
void Store::recover(){
    if(lseek(fd_,0,SEEK_SET)<0)throw ioerror("seek WAL");
    std::string pending;char buf[8192];off_t good=0;const auto cutoff=now();
    while(true){
        ssize_t n=::read(fd_,buf,sizeof(buf));if(n<0&&errno==EINTR)continue;if(n<0)throw ioerror("read WAL");if(!n)break;
        pending.append(buf,static_cast<size_t>(n));size_t start=0,end;
        while((end=pending.find('\n',start))!=std::string::npos){
            auto line=pending.substr(start,end-start);auto split=line.find(' ');
            if(split==std::string::npos)throw std::runtime_error("corrupt WAL record");
            auto record=line.substr(split+1);if(line.substr(0,split)!=std::to_string(checksum(record)))throw std::runtime_error("WAL checksum mismatch");
            std::istringstream in(record);std::string op,k,v,victim,extra;int64_t e=0;
            if(!(in>>op>>k))throw std::runtime_error("invalid WAL record");
            if(op=="S"){
                if(!(in>>v>>e>>victim)||e<0||(in>>extra))throw std::runtime_error("invalid WAL SET");
                if(victim!="-")remove(unhex(victim));
                // Apply recorded eviction even if the new value has expired.
                auto key=unhex(k);auto value=unhex(v);
                if(e&&e<=cutoff)remove(key);else insert(key,value,e);
            }else if(op=="D") {if(in>>extra)throw std::runtime_error("invalid WAL DEL");remove(unhex(k));}
            else throw std::runtime_error("unknown WAL opcode");
            good+=static_cast<off_t>(end-start+1);start=end+1;
        }
        pending.erase(0,start);
        if(pending.size()>100000)throw std::runtime_error("oversized WAL record");
    }
    if(!pending.empty()){if(ftruncate(fd_,good)<0)throw ioerror("truncate torn WAL tail");if(sync_&&fsync(fd_)<0)throw ioerror("sync truncated WAL");}
    purge(now());if(entries_.size()>capacity_)throw std::runtime_error("WAL exceeds configured max keys");
}
void Store::set(const std::string& key,const std::string& value,int64_t ttl_ms){
    if(key.empty()||key.size()>256||value.size()>16384||ttl_ms<0||ttl_ms>31536000000LL)throw std::invalid_argument("invalid key, value or TTL");
    std::lock_guard<std::mutex> g(mu_);auto t=now();purge(t);
    std::string victim;if(!entries_.count(key)&&entries_.size()>=capacity_)victim=lru_.back();
    int64_t expiry=ttl_ms?t+ttl_ms:0;
    // Log the SET and its eviction in one record before changing memory.
    append("S "+hex(key)+" "+hex(value)+" "+std::to_string(expiry)+" "+hex(victim));
    if(!victim.empty()){remove(victim);++evictions_;}
    insert(key,value,expiry);++writes_;
}
std::optional<std::string> Store::get(const std::string& key){
    std::lock_guard<std::mutex> g(mu_);purge(now());auto it=entries_.find(key);
    if(it==entries_.end()){++misses_;return std::nullopt;}
    ++hits_;lru_.splice(lru_.begin(),lru_,it->second.lru);return it->second.value;
}
bool Store::del(const std::string& key){
    std::lock_guard<std::mutex> g(mu_);purge(now());if(!entries_.count(key))return false;
    append("D "+hex(key));remove(key);++writes_;return true;
}
int64_t Store::pttl(const std::string& key){
    std::lock_guard<std::mutex> g(mu_);auto t=now();purge(t);auto it=entries_.find(key);
    if(it==entries_.end())return -2;
    return it->second.expiry?it->second.expiry-t:-1;
}
Stats Store::stats(){std::lock_guard<std::mutex> g(mu_);purge(now());return {entries_.size(),hits_,misses_,evictions_,expirations_,writes_,healthy_};}
void Store::expire(){std::lock_guard<std::mutex> g(mu_);purge(now());}
}
