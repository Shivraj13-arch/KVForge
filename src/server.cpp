#include "sharded_store.hpp"
#include <atomic>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstdint>
#include <deque>
#include <iostream>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

namespace {
volatile std::sig_atomic_t interrupted=0;
void signal_handler(int){interrupted=1;}
constexpr size_t MAX_LINE=17000;
struct Options { int port=6380,threads=8,backlog=128;size_t capacity=10000,shards=1;std::string wal="kvforge.wal";bool sync=true; };
int64_t number(const std::string& s,int64_t lo,int64_t hi){int64_t n=0;auto r=std::from_chars(s.data(),s.data()+s.size(),n);if(r.ec!=std::errc{}||r.ptr!=s.data()+s.size()||n<lo||n>hi)throw std::invalid_argument("invalid number");return n;}
Options options(int argc,char**argv){Options o;for(int i=1;i<argc;i++){
    std::string k=argv[i];if(k=="--help"){std::cout<<"kvforge [--port 6380] [--threads 8] [--max-keys 10000] [--queue 128] [--shards 1] [--wal kvforge.wal | --volatile] [--sync always|none]\n";std::exit(0);}
    if(k=="--volatile"){o.wal.clear();continue;}if(i+1==argc)throw std::invalid_argument("missing option value");std::string v=argv[++i];
    if(k=="--port")o.port=static_cast<int>(number(v,0,65535));else if(k=="--threads")o.threads=static_cast<int>(number(v,1,128));else if(k=="--queue")o.backlog=static_cast<int>(number(v,1,4096));else if(k=="--max-keys")o.capacity=static_cast<size_t>(number(v,1,1000000));else if(k=="--shards")o.shards=static_cast<size_t>(number(v,1,256));else if(k=="--wal")o.wal=v;else if(k=="--sync"){if(v!="always"&&v!="none")throw std::invalid_argument("invalid sync mode");o.sync=v=="always";}else throw std::invalid_argument("unknown option: "+k);
}return o;}
bool send_all(int fd,const std::string& s){size_t off=0;while(off<s.size()){auto n=send(fd,s.data()+off,s.size()-off,0);if(n<0&&errno==EINTR)continue;if(n<=0)return false;off+=static_cast<size_t>(n);}return true;}
std::string execute(kv::ShardedStore& store,const std::string& line,bool& quit){
    std::istringstream in(line);std::vector<std::string> a;std::string token;while(in>>token)a.push_back(token);
    if(a.empty())return "-ERR empty command\n";
    auto op=a[0];for(auto& c:op)if(c>='a'&&c<='z')c-=32;
    try{
        if(op=="PING"&&a.size()==1)return "+PONG\n";
        if(op=="QUIT"&&a.size()==1){quit=true;return "+BYE\n";}
        if(op=="SET"&&(a.size()==3||a.size()==5)){
            int64_t ttl=0;if(a.size()==5){if(a[3]!="PX")throw std::invalid_argument("expected PX");ttl=number(a[4],1,31536000000LL);}
            store.set(a[1],a[2],ttl);return "+OK\n";
        }
        if(op=="GET"&&a.size()==2){auto value=store.get(a[1]);return value?"+VALUE "+*value+"\n":"$NULL\n";}
        if(op=="DEL"&&a.size()==2)return store.del(a[1])?":1\n":":0\n";
        if(op=="PTTL"&&a.size()==2)return ":"+std::to_string(store.pttl(a[1]))+"\n";
        if(op=="COMPACT"&&a.size()==1){auto s=store.compact();return "+COMPACT before_bytes="+std::to_string(s.first)+" after_bytes="+std::to_string(s.second)+"\n";}
        if(op=="STATS"&&a.size()==1){auto s=store.stats();return "+STATS keys="+std::to_string(s.keys)+" hits="+std::to_string(s.hits)+" misses="+std::to_string(s.misses)+" evictions="+std::to_string(s.evictions)+" expirations="+std::to_string(s.expirations)+" writes="+std::to_string(s.writes)+" wal_healthy="+(s.wal_healthy?"1":"0")+"\n";}
        return "-ERR unknown command or wrong argument count\n";
    }catch(const std::invalid_argument& e){return std::string("-ERR ")+e.what()+"\n";}
    catch(const std::exception& e){std::cerr<<"command failed: "<<e.what()<<'\n';return "-ERR storage failure; inspect server log\n";}
}
class Pool{
    kv::ShardedStore& store_;size_t limit_;std::mutex mu_;std::condition_variable cv_;std::deque<int> queue_;std::vector<std::thread> threads_;std::atomic<bool> stop_{false};
    void serve(int fd){
        timeval timeout{1,0};setsockopt(fd,SOL_SOCKET,SO_RCVTIMEO,&timeout,sizeof(timeout));setsockopt(fd,SOL_SOCKET,SO_SNDTIMEO,&timeout,sizeof(timeout));
        std::string pending;char b[4096];auto last=std::chrono::steady_clock::now();
        while(!stop_){
            auto n=recv(fd,b,sizeof(b),0);
            if(n<0&&errno==EINTR)continue;
            if(n<0&&(errno==EAGAIN||errno==EWOULDBLOCK)){if(std::chrono::steady_clock::now()-last>std::chrono::seconds(30))break;continue;}
            if(n<=0)break;
            last=std::chrono::steady_clock::now();pending.append(b,static_cast<size_t>(n));size_t start=0,end;
            while((end=pending.find('\n',start))!=std::string::npos){
                if(end-start>MAX_LINE){send_all(fd,"-ERR line too long\n");return;}
                auto line=pending.substr(start,end-start);if(!line.empty()&&line.back()=='\r')line.pop_back();
                bool quit=false;if(!send_all(fd,execute(store_,line,quit))||quit||stop_)return;start=end+1;
            }
            pending.erase(0,start);if(pending.size()>MAX_LINE){send_all(fd,"-ERR line too long\n");break;}
        }
    }
    void run(){while(true){int fd;{std::unique_lock<std::mutex> g(mu_);cv_.wait(g,[&]{return stop_||!queue_.empty();});if(stop_)return;fd=queue_.front();queue_.pop_front();}serve(fd);close(fd);}}
public:
    Pool(kv::ShardedStore& s,int threads,size_t limit):store_(s),limit_(limit){try{for(int i=0;i<threads;i++)threads_.emplace_back([this]{run();});}catch(...){shutdown();throw;}}
    ~Pool(){shutdown();}
    bool submit(int fd){std::lock_guard<std::mutex> g(mu_);if(stop_||queue_.size()>=limit_)return false;queue_.push_back(fd);cv_.notify_one();return true;}
    void shutdown(){ {std::lock_guard<std::mutex> g(mu_);stop_=true;for(int fd:queue_)close(fd);queue_.clear();}cv_.notify_all();for(auto& t:threads_)if(t.joinable())t.join();}
};
struct Socket{int fd;~Socket(){if(fd>=0)close(fd);}};
}
int main(int argc,char**argv){try{
    auto o=options(argc,argv);std::signal(SIGINT,signal_handler);std::signal(SIGTERM,signal_handler);std::signal(SIGPIPE,SIG_IGN);
    kv::ShardedStore store(o.capacity,o.wal,o.sync,o.shards);Socket listener{socket(AF_INET,SOCK_STREAM,0)};if(listener.fd<0)throw std::runtime_error("socket failed");
    int yes=1;setsockopt(listener.fd,SOL_SOCKET,SO_REUSEADDR,&yes,sizeof(yes));sockaddr_in addr{};addr.sin_family=AF_INET;addr.sin_addr.s_addr=htonl(INADDR_LOOPBACK);addr.sin_port=htons(static_cast<uint16_t>(o.port));
    if(bind(listener.fd,reinterpret_cast<sockaddr*>(&addr),sizeof(addr))<0||listen(listener.fd,o.backlog)<0)throw std::runtime_error("bind/listen failed (port already in use?)");
    socklen_t len=sizeof(addr);if(getsockname(listener.fd,reinterpret_cast<sockaddr*>(&addr),&len)<0)throw std::runtime_error("getsockname failed");
    Pool pool(store,o.threads,static_cast<size_t>(o.backlog));
    std::cout<<"READY 127.0.0.1:"<<ntohs(addr.sin_port)<<" workers="<<o.threads<<" max_keys="<<o.capacity<<" shards="<<o.shards<<" mode="<<(o.wal.empty()?"volatile":(o.sync?"wal-sync":"wal-buffered"))<<std::endl;
    // Poll periodically so expired keys are collected even without requests.
    while(!interrupted){pollfd p{listener.fd,POLLIN,0};auto n=poll(&p,1,100);if(n<0&&errno!=EINTR)throw std::runtime_error("poll failed");if(n>0&&(p.revents&POLLIN)){int fd=accept(listener.fd,nullptr,nullptr);if(fd>=0&&!pool.submit(fd)){send_all(fd,"-ERR server busy\n");close(fd);}}store.expire();}
    pool.shutdown();return 0;
}catch(const std::exception& e){std::cerr<<"fatal: "<<e.what()<<'\n';return 1;}}
