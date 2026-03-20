#pragma once
#include "EventLoop.h"
#include "EventLoopThreadPool.h"
#include "pb/message.grpc.pb.h"
#include <string>
#include <vector>
#include <unordered_map>
#include <algorithm>
#include <mutex>
#include <memory>
#include <cstring>
#include <grpcpp/grpcpp.h>
#include <chrono>
#include <unordered_set>

namespace im {
namespace net {

enum class ProtocolType {
    UNKNOWN,               // 刚建立连接，尚未侦测
    RAW_TCP,               // 纯二进制 TCP 裸连 (App/测试脚本)
    WEBSOCKET_HANDSHAKE,   // 正在进行 HTTP Upgrade 握手 (浏览器)
    WEBSOCKET_ESTABLISHED  // WebSocket 握手完成，开始接收 Frame 数据
};

// Muduo Buffer (ring)
struct ByteBuffer {
    std::string buffer_;
    void append(const char* data, size_t len) { buffer_.append(data, len); }
    size_t readableBytes() const { return buffer_.size(); }
    const char* peek() const { return buffer_.data(); }
    void retrieve(size_t len) { buffer_.erase(0, len); }
    
    // [新增] 辅助函数：由于 HTTP 头部以 \r\n\r\n 结尾，我们需要一个查找函数
    const char* findCRLFCRLF() const {
        auto pos = buffer_.find("\r\n\r\n");
        if (pos == std::string::npos) return nullptr;
        return buffer_.data() + pos;
    }
};

// 每一个连进来的客户端，都会在内存中生成一个这样的结构
struct Connection {
    int fd;
    ByteBuffer inBuffer_; // 专属高性能缓冲区
    ProtocolType proto_ = ProtocolType::UNKNOWN; // 赋予每个连接独立的状态记忆
    std::chrono::steady_clock::time_point lastActiveTime_; // 记录上一次收到数据的绝对时间
};

class TcpServer {
public:
    TcpServer(EventLoop* loop, int port, int numThreads = 10);
    ~TcpServer();

    // 启动服务器，开始监听
    void start();

private:
    // 事件分发器：当 EventLoop 发现有动静时，会调用这个函数
    void onEvent(int fd, uint32_t events);

    // 处理新客户端连接 (Accept)
    void handleNewConnection();

    // 处理老客户端发来的数据 (Read)
    void handleRead(int clientFd);

    // 将 Socket 设置为非阻塞模式
    void setNonBlocking(int fd);

    EventLoop* loop_;
    int listenFd_;
    int port_;

    std::unique_ptr<EventLoopThreadPool> threadPool_; // 线程池管理器
    // FD 到 Connection 对象的映射表
    std::unordered_map<int, Connection> connections_; 
    std::mutex connMutex_; //保护 connections_ 的大锁

    // C++ 调用 Go 的专属秘密武器：代办存根
    std::unique_ptr<im::protocol::LogicService::Stub> stub_; 

    std::mutex sessionMutex_;
    std::unordered_map<int, int64_t> fd2User_; 
    std::unordered_map<int64_t, int> user2Fd_; 

    // 房间引擎数据结构
    std::mutex groupMutex_; // 保护房间的锁
    std::unordered_map<int64_t, std::unordered_set<int>> group2Fds_; // 群ID -> 包含哪些 FD
    std::unordered_map<int, std::unordered_set<int64_t>> fd2Groups_; // FD -> 加入了哪些 群ID
};

} // namespace net
} // namespace im