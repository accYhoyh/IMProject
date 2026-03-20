#include "EventLoop.h"
#include <iostream>
#include <system_error>

namespace im {
namespace net {

// 初始分配 1024 个事件槽位，满了会自动扩容 (std::vector 的特性)
const int kInitEventListSize = 1024;

EventLoop::EventLoop() : activeEvents_(kInitEventListSize) {
    // 调用 Linux 内核 API 创建 epoll 实例
    // epoll_create1(EPOLL_CLOEXEC) 是一种安全的现代写法，防止子进程继承句柄
    epollFd_ = ::epoll_create1(EPOLL_CLOEXEC);
    if (epollFd_ < 0) {
        std::cerr << "Fatal Error: Failed to create epoll instance." << std::endl;
        exit(EXIT_FAILURE);
    }
}

EventLoop::~EventLoop() {
    ::close(epollFd_); // RAII 思想：对象析构时自动释放内核资源
}

void EventLoop::addFd(int fd, uint32_t events, bool is_et) {
    struct epoll_event ev;
    ev.data.fd = fd;
    ev.events = events;
    if (is_et) {
        // 【高并发核心】开启 EPOLLET (边缘触发) 模式！
        ev.events |= EPOLLET; 
    }

    // 将这个 fd 挂载到内核的 epoll 红黑树上
    if (::epoll_ctl(epollFd_, EPOLL_CTL_ADD, fd, &ev) < 0) {
        std::cerr << "Error: epoll_ctl ADD failed for fd " << fd << std::endl;
    }
}

void EventLoop::removeFd(int fd) {
    if (::epoll_ctl(epollFd_, EPOLL_CTL_DEL, fd, nullptr) < 0) {
        std::cerr << "Error: epoll_ctl DEL failed for fd " << fd << std::endl;
    }
}

void EventLoop::loop() {
    std::cout << "EventLoop is running, waiting for events..." << std::endl;
    
    // 这就是著名的 "Event Loop" (事件死循环)
    while (true) {
        // 阻塞等待内核通知。-1 表示永久阻塞，直到有网卡数据到来
        int numEvents = ::epoll_wait(epollFd_, activeEvents_.data(), static_cast<int>(activeEvents_.size()), -1);

        if (numEvents < 0) {
            std::cerr << "Error: epoll_wait returned error." << std::endl;
            break;
        }

        // 遍历所有有动静的 fd，处理它们的网络 I/O
        for (int i = 0; i < numEvents; ++i) {
            int activeFd = activeEvents_[i].data.fd;
            uint32_t events = activeEvents_[i].events;

            // 预留位置：后续在这里判断是新连接到来，还是老连接发来了数据
            std::cout << "Activity detected on fd: " << activeFd << std::endl;
            // [修改] 不再只是打印，而是触发回调，把脏活累活交给 TcpServer 处理
            if (callback_) {
                callback_(activeFd, events);
            }
        }

        // 如果瞬时并发太高，撑爆了我们的 vector，就进行 2 倍扩容
        if (numEvents == static_cast<int>(activeEvents_.size())) {
            activeEvents_.resize(activeEvents_.size() * 2);
        }
    }
}

} // namespace net
} // namespace im