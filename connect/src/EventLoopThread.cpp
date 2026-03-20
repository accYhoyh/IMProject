#include "EventLoopThread.h"

namespace im {
namespace net {

EventLoopThread::EventLoopThread() 
    : loop_(nullptr), exiting_(false) {}

EventLoopThread::~EventLoopThread() {
    exiting_ = true;
    if (loop_ != nullptr) {
        // 实际大厂代码中这里需要唤醒 loop_ 让它退出，
        // 这里为了精简，我们暂不处理优雅退出的底层信号
    }
    if (thread_.joinable()) {
        thread_.join();
    }
}

EventLoop* EventLoopThread::startLoop() {
    // 启动底层线程，立刻跳去执行 threadFunc
    thread_ = std::thread(&EventLoopThread::threadFunc, this);

    EventLoop* loop = nullptr;
    {
        // 主线程在这里阻塞等待，直到新线程真正把 EventLoop 创建出来
        std::unique_lock<std::mutex> lock(mutex_);
        cond_.wait(lock, [this] { return loop_ != nullptr; });
        loop = loop_;
    }
    return loop;
}

void EventLoopThread::threadFunc() {
    // 【新线程的出生地】
    EventLoop loop; // 在新线程的栈上创建完全独立的 epoll
    
    {
        std::lock_guard<std::mutex> lock(mutex_); // only notify 
        loop_ = &loop;
        cond_.notify_one(); // 唤醒正在等待的主线程
    }

    // 新线程进入死循环，开始疯狂监听属于它自己的 fd
    loop.loop(); 
    
    // 只有 loop 退出才会走到这里
    std::lock_guard<std::mutex> lock(mutex_);
    loop_ = nullptr;
}

} // namespace net
} // namespace im