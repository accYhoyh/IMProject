#pragma once
#include "EventLoop.h"
#include <thread>
#include <mutex>
#include <condition_variable>

namespace im {
namespace net {

class EventLoopThread {
public:
    EventLoopThread();
    ~EventLoopThread();

    // 启动线程，并返回该线程内创建的 EventLoop 指针
    EventLoop* startLoop();

private:
    // 线程真正的执行函数
    void threadFunc();

    EventLoop* loop_;                 // 跑在这个线程里的独立 Loop
    bool exiting_;                    // 退出标志
    std::thread thread_;              // C++11 底层线程对象
    std::mutex mutex_;                // 互斥锁 (用于保证线程启动时的同步)
    std::condition_variable cond_;    // 条件变量
};

} // namespace net
} // namespace im