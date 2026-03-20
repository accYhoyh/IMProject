#pragma once
#include "EventLoopThread.h"
#include <vector>
#include <memory>

namespace im {
namespace net {

class EventLoopThreadPool {
public:
    // baseLoop 就是大老板 (Main Reactor)
    EventLoopThreadPool(EventLoop* baseLoop, int numThreads);
    ~EventLoopThreadPool() = default;

    void start();

    // 核心分发算法：轮询拿一个打工人 (Sub Reactor)
    EventLoop* getNextLoop();

private:
    EventLoop* baseLoop_;
    int numThreads_;
    int next_; // 轮询游标
    std::vector<std::unique_ptr<EventLoopThread>> threads_; // 管理线程生命周期
    std::vector<EventLoop*> loops_; // 保存所有打工人的指针
};

} // namespace net
} // namespace im