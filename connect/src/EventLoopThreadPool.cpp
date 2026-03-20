#include "EventLoopThreadPool.h"

namespace im {
namespace net {

EventLoopThreadPool::EventLoopThreadPool(EventLoop* baseLoop, int numThreads)
    : baseLoop_(baseLoop), numThreads_(numThreads), next_(0) {}

void EventLoopThreadPool::start() {
    for (int i = 0; i < numThreads_; ++i) {
        auto t = std::make_unique<EventLoopThread>();
        loops_.push_back(t->startLoop()); // 启动并收集指针
        threads_.push_back(std::move(t));
    }
}

EventLoop* EventLoopThreadPool::getNextLoop() {
    EventLoop* loop = baseLoop_;

    // 如果池子里有打工人，就轮着发给他们。
    // 如果没开线程池 (numThreads_ == 0)，老板就自己干 (退化为单线程模式)
    if (!loops_.empty()) {
        loop = loops_[next_];
        ++next_;
        if (static_cast<size_t>(next_) >= loops_.size()) {
            next_ = 0;
        }
    }
    return loop;
}

} // namespace net
} // namespace im