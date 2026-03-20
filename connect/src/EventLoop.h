#pragma once

#include <sys/epoll.h>
#include <vector>
#include <unistd.h>
#include <functional> // [新增] 用于 std::function

// 大厂规范：使用 namespace 隔离模块
namespace im {
namespace net {

// [新增] 定义事件回调函数的类型签名
using EventCallback = std::function<void(int fd, uint32_t events)>;

class EventLoop {
public:
    EventLoop();
    ~EventLoop();

    // 核心接口：启动死循环，监听事件
    void loop();

    // 将新的 TCP 连接挂载到 epoll 树上
    // is_et: 是否开启 ET 模式
    void addFd(int fd, uint32_t events, bool is_et = true);

    // 从 epoll 树上摘除断开的连接
    void removeFd(int fd);

    // [新增] 注册回调函数
    void setEventCallback(const EventCallback& cb) { callback_ = cb; }

private:
    int epollFd_; // 内核创建的 epoll 句柄 (红黑树根节点)
    std::vector<struct epoll_event> activeEvents_; // 用于接收内核返回的活跃事件数组
    EventCallback callback_; // [新增] 存放回调函数
};

} // namespace net
} // namespace im