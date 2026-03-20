#include "EventLoop.h"
#include "TcpServer.h"
#include <iostream>

using namespace im::net;

int main() {
    std::cout << "--- C++ IM Gateway Starting ---" << std::endl;
    
    // 实例化事件循环引擎
    EventLoop loop;

    // 实例化 TCP 服务器，绑定在 8080 端口
    TcpServer server(&loop, 8080);
    server.start();
    
    // 启动引擎 (它会阻塞在这里，不断榨取内核的网络事件)
    loop.loop();

    return 0;
}