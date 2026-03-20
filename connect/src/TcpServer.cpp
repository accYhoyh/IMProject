#include "TcpServer.h"
#include "pb/message.pb.h"
#include <iostream>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <fcntl.h>
#include <unistd.h>
#include <cerrno>
#include <cstring>
#include <openssl/sha.h>
#include <openssl/evp.h>
#include <hiredis/hiredis.h>
#include <thread>

namespace im {
namespace net {
// WebSocket 服务端发包函数 (支持区分文本帧和二进制帧，并支持超级大包)
std::string makeWsFrame(const std::string& data, bool isBinary = false) {
    std::string frame;
    // 【核心破解】：isBinary 为 true 发送 0x82，否则发送 0x81
    frame.push_back(isBinary ? (char)0x82 : (char)0x81);
    
    size_t len = data.length();
    if (len <= 125) {
        frame.push_back((char)len);
    } else if (len <= 65535) {
        frame.push_back((char)126);
        frame.push_back((char)((len >> 8) & 0xFF));
        frame.push_back((char)(len & 0xFF));
    } else {
        frame.push_back((char)127);
        for (int i = 7; i >= 0; --i) {
            frame.push_back((char)((len >> (8 * i)) & 0xFF));
        }
    }
    frame += data;
    return frame;
}


// 解析 HTTP 头并生成 WebSocket Accept 密钥
std::string generateWsAcceptKey(const std::string& request) {
    // 1. 暴力搜寻 Sec-WebSocket-Key
    std::string keyHeader = "Sec-WebSocket-Key: ";
    auto pos = request.find(keyHeader);
    if (pos == std::string::npos) return "";
    
    pos += keyHeader.length();
    auto endPos = request.find("\r\n", pos);
    if (endPos == std::string::npos) return "";
    
    std::string clientKey = request.substr(pos, endPos - pos);

    // 2. 拼接 RFC 6455 全球标准魔法字符串
    std::string magic = clientKey + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

    // 3. 执行 SHA-1 摘要散列计算
    unsigned char hash[SHA_DIGEST_LENGTH];
    SHA1(reinterpret_cast<const unsigned char*>(magic.c_str()), magic.length(), hash);

    // 4. 执行 Base64 编码
    int expectedLen = 4 * ((SHA_DIGEST_LENGTH + 2) / 3);
    std::vector<unsigned char> base64Out(expectedLen + 1);
    int outLen = EVP_EncodeBlock(base64Out.data(), hash, SHA_DIGEST_LENGTH);
    
    return std::string(reinterpret_cast<char*>(base64Out.data()), outLen);
}

TcpServer::TcpServer(EventLoop* loop, int port, int numThreads) : loop_(loop), port_(port), listenFd_(-1) {
    // 初始化线程池
    threadPool_ = std::make_unique<EventLoopThreadPool>(loop_, numThreads);

    // 建立通往 Go 服务器的 gRPC 物理通道
    auto channel = grpc::CreateChannel("127.0.0.1:50051", grpc::InsecureChannelCredentials());
    stub_ = im::protocol::LogicService::NewStub(channel);

    // 1. 创建监听 Socket
    listenFd_ = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, IPPROTO_TCP);
    if (listenFd_ < 0) {
        std::cerr << "Fatal Error: Failed to create socket." << std::endl;
        exit(EXIT_FAILURE);
    }

    // 2. 端口复用
    int opt = 1;
    ::setsockopt(listenFd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    ::setsockopt(listenFd_, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt));

    // 3. 绑定 IP 和 端口
    struct sockaddr_in serverAddr;
    std::memset(&serverAddr, 0, sizeof(serverAddr));
    serverAddr.sin_family = AF_INET;
    serverAddr.sin_addr.s_addr = htonl(INADDR_ANY); 
    serverAddr.sin_port = htons(port_);

    if (::bind(listenFd_, (struct sockaddr*)&serverAddr, sizeof(serverAddr)) < 0) {
        std::cerr << "Fatal Error: Failed to bind port " << port_ << std::endl;
        exit(EXIT_FAILURE);
    }

    // 4. 开始监听
    if (::listen(listenFd_, SOMAXCONN) < 0) {
        std::cerr << "Fatal Error: Failed to listen on port " << port_ << std::endl;
        exit(EXIT_FAILURE);
    }

    // 5. 绑定回调
    loop_->setEventCallback([this](int fd, uint32_t events) {
        this->onEvent(fd, events);
    });
}

TcpServer::~TcpServer() {
    if (listenFd_ >= 0) {
        ::close(listenFd_);
    }
}

void TcpServer::start() {
    std::cout << "TcpServer is starting. Listening on port " << port_ << std::endl;

    // 启动后台“顺风耳”线程，死死监听 Redis 广播
    std::thread([this]() {
        redisContext *c = redisConnect("127.0.0.1", 6379);
        if (c == NULL || c->err) {
            std::cerr << "[Pub/Sub] C++ Redis 倾听者启动失败！" << std::endl;
            return;
        }

        redisReply *reply = (redisReply*)redisCommand(c, "AUTH 123456"); 
        if(reply) freeReplyObject(reply);

        // 订阅全局频道
        reply = (redisReply*)redisCommand(c, "SUBSCRIBE im:push:global");
        if(reply) freeReplyObject(reply);
        std::cout << "[Pub/Sub 引擎] C++ 网关已成功监听全网广播！" << std::endl;

        // 死循环阻塞，等待 Go 业务大脑的大喇叭
        while(redisGetReply(c, (void **)&reply) == REDIS_OK) {
            if (reply != NULL && reply->type == REDIS_REPLY_ARRAY && reply->elements == 3) {
                std::string type = reply->element[0]->str;
                if (type == "message") {
                    std::string msg = reply->element[2]->str;
                    
                    // 解析 Go 传来的 "接收者ID|消息内容"
                    // 双轨组播解析引擎
                    auto pos1 = msg.find('|');
                    if (pos1 != std::string::npos) {
                        std::string type = msg.substr(0, pos1);
                        auto pos2 = msg.find('|', pos1 + 1);
                        if (pos2 != std::string::npos) {
                            int64_t targetId = std::stoll(msg.substr(pos1 + 1, pos2 - pos1 - 1));
                            std::string content = msg.substr(pos2 + 1);

                            std::vector<int> targetFds; // 本机需要推送的 FD 集合
                            
                            if (type == "U") { // 单聊寻人
                                std::lock_guard<std::mutex> lock(sessionMutex_);
                                if (user2Fd_.count(targetId)) targetFds.push_back(user2Fd_[targetId]);
                            } 
                            else if (type == "G") { // 群聊组播！
                                std::lock_guard<std::mutex> lock(groupMutex_);
                                if (group2Fds_.count(targetId)) {
                                    for (int fd : group2Fds_[targetId]) targetFds.push_back(fd); // 把群里所有人捞出来！
                                }
                            }

                            // 极速物理扇出！(Fan-out)
                            for (int targetFd : targetFds) {
                                std::lock_guard<std::mutex> lock2(connMutex_);
                                if (connections_.count(targetFd)) {
                                    auto& conn = connections_[targetFd];
                                    std::string pushText = "【新消息】: " + content;
                                    if (conn.proto_ == ProtocolType::WEBSOCKET_ESTABLISHED) {
                                        std::string wsFrame = makeWsFrame(pushText); // 普通文本帧
                                        ::write(targetFd, wsFrame.c_str(), wsFrame.length());
                                    } else {
                                        ::write(targetFd, (pushText + "\n").c_str(), pushText.length() + 1);
                                    }
                                    std::cout << ">>> [物理扇出] 成功推入 FD: " << targetFd << " (目标: " << targetId << ")" << std::endl;
                                }
                            }
                        }
                    }
                }
            }
            if(reply) freeReplyObject(reply);
        }
    }).detach();

    // [新增] 启动“死神”巡检线程 (Grim Reaper)
    std::thread([this]() {
        while (true) {
            // 死神每 10 秒钟醒来一次
            std::this_thread::sleep_for(std::chrono::seconds(10));
            
            auto now = std::chrono::steady_clock::now();
            std::vector<int> deadFds; // 死亡名单

            // 1. 拿着死神镰刀，巡视花名册
            {
                std::lock_guard<std::mutex> lock(connMutex_);
                for (auto it = connections_.begin(); it != connections_.end(); ++it) {
                    auto duration = std::chrono::duration_cast<std::chrono::seconds>(now - it->second.lastActiveTime_).count();
                    // 阈值：如果 60 秒都没动静，直接判死刑！
                    if (duration > 60) {
                        deadFds.push_back(it->first);
                    }
                }
            }

            // 2. 执行死刑，拔掉网线！
            for (int fd : deadFds) {
                std::cout << "\n💀 [死神降临] FD: " << fd << " 超过 60 秒未发心跳，判定为幽灵死链，强制回收物理资源！" << std::endl;
                
                std::lock_guard<std::mutex> delLock(connMutex_);
                // 清理 Go 会话绑定
                {
                    std::lock_guard<std::mutex> sessionLock(sessionMutex_);
                    if (fd2User_.count(fd)) {
                        int64_t uid = fd2User_[fd];
                        user2Fd_.erase(uid);
                        fd2User_.erase(fd);
                        std::cout << "💀 [死神降临] 已清理幽灵用户 " << uid << " 的在线状态！" << std::endl;
                    }
                }
                // 死神回收时，把这根网线从所有的群聊房间里拔出来！
                {
                    std::lock_guard<std::mutex> lockG(groupMutex_);
                    if (fd2Groups_.count(fd)) { 
                        for (int64_t gid : fd2Groups_[fd]) {
                            group2Fds_[gid].erase(fd);
                        }
                        fd2Groups_.erase(fd);
                    }
                }
                connections_.erase(fd);
                // 物理斩断连接，epoll 会自动将其移除
                ::close(fd); 
            }
        }
    }).detach();

    // 启动线程池
    threadPool_->start();
    loop_->addFd(listenFd_, EPOLLIN);
}

void TcpServer::onEvent(int fd, uint32_t events) {
    if (fd == listenFd_) {
        handleNewConnection();
    } else {
        if (events & EPOLLIN) {
            handleRead(fd);
        }
    }
}

void TcpServer::handleNewConnection() {
    while (true) {
        struct sockaddr_in clientAddr;
        socklen_t clientLen = sizeof(clientAddr);
        
        int clientFd = ::accept4(listenFd_, (struct sockaddr*)&clientAddr, &clientLen, SOCK_NONBLOCK | SOCK_CLOEXEC);
        
        if (clientFd == -1) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break; 
            }
            std::cerr << "Error: accept4 failed." << std::endl;
            break;
        }

        std::cout << "[New Connection] Client FD: " << clientFd 
                  << " IP: " << inet_ntoa(clientAddr.sin_addr) 
                  << " Port: " << ntohs(clientAddr.sin_port) << std::endl;

        {
            std::lock_guard<std::mutex> lock(connMutex_);
            connections_[clientFd] = Connection{clientFd, ByteBuffer(), ProtocolType::UNKNOWN, std::chrono::steady_clock::now()};
        }

        EventLoop* subLoop = threadPool_->getNextLoop();

        subLoop->setEventCallback([this](int fd, uint32_t events) {
            this->onEvent(fd, events);
        });

        subLoop->addFd(clientFd, EPOLLIN);
    }
}

void TcpServer::handleRead(int clientFd) {
    char buf[4096];

    std::unique_lock<std::mutex> lock(connMutex_);
    if (connections_.find(clientFd) == connections_.end()) return;
    auto& conn = connections_[clientFd];
    auto& buffer = conn.inBuffer_; 
    // 只要这根网线有任何数据动静，立刻把寿命沙漏倒转，续命！
    conn.lastActiveTime_ = std::chrono::steady_clock::now();
    lock.unlock(); 

    bool isDisconnected = false; 

    while (true) {
        ssize_t n = ::read(clientFd, buf, sizeof(buf));
        if (n > 0) {
            buffer.append(buf, n);
        } else if (n == -1 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            break; 
        } else {
            isDisconnected = true; 
            break;
        }
    }

    // 协议嗅探器
    if (conn.proto_ == ProtocolType::UNKNOWN) {
        if (buffer.readableBytes() >= 4) {
            if (std::strncmp(buffer.peek(), "GET ", 4) == 0) {
                std::cout << "[海关嗅探] FD: " << clientFd << " 拦截到 HTTP GET，判定为 Web 浏览器 WebSocket 接入！" << std::endl;
                conn.proto_ = ProtocolType::WEBSOCKET_HANDSHAKE;
            } else {
                std::cout << "[海关嗅探] FD: " << clientFd << " 拦截到二进制特征，判定为 纯 TCP 裸连！" << std::endl;
                conn.proto_ = ProtocolType::RAW_TCP;
            }
        }
    }

    // 状态机多路路由
    if (conn.proto_ == ProtocolType::WEBSOCKET_HANDSHAKE) {
        const char* crlf2 = buffer.findCRLFCRLF();
        if (crlf2 != nullptr) {
            std::cout << "[WebSocket 引擎] 收到完整 HTTP 头，开始执行密码学握手..." << std::endl;
            
            size_t headerLen = crlf2 - buffer.peek() + 4;
            std::string httpRequest(buffer.peek(), headerLen);
            
            std::string acceptKey = generateWsAcceptKey(httpRequest);
            
            if (!acceptKey.empty()) {
                std::string response = 
                    "HTTP/1.1 101 Switching Protocols\r\n"
                    "Upgrade: websocket\r\n"
                    "Connection: Upgrade\r\n"
                    "Sec-WebSocket-Accept: " + acceptKey + "\r\n\r\n";
                
                ::write(clientFd, response.c_str(), response.length());
                
                conn.proto_ = ProtocolType::WEBSOCKET_ESTABLISHED;
                std::cout << "[WebSocket 引擎] FD: " << clientFd << " 握手许可已下发！通道建立成功！" << std::endl;
            } else {
                std::cerr << "非法 WebSocket 请求，缺失 Key！" << std::endl;
                isDisconnected = true;
            }
            
            buffer.retrieve(headerLen);
        }
    } 
    else if (conn.proto_ == ProtocolType::WEBSOCKET_ESTABLISHED) {
        // [阶段 B]：WebSocket 数据帧 (Frame) 解码与掩码反转引擎
        while (buffer.readableBytes() >= 2) {
            const unsigned char* data = reinterpret_cast<const unsigned char*>(buffer.peek());
            uint8_t payloadLen_1 = data[1] & 0x7F; 
            bool hasMask = (data[1] & 0x80) != 0;  

            size_t headerLen = 2;
            uint64_t payloadLen = payloadLen_1;

            if (payloadLen_1 == 126) {
                if (buffer.readableBytes() < 4) break;
                payloadLen = (data[2] << 8) | data[3];
                headerLen = 4;
            } else if (payloadLen_1 == 127) {
                if (buffer.readableBytes() < 10) break;
                payloadLen = 0;
                for (int i=0; i<8; ++i) payloadLen = (payloadLen << 8) | data[2+i];
                headerLen = 10;
            }

            uint8_t maskKey[4] = {0};
            if (hasMask) {
                if (buffer.readableBytes() < headerLen + 4) break;
                std::memcpy(maskKey, data + headerLen, 4);
                headerLen += 4;
            }

            if (buffer.readableBytes() < headerLen + payloadLen) {
                break;
            }

            std::cout << "\n[雷达 1] 抓到完整 WebSocket 帧！HeaderLen: " << headerLen 
                      << ", PayloadLen: " << payloadLen << std::endl;

            // 反转掩码，提取裸包
            std::string payload(payloadLen, '\0');
            for (size_t i = 0; i < payloadLen; ++i) {
                payload[i] = data[headerLen + i] ^ (hasMask ? maskKey[i % 4] : 0);
            }

            if (payload.length() >= 6) {
                uint32_t netLen;
                std::memcpy(&netLen, payload.data(), 4);
                uint32_t totalLen = ntohl(netLen);
                
                uint16_t netCmd;
                std::memcpy(&netCmd, payload.data() + 4, 2);
                uint16_t cmdId = ntohs(netCmd);

                std::cout << "[雷达 2] TLV 解析 -> TotalLen: " << totalLen 
                          << ", CmdID: " << cmdId << std::endl;

                if (totalLen > 65536 || payload.length() < 4 + totalLen) {
                    std::cerr << "[错误] TLV 长度校验失败！载荷长度不匹配。" << std::endl;
                } 
                else {
                    size_t pbLen = totalLen - 2;
                    const char* pbData = payload.data() + 6;

                    // CmdID 1 (登录)、2 (发消息)、3 (漫游同步)
                    if (cmdId == 1) { 
                        im::protocol::LoginReq req;
                        if (req.ParseFromArray(pbData, pbLen)) {
                            std::cout << "[雷达 3] 收到登录请求，Username: " << req.username() << std::endl;
                                      
                            grpc::ClientContext context;
                            im::protocol::LoginResp resp;
                            grpc::Status status = stub_->Login(&context, req, &resp);

                            if (status.ok() && resp.code() == 0) {
                                std::lock_guard<std::mutex> lock2(sessionMutex_);
                                int64_t realUserId = resp.user_id();
                                fd2User_[clientFd] = realUserId;
                                user2Fd_[realUserId] = clientFd;
                                std::cout << ">>> [WebSocket] 账号 " << req.username() 
                                          << " 登录成功，分配底层 ID: " << realUserId 
                                          << "，物理绑定 FD: " << clientFd << std::endl;
                            } else {
                                std::cerr << "[致命] Go 服务器拒绝了登录请求！账号或密码错误。" << std::endl;
                                // 万一 gRPC 断了，我们手动给前端一个 500 错误码防止前端死等
                                if (!status.ok()) {
                                    resp.set_code(500);
                                    resp.set_msg("Go Server Error");
                                }
                            }
                            // 【无论成功还是失败，必须把判决结果原路发回给浏览器！
                            std::string respData;
                            resp.SerializeToString(&respData);
                            
                            uint32_t totalLen = respData.length() + 2;
                            uint32_t netLen = htonl(totalLen);
                            uint16_t netCmd = htons(1); // 告诉前端这是 CmdID=1 (登录返回包)

                            std::string outBuf;
                            outBuf.append((char*)&netLen, 4);
                            outBuf.append((char*)&netCmd, 2);
                            outBuf.append(respData);

                            // 沿着 WebSocket 管子塞回去！
                            if (conn.proto_ == ProtocolType::WEBSOCKET_ESTABLISHED) {
                                std::string wsFrame = makeWsFrame(outBuf, true); // true 代表纯二进制 Protobuf
                                ::write(clientFd, wsFrame.c_str(), wsFrame.length());
                            } else {
                                ::write(clientFd, outBuf.c_str(), outBuf.length());
                            }
                        }
                    }
                    else if (cmdId == 2) {
                        int64_t senderId = 0;
                        {
                            std::lock_guard<std::mutex> lock2(sessionMutex_);
                            if (fd2User_.count(clientFd)) senderId = fd2User_[clientFd];
                        }

                        if (senderId == 0) {
                            std::cerr << "警告：未登录的野连接尝试发消息！FD: " << clientFd << std::endl;
                        } else {
                            im::protocol::SendMsgReq req;
                            if (req.ParseFromArray(pbData, pbLen)) {
                                grpc::ClientContext context;
                                context.AddMetadata("sender_id", std::to_string(senderId));
                                im::protocol::SendMsgResp resp;
                                grpc::Status status = stub_->SendMsgToServer(&context, req, &resp);
                                
                                if (status.ok()) {
                                    std::cout << ">>> 用户 " << senderId << " 消息落盘成功！MsgID: " << resp.msg_id() << std::endl;
                                }
                            }
                        }
                    }
                    else if (cmdId == 3) {
                        int64_t senderId = 0;
                        {
                            // 验证身份：只有登录过的人才能拉取消息！
                            std::lock_guard<std::mutex> lock2(sessionMutex_);
                            if (fd2User_.count(clientFd)) senderId = fd2User_[clientFd];
                        }

                        if (senderId == 0) {
                            std::cerr << "警告：未登录的野连接尝试拉取离线消息！FD: " << clientFd << std::endl;
                        } else {
                            im::protocol::SyncReq req;
                            if (req.ParseFromArray(pbData, pbLen)) {
                                std::cout << ">>> 用户 " << senderId << " 发起离线同步拉取，LastSeq: " << req.last_seq() << std::endl;
                                
                                grpc::ClientContext context;
                                context.AddMetadata("sender_id", std::to_string(senderId));
                                im::protocol::SyncResp resp;
                                
                                // 呼叫 Go 业务大脑拉取数据库！
                                grpc::Status status = stub_->SyncMessages(&context, req, &resp);

                                if (status.ok()) {
                                    std::cout << "[Sync 成功] 为用户 " << senderId 
                                              << " 捞出 " << resp.msgs_size() << " 条漫游消息！" << std::endl;
                                    
                                    std::string respData;
                                    resp.SerializeToString(&respData);
                                    
                                    uint32_t totalLen = respData.length() + 2;
                                    uint32_t netLen = htonl(totalLen);
                                    uint16_t netCmd = htons(3);

                                    std::string outBuf;
                                    outBuf.append((char*)&netLen, 4);
                                    outBuf.append((char*)&netCmd, 2);
                                    outBuf.append(respData);

                                    if (conn.proto_ == ProtocolType::WEBSOCKET_ESTABLISHED) {
                                        // 【关键修复】加上 true 参数，告诉底层这 8 条漫游消息是纯二进制，严禁按 UTF-8 解码！
                                        std::string wsFrame = makeWsFrame(outBuf, true); 
                                        ::write(clientFd, wsFrame.c_str(), wsFrame.length());
                                    }
                                    else {
                                        ::write(clientFd, outBuf.c_str(), outBuf.length());
                                    }
                                }
                                else {
                                    std::cerr << "[Sync 失败] Go 数据库查询异常！" << std::endl;
                                }
                            }
                        }
                    }
                    else if (cmdId == 4) {
                        // 我们不需要解析哪怕一个字节的 Protobuf，看到 4 就直接丢弃即可，
                        // 因为在 handleRead 的最开头，lastActiveTime_ 已经被更新了！
                        std::cout << "[心跳探测] 收到 FD: " << clientFd << " 的 Ping 包，已成功续命！" << std::endl;
                        
                        // 可选：大厂一般会在这里组装一个极小的 Pong 包发回去，为了节省篇幅我们在此静默吸收。
                    }
                    else if (cmdId == 5) {
                        // 路由五：加入群聊房间 (CmdID = 5)
                        // 载荷直接是一串纯文本的群号
                        int64_t senderId = 0;
                        {
                            std::lock_guard<std::mutex> lock2(sessionMutex_);
                            if (fd2User_.count(clientFd)) senderId = fd2User_[clientFd];
                        }
                        if (senderId != 0) {
                            std::string groupIdStr(pbData, pbLen);
                            int64_t groupId = std::stoll(groupIdStr);
                            {
                                std::lock_guard<std::mutex> lockG(groupMutex_);
                                group2Fds_[groupId].insert(clientFd);
                                fd2Groups_[clientFd].insert(groupId);
                            }
                            std::cout << ">>> 用户 " << senderId << " 成功挂载至 C++ 网关群聊房间: " << groupId << std::endl;
                        }
                    }
                    else {
                        std::cerr << "[忽略] 收到了未知 CmdID = " << cmdId << std::endl;
                    }
                }
            } 
            else {
                std::cerr << "[错误] 载荷总长度小于 6 字节，非法的自定义协议包！" << std::endl;
            }

            buffer.retrieve(headerLen + payloadLen);
        }
    }
    else if (conn.proto_ == ProtocolType::RAW_TCP) {
        // [原样保留你的 RAW_TCP 逻辑]
        while (true) {
            if (buffer.readableBytes() < 4) {
                break; 
            }

            uint32_t netLen = 0;
            std::memcpy(&netLen, buffer.peek(), 4);
            uint32_t msgLen = ntohl(netLen); 

            if (msgLen > 65536) { 
                std::cerr << "Warning: Payload too large, kicking FD " << clientFd << std::endl;
                connections_.erase(clientFd);
                loop_->removeFd(clientFd);
                ::close(clientFd);
                return;
            }

            if (buffer.readableBytes() < 4 + msgLen) {
                break; 
            }
            
            im::protocol::SendMsgReq req;
            if (req.ParseFromArray(buffer.peek() + 4, msgLen)) {
                std::cout << "\n>>> [C++ Gateway] 收到手机发来的 Protobuf 消息，开始转发..." << std::endl;
                
                grpc::ClientContext context;     
                im::protocol::SendMsgResp resp;  
                
                grpc::Status status = stub_->SendMsgToServer(&context, req, &resp);

                if (status.ok()) {
                    std::cout << "[RPC 成功] Go 业务大脑处理完毕！" << std::endl;
                    std::cout << "获取到全局 MsgID: " << resp.msg_id() << std::endl;
                    std::cout << "该消息绝对时序 Seq: " << resp.seq() << std::endl;
                    std::cout << "---------------------------\n" << std::endl;
                }
                else {
                    std::cerr << "[RPC 失败] Go 逻辑服可能宕机，错误码: " << status.error_code() 
                            << "，原因: " << status.error_message() << std::endl;
                }

            }
            else {
                std::cerr << "Error: Invalid Protobuf data received!" << std::endl;
            }

            buffer.retrieve(4 + msgLen);
        }
    }

    if (isDisconnected) {
        std::cout << "Client Disconnected FD: " << clientFd << std::endl;
        std::lock_guard<std::mutex> delLock(connMutex_);
        
        {
            std::lock_guard<std::mutex> sessionLock(sessionMutex_);
            if (fd2User_.count(clientFd)) {
                int64_t uid = fd2User_[clientFd];
                user2Fd_.erase(uid);
                fd2User_.erase(clientFd);
            }
        }
        // [新增] 物理断开时，把这根网线从所有的群聊房间里拔出来！
        {
            std::lock_guard<std::mutex> lockG(groupMutex_);
            if (fd2Groups_.count(clientFd)) { // 注意：如果是在 handleRead 里，这里变量名是 clientFd
                for (int64_t gid : fd2Groups_[clientFd]) {
                    group2Fds_[gid].erase(clientFd);
                }
                fd2Groups_.erase(clientFd);
            }
        }
        
        connections_.erase(clientFd);
        ::close(clientFd);
    }
}

void TcpServer::setNonBlocking(int fd) {
    int flags = ::fcntl(fd, F_GETFL, 0);
    ::fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

} // namespace net
} // namespace im