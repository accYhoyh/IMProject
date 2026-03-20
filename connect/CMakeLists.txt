cmake_minimum_required(VERSION 3.10)
project(IMGateway CXX)

# 设置 C++17 标准，大厂现代 C++ 标配
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED True)


find_package(Threads REQUIRED)
# 寻找系统中的 Protobuf 库
find_package(Protobuf REQUIRED)
# 寻找 OpenSSL 密码学核心库
find_package(OpenSSL REQUIRED)

# 寻找 hiredis 库
find_path(HIREDIS_INCLUDE_DIR hiredis/hiredis.h)
find_library(HIREDIS_LIBRARY hiredis)

# 将 src 目录添加到头文件搜索路径
include_directories(src)
# 将包含生成的 pb 目录加入头文件搜索路径，以及 Protobuf 自带的头文件路径
include_directories(src/pb ${Protobuf_INCLUDE_DIRS})
# 引入 OpenSSL 头文件目录
include_directories(${OPENSSL_INCLUDE_DIR})
# 包含 Redis 头文件
include_directories(${HIREDIS_INCLUDE_DIR})

# 收集 src 下所有的源文件 和 生成的 .cc 协议文件
file(GLOB SOURCES "src/*.cpp")
file(GLOB PB_SOURCES "src/pb/*.cc")

# 编译可执行文件
# 把生成的 message.grpc.pb.cc 也加进编译列表里
add_executable(gateway 
    ${SOURCES}
    ${PB_SOURCES}
)

# 链接线程库和 Protobuf 核心库
find_package(Threads REQUIRED)
target_link_libraries(gateway 
    Threads::Threads 
    ${Protobuf_LIBRARIES} 
    grpc++
    grpc
    OpenSSL::SSL 
    OpenSSL::Crypto
    ${HIREDIS_LIBRARY}
)