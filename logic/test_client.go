package main

import (
	"encoding/binary"
	"fmt"
	"net"
	"time"

	pb "logic/pb" // 直接复用你现成的协议包

	"google.golang.org/protobuf/proto"
)

func main() {
	// 1. 模拟手机连接到 C++ 网关的 8080 端口
	conn, err := net.Dial("tcp", "127.0.0.1:8080")
	if err != nil {
		fmt.Println("连接网关失败:", err)
		return
	}
	defer conn.Close()

	// 2. 组装一条发给 1001 用户的消息
	req := &pb.SendMsgReq{
		ReceiverId:  1002,
		SessionType: 1,
		MsgType:     1,
		Content:     []byte("这是一条来自 Go 模拟器的穿透测试消息！"),
		ClientMsgId: "uuid-99999",
	}

	// 3. Protobuf 序列化
	data, err := proto.Marshal(req)
	if err != nil {
		fmt.Println("序列化失败:", err)
		return
	}

	// 4. TLV 封包：4字节长度 + Protobuf 二进制
	buf := make([]byte, 4+len(data))
	binary.BigEndian.PutUint32(buf[0:4], uint32(len(data)))
	copy(buf[4:], data)

	// 5. 瞬间发射！
	conn.Write(buf)
	fmt.Println("成功发送了一包 Protobuf 测试数据到 C++ 网关！")

	time.Sleep(2 * time.Second)
}
