package main

import (
	"encoding/binary"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	pb "logic/pb" // 引入你的 Protobuf 文件

	"google.golang.org/protobuf/proto"
)

const (
	NumClients   = 1000             // 【并发火力】同时建立 1000 个真实 TCP 长连接
	MsgPerClient = 50               // 【弹匣容量】每个连接疯狂发送 50 条消息
	GatewayAddr  = "127.0.0.1:8080" // C++ 网关的物理地址
	TargetRoom   = 888              // 压测轰炸的目标群聊 ID (或者目标用户的 ID)
)

func main() {
	var wg sync.WaitGroup
	startTime := time.Now()

	log.Printf("🚀 [火力全开] 开始对 C++ 物理网关执行深海级压测！")
	log.Printf("-> 模拟并发兵力: %d", NumClients)
	log.Printf("-> 单兵弹药倾泻: %d 发", MsgPerClient)
	log.Printf("-> 正在建立物理连接矩阵...\n\n")

	for i := 0; i < NumClients; i++ {
		wg.Add(1)

		// 启动 Go 协程，模拟独立客户端
		go func(clientId int) {
			defer wg.Done()

			// 1. 突破防御，直连 C++ Epoll 引擎
			conn, err := net.Dial("tcp", GatewayAddr)
			if err != nil {
				log.Printf("客户端 %d 连接网关失败: %v", clientId, err)
				return
			}
			defer conn.Close()

			// 2. 疯狂倾泻弹药
			for j := 0; j < MsgPerClient; j++ {
				// 组装 Protobuf 炸药包
				req := &pb.SendMsgReq{
					ReceiverId:  TargetRoom,
					SessionType: 2, // 2代表群聊炸群，1代表单聊轰炸
					MsgType:     1,
					Content:     []byte(fmt.Sprintf("🔥 压测火力 - 兵力单位[%d] - 弹药序号[%d]", clientId, j)),
					ClientMsgId: fmt.Sprintf("bench-%d-%d", clientId, j),
				}
				data, _ := proto.Marshal(req)

				// 【核心渗透】：伪造 C++ Raw TCP 要求的封包格式
				// [4字节大端序长度] + [Protobuf二进制流]
				lenBuf := make([]byte, 4)
				binary.BigEndian.PutUint32(lenBuf, uint32(len(data)))

				// 将子弹推入枪膛并击发
				conn.Write(append(lenBuf, data...))

				// 模拟真实人类的微小延迟，防止底层网卡缓冲区瞬间溢出熔断
				time.Sleep(5 * time.Millisecond)
			}
		}(i)
	}

	// 坐镇指挥部，等待所有兵力打空弹匣
	wg.Wait()

	elapsed := time.Since(startTime).Seconds()
	totalMsgs := NumClients * MsgPerClient
	qps := float64(totalMsgs) / elapsed

	log.Printf("\n==============================================")
	log.Printf("✅ [压测战报] 斩首行动结束！")
	log.Printf("-> 战场总耗时: %.2f 秒", elapsed)
	log.Printf("-> 成功轰炸弹药: %d 万条消息", totalMsgs)
	log.Printf("-> 🏆 极限吞吐量 (QPS): %.2f 条 / 秒", qps)
	log.Printf("==============================================")
}
