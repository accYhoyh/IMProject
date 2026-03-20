package snowflake

import (
	"errors"
	"sync"
	"time"
)

const (
	// 1. 核心常量定义
	epoch    = int64(1767196800000) // 起始时间戳 (例如：2026-01-01 00:00:00)，节省位数
	nodeBits = uint8(10)            // 机器 ID 所占的位数 (最多支持 1024 台服务器)
	stepBits = uint8(12)            // 序列号所占的位数 (每台机器每毫秒最多产生 4096 个 ID)

	nodeMax  = int64(-1 ^ (-1 << nodeBits)) // 机器 ID 的最大值 (1023)
	stepMask = int64(-1 ^ (-1 << stepBits)) // 序列号的掩码 (4095)

	timeShift = nodeBits + stepBits // 时间戳向左移 22 位
	nodeShift = stepBits            // 机器 ID 向左移 12 位
)

// Node 核心结构体
type Node struct {
	mu        sync.Mutex // 互斥锁，保证并发安全
	timestamp int64      // 记录上一次生成 ID 的时间戳
	node      int64      // 当前机器的 ID
	step      int64      // 毫秒内的序列号
}

// NewNode 实例化一个雪花算法节点
func NewNode(node int64) (*Node, error) {
	if node < 0 || node > nodeMax {
		return nil, errors.New("机器 ID 必须在 0 到 1023 之间")
	}
	return &Node{
		timestamp: 0,
		node:      node,
		step:      0,
	}, nil
}

// Generate 生成一个 64 位的全局唯一 ID [核心逻辑]
func (n *Node) Generate() int64 {
	n.mu.Lock()
	defer n.mu.Unlock()

	// 获取当前时间的毫秒数
	now := time.Now().UnixNano() / 1000000

	if n.timestamp == now {
		// 如果是在同一毫秒内并发调用，序列号 +1
		n.step = (n.step + 1) & stepMask
		if n.step == 0 {
			// 如果序列号溢出 (超过 4095)，死循环等待下一毫秒！
			for now <= n.timestamp {
				now = time.Now().UnixNano() / 1000000
			}
		}
	} else {
		// 如果时间跨越到了下一毫秒，序列号清零
		n.step = 0
	}

	n.timestamp = now

	// 终极位运算：将三个部分强行拼装成一个 64 位整数！
	id := ((now - epoch) << timeShift) |
		(n.node << nodeShift) |
		(n.step)

	return id
}
