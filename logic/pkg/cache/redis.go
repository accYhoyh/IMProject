package cache

import (
	"context"
	"fmt"
	"log"

	"github.com/go-redis/redis/v8"
)

var (
	// RDB 是全局的 Redis 客户端连接池
	RDB *redis.Client
	// ctx 是 go-redis v8 强制要求的上下文
	ctx = context.Background()
)

// InitRedis 初始化 Redis 连接池
func InitRedis() error {
	RDB = redis.NewClient(&redis.Options{
		Addr:     "127.0.0.1:6379", // 本机 Redis 地址
		Password: "123456",         // 默认 123456 密码
		DB:       0,                // 使用 0 号数据库
		PoolSize: 100,              // 设定连接池大小，抗住高并发
	})

	// 测试连通性
	_, err := RDB.Ping(ctx).Result()
	if err != nil {
		return err
	}
	log.Println("[Cache] Redis 连接池初始化成功！")
	return nil
}

// GetNextSeq 核心原子操作：获取用户的下一个连续序列号
func GetNextSeq(userId int64) (int64, error) {
	// 键名设计规范：业务:实体:属性
	key := fmt.Sprintf("im:user:%d:seq", userId)

	// 执行原子的 INCR 命令。如果 key 不存在，Redis 会自动创建并返回 1
	seq, err := RDB.Incr(ctx, key).Result()
	if err != nil {
		return 0, fmt.Errorf("生成用户 Seq 失败: %w", err)
	}

	return seq, nil
}
