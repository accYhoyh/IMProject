CREATE DATABASE IF NOT EXISTS `im_db` DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE `im_db`;

-- [高并发优化点1: 载荷剥离]
-- 表1：消息载荷表 (Payload) - 只存一份真实的消息内容
CREATE TABLE `im_msg_content` (
  `msg_id` bigint(20) NOT NULL COMMENT '全局唯一消息ID (Snowflake)',
  `session_type` tinyint(4) NOT NULL,
  `msg_type` tinyint(4) NOT NULL,
  `content` blob NOT NULL COMMENT '真实消息体',
  `create_time` bigint(20) NOT NULL,
  PRIMARY KEY (`msg_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='消息内容表';

-- [高并发优化点2: 读写锁解耦与 B+ 树瘦身]
-- 表2：用户消息时间线 / 索引表 (Timeline) - A发给B，存两行记录！
CREATE TABLE `im_user_timeline` (
  `id` bigint(20) NOT NULL AUTO_INCREMENT,
  `owner_id` bigint(20) NOT NULL COMMENT '这条索引的归属人(A或B)',
  `seq` bigint(20) NOT NULL COMMENT '严格递增的序列号',
  `sender_id` bigint(20) NOT NULL COMMENT '发送方',
  `receiver_id` bigint(20) NOT NULL COMMENT '接收方',
  `msg_id` bigint(20) NOT NULL COMMENT '关联的内容ID',
  `create_time` bigint(20) NOT NULL,
  PRIMARY KEY (`id`),
  -- 核心：保证同一个用户的时间线 Seq 绝对唯一
  UNIQUE KEY `uk_owner_seq` (`owner_id`,`seq`) 
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='用户消息时间线表';