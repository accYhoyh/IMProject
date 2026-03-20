package db

import (
	"database/sql"
	"fmt"
	"log"

	_ "github.com/go-sql-driver/mysql" // 匿名导入，只执行 init() 注册驱动
)

var DB *sql.DB

// InitMySQL 初始化数据库连接池
func InitMySQL() error {
	// 【注意】请将下面的 root 和 123456 替换为你真实的 MySQL 账号和密码！
	dsn := "root:123456@tcp(127.0.0.1:3306)/im_db?charset=utf8mb4&parseTime=True&loc=Local"

	var err error
	DB, err = sql.Open("mysql", dsn)
	if err != nil {
		return err
	}

	// 配置连接池（你懂的，避免频繁的三次握手和资源耗尽）
	DB.SetMaxOpenConns(100) // 最大打开的连接数
	DB.SetMaxIdleConns(20)  // 最大空闲连接数

	if err := DB.Ping(); err != nil {
		return err
	}

	log.Println("[DB] MySQL 连接池初始化成功！")
	return nil
}

// SaveMessage 执行核心的“写扩散”事务
func SaveMessage(msgId int64, sessionType, msgType int32, content []byte, senderId, receiverId, senderSeq, receiverSeq, createTime int64) error {
	// 1. 开启事务
	tx, err := DB.Begin()
	if err != nil {
		return fmt.Errorf("开启事务失败: %v", err)
	}
	// 万一发生 panic 或者提前 return，确保事务回滚
	defer tx.Rollback()

	// 2. 插入消息载荷表 (只存 1 份)
	_, err = tx.Exec(
		"INSERT INTO im_msg_content (msg_id, session_type, msg_type, content, create_time) VALUES (?, ?, ?, ?, ?)",
		msgId, sessionType, msgType, content, createTime,
	)
	if err != nil {
		return fmt.Errorf("写入 payload 失败: %v", err)
	}

	// 3. 插入发送者的时间线索引
	_, err = tx.Exec(
		"INSERT INTO im_user_timeline (owner_id, seq, sender_id, receiver_id, msg_id, create_time) VALUES (?, ?, ?, ?, ?, ?)",
		senderId, senderSeq, senderId, receiverId, msgId, createTime,
	)
	if err != nil {
		return fmt.Errorf("写入 sender timeline 失败: %v", err)
	}

	// 4. 插入接收者的时间线索引
	_, err = tx.Exec(
		"INSERT INTO im_user_timeline (owner_id, seq, sender_id, receiver_id, msg_id, create_time) VALUES (?, ?, ?, ?, ?, ?)",
		receiverId, receiverSeq, senderId, receiverId, msgId, createTime,
	)
	if err != nil {
		return fmt.Errorf("写入 receiver timeline 失败: %v", err)
	}

	// 5. 极速提交事务！
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("提交事务失败: %v", err)
	}

	return nil
}

// ==========================================
// [新增] SyncMessage 结构体用于承载数据库联表查询的结果
// ==========================================
type SyncMessage struct {
	MsgId       int64
	Seq         int64
	SenderId    int64
	ReceiverId  int64
	SessionType int32
	MsgType     int32
	Content     []byte
	SendTime    int64
}

// PullOfflineMessages 执行 INNER JOIN，拉取大于 lastSeq 的增量消息！
func PullOfflineMessages(ownerId int64, lastSeq int64, limit int) ([]SyncMessage, int64, error) {
	// 顺着轻量级的 timeline 索引表，去 content 表里精准捞出真正的消息体
	query := `
		SELECT t.msg_id, t.seq, t.sender_id, t.receiver_id, 
		       c.session_type, c.msg_type, c.content, c.create_time
		FROM im_user_timeline t
		INNER JOIN im_msg_content c ON t.msg_id = c.msg_id
		WHERE t.owner_id = ? AND t.seq > ?
		ORDER BY t.seq ASC
		LIMIT ?
	`

	rows, err := DB.Query(query, ownerId, lastSeq, limit)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	var msgs []SyncMessage
	var maxSeq int64 = lastSeq // 记录本次拉取到的最大 Seq

	for rows.Next() {
		var msg SyncMessage
		err := rows.Scan(
			&msg.MsgId, &msg.Seq, &msg.SenderId, &msg.ReceiverId,
			&msg.SessionType, &msg.MsgType, &msg.Content, &msg.SendTime,
		)
		if err != nil {
			return nil, 0, err
		}
		msgs = append(msgs, msg)

		// 动态推高当前用户的最高时序
		if msg.Seq > maxSeq {
			maxSeq = msg.Seq
		}
	}

	return msgs, maxSeq, nil
}

// 1. 注册新用户
func RegisterUser(userId int64, username, password string) error {
	// 先去数据库查一下，这个用户名存在吗？
	var count int
	err := DB.QueryRow("SELECT COUNT(*) FROM im_users WHERE username = ?", username).Scan(&count)
	if err != nil {
		return fmt.Errorf("数据库查询异常: %v", err)
	}
	if count > 0 {
		return fmt.Errorf("用户名 [%s] 已被抢占，请换一个更酷的名字吧！", username)
	}

	// 如果没人用，再执行写入
	_, err = DB.Exec("INSERT INTO im_users (user_id, username, password) VALUES (?, ?, ?)", userId, username, password)
	return err
}

// 2. 真实登录校验 (不仅校验密码，还要把底层的物理 ID 挖出来)
func VerifyUserAndGetId(username, password string) (int64, bool) {
	var dbPwd string
	var userId int64
	// 通过 username 查出真实的 user_id 和 密码
	err := DB.QueryRow("SELECT user_id, password FROM im_users WHERE username = ?", username).Scan(&userId, &dbPwd)
	if err != nil {
		return 0, false // 查不到此人
	}
	return userId, dbPwd == password
}

// 3. 通过用户名添加好友 (实现双向奔赴)
func AddFriendByUsername(userId int64, friendUsername string) error {
	var friendId int64
	// 先查出好友的底层物理 ID
	err := DB.QueryRow("SELECT user_id FROM im_users WHERE username = ?", friendUsername).Scan(&friendId)
	if err != nil {
		return fmt.Errorf("查无此人，请检查用户名")
	}

	// INSERT IGNORE 防止重复添加好友报错，直接双向写入！
	_, err = DB.Exec("INSERT IGNORE INTO im_friends (user_id, friend_id) VALUES (?, ?), (?, ?)",
		userId, friendId, friendId, userId)
	return err
}

// 4. 终极鉴权：判断是否为好友
func IsFriend(userId, friendId int64) bool {
	var count int
	err := DB.QueryRow("SELECT COUNT(*) FROM im_friends WHERE user_id = ? AND friend_id = ?", userId, friendId).Scan(&count)

	// 【关键修复】：增加对 err 的处理，满足 Go 编译器的洁癖
	if err != nil {
		log.Printf("[DB警告] 查询好友关系失败: %v", err)
		return false // 查数据库都报错了，直接视为非好友，拒绝放行！
	}

	return count > 0
}

// 前端 UI 所需的查询与群组功能

type UserInfo struct {
	UserId   int64  `json:"user_id"`
	Username string `json:"username"`
}

type GroupInfo struct {
	GroupId   int64  `json:"group_id"`
	GroupName string `json:"group_name"`
}

// 5. 获取好友列表
func GetFriendList(userId int64) ([]UserInfo, error) {
	rows, err := DB.Query(`
		SELECT u.user_id, u.username 
		FROM im_friends f 
		INNER JOIN im_users u ON f.friend_id = u.user_id 
		WHERE f.user_id = ?`, userId)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var friends []UserInfo
	for rows.Next() {
		var u UserInfo
		if err := rows.Scan(&u.UserId, &u.Username); err == nil {
			friends = append(friends, u)
		}
	}
	return friends, nil
}

// 6. 获取加入的群聊列表
func GetGroupList(userId int64) ([]GroupInfo, error) {
	rows, err := DB.Query(`
		SELECT g.group_id, g.group_name 
		FROM im_group_members m 
		INNER JOIN im_groups g ON m.group_id = g.group_id 
		WHERE m.user_id = ?`, userId)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var groups []GroupInfo
	for rows.Next() {
		var g GroupInfo
		if err := rows.Scan(&g.GroupId, &g.GroupName); err == nil {
			groups = append(groups, g)
		}
	}
	return groups, nil
}

// 7. 创建群聊
func CreateGroup(groupId, ownerId int64, groupName string, memberIds []int64) error {
	tx, err := DB.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	_, err = tx.Exec("INSERT INTO im_groups (group_id, owner_id, group_name) VALUES (?, ?, ?)", groupId, ownerId, groupName)
	if err != nil {
		return err
	}

	// 群主自己先加进去
	memberIds = append(memberIds, ownerId)
	for _, uid := range memberIds {
		_, err = tx.Exec("INSERT IGNORE INTO im_group_members (group_id, user_id) VALUES (?, ?)", groupId, uid)
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

// ==========================================
// [新增] 好友申请与账号注销系统
// ==========================================

// 发送好友申请
func SendFriendRequest(senderId int64, friendUsername string) error {
	var receiverId int64
	err := DB.QueryRow("SELECT user_id FROM im_users WHERE username = ?", friendUsername).Scan(&receiverId)
	if err != nil {
		return fmt.Errorf("查无此账号，请检查输入是否正确")
	}
	if senderId == receiverId {
		return fmt.Errorf("不能添加自己为好友")
	}
	if IsFriend(senderId, receiverId) {
		return fmt.Errorf("你们已经是好友了")
	}

	// 插入申请记录 (状态 0 = 待审批)
	_, err = DB.Exec("INSERT IGNORE INTO im_friend_requests (sender_id, receiver_id, status) VALUES (?, ?, 0)", senderId, receiverId)
	return err
}

// 存放给前端返回的申请数据格式
type FriendRequestInfo struct {
	ReqId          int64  `json:"req_id"`
	SenderUsername string `json:"sender_username"`
}

// 获取待处理的好友申请列表
func GetFriendRequests(userId int64) ([]FriendRequestInfo, error) {
	rows, err := DB.Query(`
		SELECT r.id, u.username 
		FROM im_friend_requests r 
		INNER JOIN im_users u ON r.sender_id = u.user_id 
		WHERE r.receiver_id = ? AND r.status = 0`, userId)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var reqs []FriendRequestInfo
	for rows.Next() {
		var req FriendRequestInfo
		if err := rows.Scan(&req.ReqId, &req.SenderUsername); err == nil {
			reqs = append(reqs, req)
		}
	}
	return reqs, nil
}

// 同意好友申请
func ApproveFriendRequest(reqId, receiverId int64) error {
	tx, err := DB.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var senderId int64
	err = tx.QueryRow("SELECT sender_id FROM im_friend_requests WHERE id = ? AND receiver_id = ? AND status = 0", reqId, receiverId).Scan(&senderId)
	if err != nil {
		return fmt.Errorf("申请不存在或已处理")
	}

	// 更新申请状态为已同意
	_, err = tx.Exec("UPDATE im_friend_requests SET status = 1 WHERE id = ?", reqId)
	if err != nil {
		return err
	}

	// 互加好友：双向插入好友关系表！
	_, err = tx.Exec("INSERT IGNORE INTO im_friends (user_id, friend_id) VALUES (?, ?), (?, ?)", senderId, receiverId, receiverId, senderId)
	if err != nil {
		return err
	}

	return tx.Commit()
}

// 注销（永久删除）账号
func DeleteAccount(userId int64) error {
	tx, err := DB.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// 彻底清除该用户在所有表中的物理痕迹
	tx.Exec("DELETE FROM im_users WHERE user_id = ?", userId)
	tx.Exec("DELETE FROM im_friends WHERE user_id = ? OR friend_id = ?", userId, userId)
	tx.Exec("DELETE FROM im_group_members WHERE user_id = ?", userId)
	tx.Exec("DELETE FROM im_friend_requests WHERE sender_id = ? OR receiver_id = ?", userId, userId)

	return tx.Commit()
}
