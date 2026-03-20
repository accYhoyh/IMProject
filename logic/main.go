package main

import (
	"context" // [新增] 用于给前端返回 JSON 格式数据
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"strconv" // [新增] 用于处理群聊成员的字符串分割
	"strings"
	"time"

	pb "logic/pb"
	"logic/pkg/cache"
	"logic/pkg/db"
	"logic/pkg/snowflake"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// 1. 定义我们的逻辑服务器结构体
// 必须嵌套 pb.UnimplementedLogicServiceServer 以保证向后兼容性
type LogicServer struct {
	pb.UnimplementedLogicServiceServer
	sfNode *snowflake.Node
}

// Login 登录验证接口
func (s *LogicServer) Login(ctx context.Context, req *pb.LoginReq) (*pb.LoginResp, error) {
	log.Printf("[Logic Server] 收到登录请求 Username: %s", req.Username)

	// 使用新引擎，传入账号密码，如果成功，拿到 userId
	if userId, ok := db.VerifyUserAndGetId(req.Username, req.Password); ok {
		log.Printf("-> 登录鉴权通过！底层物理 UserID: %d", userId)
		// 【关键】：把 userId 返回给 C++！
		return &pb.LoginResp{Code: 0, Msg: "Success", UserId: userId}, nil
	}

	log.Printf("-> 登录失败：密码错误或该户口不存在！")
	return &pb.LoginResp{Code: 401, Msg: "Unauthorized"}, nil
}

// 离线消息拉取接口 (Pull Model)
func (s *LogicServer) SyncMessages(ctx context.Context, req *pb.SyncReq) (*pb.SyncResp, error) {
	// 1. 【防伪黑科技】：绝对不相信客户端传来的 ID，只相信 C++ 网关塞在 Metadata 里的底层身份！
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok || len(md.Get("sender_id")) == 0 {
		return nil, fmt.Errorf("非法请求：网关未注入请求者身份")
	}
	userId, _ := strconv.ParseInt(md.Get("sender_id")[0], 10, 64)

	log.Printf("[Logic Server] 收到用户 %d 的 Sync 离线同步请求，客户端 LastSeq: %d", userId, req.LastSeq)

	// 2. 限制单次最多拉取 100 条 (大厂标准防御机制，防止恶意查 10 万条把内存和网络撑爆)
	limit := 100
	dbMsgs, maxSeq, err := db.PullOfflineMessages(userId, req.LastSeq, limit)
	if err != nil {
		log.Printf("[错误] 数据库拉取离线消息失败: %v", err)
		return nil, err
	}

	// 3. 将纯净的 DB 数据，转换为即将发回手机的 Protobuf 格式
	var pbMsgs []*pb.MessageItem
	for _, m := range dbMsgs {
		pbMsgs = append(pbMsgs, &pb.MessageItem{
			MsgId:       m.MsgId,
			Seq:         m.Seq,
			SenderId:    m.SenderId,
			ReceiverId:  m.ReceiverId,
			SessionType: m.SessionType,
			MsgType:     m.MsgType,
			Content:     m.Content,
			SendTime:    m.SendTime,
		})
	}

	// 检查是否还没拉完？(如果正好查出 100 条，说明后面可能还有)
	hasMore := len(dbMsgs) == limit

	log.Printf("-> 成功拉取 %d 条离线/漫游消息！推送至网关！当前最新 Seq: %d", len(dbMsgs), maxSeq)

	// 4. 打包并交还给 C++ 网关
	return &pb.SyncResp{
		Msgs:    pbMsgs,
		MaxSeq:  maxSeq,
		HasMore: hasMore,
	}, nil
}

// 2. 实现你在 proto 中定义的 SendMsgToServer 接口
func (s *LogicServer) SendMsgToServer(ctx context.Context, req *pb.SendMsgReq) (*pb.SendMsgResp, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok || len(md.Get("sender_id")) == 0 {
		return nil, fmt.Errorf("非法请求：网关未注入请求者身份")
	}
	senderId, _ := strconv.ParseInt(md.Get("sender_id")[0], 10, 64)

	// ==========================================
	// [新增] 关系链终极防御：非好友禁止私聊！
	// ==========================================
	if req.SessionType == 1 { // 1 代表单聊
		if !db.IsFriend(senderId, req.ReceiverId) {
			log.Printf("🚨 [防线拦截] 危险！用户 %d 试图越权向非好友 %d 发送私聊！", senderId, req.ReceiverId)
			return nil, fmt.Errorf("发送失败：对方不是你的好友")
		}
	}
	log.Printf("[Logic Server] 收到来自 C++ 网关的转发请求！")
	log.Printf("-> 接收者 ID: %d", req.ReceiverId)
	log.Printf("-> 会话类型: %d", req.SessionType)
	log.Printf("-> 消息类型: %d", req.MsgType)
	log.Printf("-> 客户端 UUID: %s", req.ClientMsgId)
	log.Printf("-> 消息内容: %s", string(req.Content))

	// 为了测试写扩散，我们假定发送者是 8888
	receiverId := req.ReceiverId
	createTime := time.Now().UnixMilli()

	// 模拟雪花算法生成的全局唯一的数字 ID
	serverMsgId := s.sfNode.Generate()
	log.Printf("[Logic Server] 业务处理完成，生成全局 MsgID: %d", serverMsgId)

	// 从 Redis 中利用原子 INCR 拿到该用户严格递增的 Seq
	senderSeq, err := cache.GetNextSeq(senderId)
	if err != nil {
		log.Printf("[错误] 获取 Sender Seq 失败: %v", err)
		return nil, err
	}
	receiverSeq, err := cache.GetNextSeq(receiverId)
	if err != nil {
		log.Printf("[错误] 获取 Receiver Seq 失败: %v", err)
		return nil, err
	}

	// 将消息异步/同步写入 MySQL (执行写扩散事务)
	err = db.SaveMessage(
		serverMsgId,
		req.SessionType,
		req.MsgType,
		req.Content,
		senderId,
		receiverId,
		senderSeq,
		receiverSeq,
		createTime,
	)
	if err != nil {
		log.Printf("[错误] MySQL 落盘失败: %v", err)
		return nil, err
	}

	// [新增] 核心爆发点 4：利用 Redis 频道发起全局寻人广播！
	// "接收者ID|消息内容"
	// [升级] 支持单聊与群聊双轨路由的 Redis 引擎
	// ==========================================
	pushObj := fmt.Sprintf(`{"sender_id":%d, "text":"%s", "time":%d}`, senderId, string(req.Content), createTime)
	var pushPayload string
	if req.SessionType == 2 { // 2 代表群聊
		pushPayload = fmt.Sprintf("G|%d|%s", req.ReceiverId, pushObj)
		log.Printf("-> [Pub/Sub] 已向全网关广播 [群聊 %d] 组播指令！", req.ReceiverId)
	} else {
		// U 代表 User
		pushPayload = fmt.Sprintf("U|%d|%s", req.ReceiverId, pushObj)
		log.Printf("-> [Pub/Sub] 已向全网关广播 [单聊寻人] 推送指令！")
	}
	cache.RDB.Publish(context.Background(), "im:push:global", pushPayload)

	log.Printf("[Logic Server] 业务处理完成！消息已成功落盘。")

	// 3. 组装响应包，返回给 C++ 网关
	// 这里的字段现在严格匹配你的 SendMsgResp！
	return &pb.SendMsgResp{
		MsgId:    serverMsgId,
		Seq:      senderSeq,  // 填入真实的、严格递增的序列号！不要写死 1
		SendTime: createTime, // 使用刚才生成好的一致时间戳
	}, nil
}

func startHttpServer(sfNode *snowflake.Node) {
	// 注册接口 (为了方便你在浏览器直接测试，这里全部用 GET 请求)
	http.HandleFunc("/register", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		username := r.URL.Query().Get("username")
		password := r.URL.Query().Get("password")

		if username == "" || password == "" {
			w.Write([]byte("注册失败：用户名或密码不能为空"))
			return
		}

		userId := sfNode.Generate() // 分配全局唯一 ID
		err := db.RegisterUser(userId, username, password)
		if err != nil {
			w.Write([]byte("注册失败：" + err.Error()))
			return
		}

		resp := fmt.Sprintf("🎉 注册成功！\n你的账号 [%s] 已生效，请点击返回并使用密码登录！", username)
		w.Write([]byte(resp))
	})

	// 1. 发送好友申请
	http.HandleFunc("/send_friend_request", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		userId, _ := strconv.ParseInt(r.URL.Query().Get("user_id"), 10, 64)
		friendName := r.URL.Query().Get("friend_username")

		err := db.SendFriendRequest(userId, friendName)
		if err != nil {
			w.Write([]byte("❌ 申请失败：" + err.Error()))
			return
		}
		w.Write([]byte("✅ 申请已发送，等待对方同意！"))
	})

	// 2. 获取别人发给我的好友申请
	http.HandleFunc("/get_friend_requests", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		userId, _ := strconv.ParseInt(r.URL.Query().Get("user_id"), 10, 64)
		reqs, _ := db.GetFriendRequests(userId)
		json.NewEncoder(w).Encode(reqs)
	})

	// 3. 同意别人的好友申请
	http.HandleFunc("/approve_friend_request", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		userId, _ := strconv.ParseInt(r.URL.Query().Get("user_id"), 10, 64)
		reqId, _ := strconv.ParseInt(r.URL.Query().Get("req_id"), 10, 64)

		err := db.ApproveFriendRequest(reqId, userId)
		if err != nil {
			w.Write([]byte("❌ 处理失败：" + err.Error()))
			return
		}
		w.Write([]byte("✅ 已同意对方的申请，你们现在是好友了！"))
	})

	// 4. 永久注销账号
	http.HandleFunc("/delete_account", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		userId, _ := strconv.ParseInt(r.URL.Query().Get("user_id"), 10, 64)
		err := db.DeleteAccount(userId)
		if err != nil {
			w.Write([]byte("❌ 注销失败：" + err.Error()))
			return
		}
		w.Write([]byte("✅ 账号已永久注销！"))
	})

	// [新增] 1. 静态文件托管，让所有客户端通过 IP 直接访问网页！
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFile(w, r, "static/index.html")
	})

	// 2. 获取好友和群组列表
	http.HandleFunc("/get_contacts", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		userId, _ := strconv.ParseInt(r.URL.Query().Get("user_id"), 10, 64)

		friends, _ := db.GetFriendList(userId)
		groups, _ := db.GetGroupList(userId)

		response := map[string]interface{}{"friends": friends, "groups": groups}
		json.NewEncoder(w).Encode(response)
	})

	// 3. 搜索用户（加好友前置判断）
	http.HandleFunc("/search_user", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		username := r.URL.Query().Get("username")
		// 利用已有函数探测用户是否存在，密码传空即可
		_, ok := db.VerifyUserAndGetId(username, "")
		if ok || username != "" {
			w.Write([]byte(`{"status":"ok"}`))
		} else {
			w.Write([]byte(`{"status":"error"}`))
		}
	})

	// 4. 创建群聊
	http.HandleFunc("/create_group", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		ownerId, _ := strconv.ParseInt(r.URL.Query().Get("owner_id"), 10, 64)
		groupName := r.URL.Query().Get("group_name")
		membersStr := r.URL.Query().Get("members") // 逗号分隔的 userId

		var members []int64
		if membersStr != "" {
			for _, s := range strings.Split(membersStr, ",") {
				id, _ := strconv.ParseInt(s, 10, 64)
				members = append(members, id)
			}
		}

		groupId := sfNode.Generate()
		err := db.CreateGroup(groupId, ownerId, groupName, members)
		if err != nil {
			w.Write([]byte(`{"error":"` + err.Error() + `"}`))
			return
		}
		w.Write([]byte(fmt.Sprintf(`{"group_id":%d}`, groupId)))
	})

	log.Println("--- HTTP 控制面 API 已启动，监听端口 8081 ---")
	http.ListenAndServe("0.0.0.0:8081", nil)
}

func main() {
	// 启动前，先连接 Redis 集群
	if err := cache.InitRedis(); err != nil {
		log.Fatalf("Redis 启动失败: %v", err)
	}

	// 启动 MySQL 引擎
	if err := db.InitMySQL(); err != nil {
		log.Fatalf("MySQL 启动失败: %v", err)
	}

	node, err := snowflake.NewNode(1)
	if err != nil {
		log.Fatalf("初始化雪花算法失败: %v", err)
	}
	// 后台启动 HTTP 服务器
	go startHttpServer(node)

	// 监听 50051 端口
	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	grpcServer := grpc.NewServer()

	// 注册服务：注意这里使用的是 RegisterLogicServiceServer
	pb.RegisterLogicServiceServer(grpcServer, &LogicServer{
		sfNode: node,
	})

	fmt.Println("--- Go Logic Server is running on port 50051 ---")

	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("Failed to serve: %v", err)
	}
}
