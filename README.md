# GoRPC-Go

一个基于 Go 的手写 RPC 框架练习项目。下面是从零手敲本项目的推荐实现顺序，按依赖关系自底向上排列，每一步都给出验收点。

## 依赖关系速览
整个项目的包依赖如下，其中 `protocol` 依赖 `codec` 的压缩类型定义：
```
pkg/api            （纯类型，无依赖）
codec              （无内部依赖，protocol 依赖它）
protocol    ──────▶ codec
transport   ──────▶ protocol, codec
limiter            （独立）
breaker            （独立）
registry           （独立，只对外暴露 Instance）
loadbalance ──────▶ registry
server      ──────▶ handler, transport, protocol, codec, limiter
client      ──────▶ registry, loadbalance, limiter, breaker, transport, protocol, codec
cmd                 （胶水）
```
关键约束：`protocol` 需要 `codec.CompressionType`，所以**压缩类型枚举必须放在 codec 包里**，不能放 protocol，否则循环导入。

## 推荐顺序
### 第 0 步：地基
- `go.mod`：module 名 `gorpc`，go 版本。
- `pkg/api/arith.go`：先定义 `Args`、`Reply`、`Arith`。它不是框架的一部分，但后面每个测试都要用，先写好省得来回补。

### 第 1 步：codec（约 160 行，含压缩）
按 `codec.go → json.go → compress.go` 写。
- `codec.go:24` 的 `Register/New` 工厂 + `init()` 自注册模式是第一个要理解的点：包一被 import，JSON codec 就注册好了。
- `compress.go` 的 gzip 放在这里，是为了让 protocol 复用 `CompressionType`。

验收：写个临时 `_test.go`，`New(codec.JSON)` 后 Marshal/Unmarshal，再 gzip 往返一次。

### 第 2 步：protocol（线协议）
`header.go → message.go`。
- 帧格式：`[Magic 2B][headerLen 4B][bodyLen 4B][header JSON][body 压缩后]`，全大端。
- 注意 `Encode` 里 header 固定用 JSON 序列化、body 才按 `Compression` 压缩。
- `DecodeHeaderLen/DecodeBodyLen` 这两个函数是给 PacketBuffer 用的，**不要在这里读 `data[0:2]`**，调用方传的是 `buf[2:6]` 这种切片，一定看清偏移。

验收：手动构造一个 Message，Encode 后拆成「只给前半段 / 一次给完」两种输入测 Decode 的 `incomplete packet` 分支。

### 第 3 步：transport 的读端（粘包 + Future）
`tcp_connection.go → future.go`。
- `PacketBuffer` 是本项目最容易写错的地方：先校验不足 10 字节直接返回 nil，再按 headerLen/bodyLen 判断整包是否到齐，取走后 `pb.buf = pb.buf[totalLen:]` 滑动窗口。
- `Future` 用 `done chan struct{}` + `sync.Once` 语义（这里用 `close(done)`，重复 Done 会 panic，后面 client 的 `fail` 靠 CAS 保证只调一次）。
- `Future.codec` 目前写死 JSON（`future.go:21`），如果你以后要支持 protobuf，记得把它改成由外部传入——这是原代码的一个坑。

验收：用 `net.Pipe()` 造一对连接，开一个 goroutine 分多次 `Write` 一个消息的前 3 字节、中间 20 字节、剩余部分，另一个 goroutine `Read`，确认只返回一个完整 Message。

### 第 4 步：limiter（35 行，先写掉）
`token_bucket.go`。server 和 client 的构造函数都直接 new 了它，先写完可以避免后面到处打桩。注意它其实是「每秒重置的固定窗口」，不是严格令牌桶——先照写，理解即可。

### 第 5 步：server（反射分发）
顺序：`handler.go → options.go → server.go`。
- `handler.go:82` 的 `invoke` 是核心：net/rpc 风格 `func(*Req, *Reply) error`，用反射检查签名（2 入参都是指针、1 个 error 出参），`reflect.New` 造 req/reply，unmarshal body 到 req，call 完把 reply 序列化回去。
- `server.go:58` 的 `Handle` 是「一连接一 goroutine、串行处理」，代码注释自己也承认这是简化版。
- 响应必须带回 `RequestID`（`handler.go:61`），这是客户端做请求关联的唯一依据。

验收：不用 TCP，直接 `net.Pipe` + `server.Handle` + 手写的阻塞客户端，跑通一次 Add。注意 `Start()` 是阻塞的，测试里要 `go srv.Start()` 或直接调 `Handle`。

### 第 6 步：transport 的写端（请求关联 + 池）
`tcp_client.go → tcp_connection_pool.go`。
- `SendAsync` 的三件事：`nextSeq()` 生成 RequestID → `pending.Store(seq, future)` → 写连接；写失败要 `pending.Delete` 并 `fail(err)`。
- `readLoop` 收到响应后 `LoadAndDelete(seq)` 找到 Future 并 `Done`。
- `fail` 用 `CompareAndSwapInt32(&closed)` 保证只执行一次，把所有 pending 都置错。
- 池子：`Acquire` 未满就新建，满了轮询存活连接、顺手剔除死连接。

**这里是第一个端到端里程碑**：写一个临时 main，server 监听 `:9090`，客户端 `newTCPClient` 直连（不经过 registry），调一次 Add 打印结果。

### 第 7 步：registry（etcd）
`registry.go`。
- `Register`：Grant lease → Put with lease → KeepAlive 循环消费 channel。
- `Discover`：本地缓存未命中时才 `initService`，`Get` 一次全量 → 启动 `watch` goroutine 增量更新。缓存是 `map[service]map[addr]Instance`。
- `watch` 外层 for 是断线重连（sleep 1s 后重新 `Watch`）。

验收：本地起 etcd（`docker run -p 2379:2379 quay.io/coreos/etcd ...`），写个测试先注册再 Discover，然后把 etcd 里 key 删掉，确认缓存被 watch 更新。

### 第 8 步：loadbalance
`balancer.go → round_robin.go → random.go → weighted_rr.go`。
RR 最简单；权重轮询重点理解「每轮所有节点 `current += weight`，选中最大者再 `-= total`」的平滑算法。

### 第 9 步：breaker
`breaker.go`。状态机 Closed → Open → HalfOpen，半开只放一个探测请求（`halfOpenProbe`）。写完后可以写个单测手动驱动 `RecordFailure` 看状态迁移。

### 第 10 步：client（组装）
`options.go → client.go`。
`InvokeAsync` 的链路就是前面所有组件的串联：
`limiter.Allow → getAddr(lb+registry) → getBreaker → getPool(addr) → context timeout → Acquire → Marshal → 填 Header → SendAsync → OnComplete 回写熔断器`。
`Invoke` = `InvokeAsync` + `GetResultWithContext`。

### 第 11 步：cmd 和压测
`cmd/server1`、`cmd/client`，最后再看 `bench1/bench2`（它们会把整套组件压一遍，适合验证连接池/熔断在并发下是否正常）。

## 手敲时的建议
1. **每步结束都 `go build ./...` + 写一个同名 `_test.go`**，不要等全部写完再调。这个项目里 transport/protocol 的粘包和 Future 关联是最容易出并发 bug 的地方。
2. **用 git 按阶段提交**，出错时可以对照原实现（`git show`）而不是从头重读。
3. 先照抄、后改进。原实现有几处明显的遗留问题，建议**跑通后再动手修**，当作第二遍练习：
   - `Header.CodecType` 字段定义了但从未使用，客户端 `c.codec` 不传 option 时是 nil（`client.go:70` 会 panic）。
   - `Future` 写死 JSON 解码，与 protobuf codec 不兼容。
   - `Server.services` / `Server.conns` map 无锁，有数据竞争；`Handle` 里还有 `log.Println("测试一次")` 调试残留。
   - 服务端限流失败分支和正常分支都硬编码 gzip，其实小包不值得压。
   - `NewConnectionPool` 的 `maxIdle` 参数被忽略；`WeightedRR` 在实例数变化时直接返回空实例。
