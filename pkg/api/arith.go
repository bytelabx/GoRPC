package api

// Args 是 Arith 服务的请求参数。
// 客户端会把它序列化成请求 body；服务端再反序列化回该类型后传给方法。
type Args struct {
	A int // 第一个操作数
	B int // 第二个操作数
}

// Args1 是 Arith2 服务的请求参数。
// 与 Args 结构不同，用于验证框架不依赖具体的参数类型。
type Args1 struct {
	A int // 第一个操作数
	B int // 第二个操作数
	C int // 第三个操作数
}

// Reply 是各服务方法共用的响应体。
// 服务端把计算结果写入 Result，再序列化回客户端。
type Reply struct {
	Result int // 计算结果
}

// Arith 是示例服务一。
// 方法签名遵循 net/rpc 风格：func(*请求, *响应) error，
// 服务端通过反射按方法名调用。
type Arith struct {
}

// Add 计算 A+B，结果写入 reply.Result。
func (a *Arith) Add(args *Args, reply *Reply) error {
	reply.Result = args.A + args.B
	// log.Println("Add result is ", reply.Result)
	return nil
}

// Mul 计算 A*B，结果写入 reply.Result。
func (a *Arith) Mul(args *Args, reply *Reply) error {
	reply.Result = args.A * args.B
	// log.Println("Add result is ", reply.Result)
	return nil
}

// Arith2 是示例服务二。
// 它与 Arith 的方法名相同但参数类型不同，
// 用于验证服务端按 ServiceName + MethodName 路由。
type Arith2 struct {
}

// Add 计算 A+B+C，结果写入 reply.Result。
func (a *Arith2) Add(args *Args1, reply *Reply) error {
	reply.Result = args.A + args.B + args.C
	// log.Println("Add result is ", reply.Result)
	return nil
}

// Mul 计算 A*B*C，结果写入 reply.Result。
func (a *Arith2) Mul(args *Args1, reply *Reply) error {
	reply.Result = args.A * args.B * args.C
	// log.Println("Add result is ", reply.Result)
	return nil
}
