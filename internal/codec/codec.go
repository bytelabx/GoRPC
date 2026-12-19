// Package codec 提供 RPC 消息体的编解码（序列化/反序列化）能力。
// 通过 Type 注册不同的编解码实现（如 JSON、Protobuf），
// 上层根据协议头中的类型字段动态创建对应的 codec 实例。
package codec

import (
	"fmt"
	"sync"
)

// Codec 定义编解码器接口。
// Marshal 将对象序列化为字节流，Unmarshal 将字节流反序列化回对象。
type Codec interface {
	Marshal(v interface{}) ([]byte, error)
	Unmarshal(data []byte, v interface{}) error
}

// Type 用于标识不同的编解码类型
type Type byte

// Factory 定义 codec 构造函数
type Factory func() Codec

// factories 保存已注册的编解码类型与对应构造函数。
// 使用读写锁保护：注册发生在 init 阶段，读取发生在每次请求编解码时。
var (
	mu        sync.RWMutex
	factories = make(map[Type]Factory)
)

// Register 注册一种编解码类型及其构造函数。
// 通常在包的 init 函数中调用；重复注册或传入 nil 工厂会 panic。
func Register(t Type, f Factory) {
	mu.Lock()
	defer mu.Unlock()

	if f == nil {
		panic("codec: factory is nil")
	}

	if _, exists := factories[t]; exists {
		panic(fmt.Sprintf("codec: type %d already registered", t))
	}

	factories[t] = f
}

// New 根据 Type 创建 codec 实例
func New(t Type) (Codec, error) {
	mu.RLock()
	defer mu.RUnlock()

	f, ok := factories[t]
	if !ok {
		return nil, fmt.Errorf("codec: type %d not registered", t)
	}

	return f(), nil
}
