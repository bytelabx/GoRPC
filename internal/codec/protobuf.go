package codec

import (
	"fmt"

	"google.golang.org/protobuf/proto"
)

// PROTO 是 Protobuf 编解码器在注册表中的类型标识。
const PROTO Type = 2

// protoCodec 基于 protobuf 实现编解码。
// 要求被序列化的对象实现 proto.Message 接口。
type protoCodec struct{}

// Marshal 将 proto.Message 序列化为二进制字节流。
func (p *protoCodec) Marshal(v interface{}) ([]byte, error) {
	msg, ok := v.(proto.Message)
	if !ok {
		return nil, fmt.Errorf("proto codec: not proto.Message")
	}
	return proto.Marshal(msg)
}

// Unmarshal 将二进制字节流反序列化到 proto.Message。
func (p *protoCodec) Unmarshal(data []byte, v interface{}) error {
	msg, ok := v.(proto.Message)
	if !ok {
		return fmt.Errorf("proto codec: not proto.Message")
	}
	return proto.Unmarshal(data, msg)
}

// init 在包加载时把 Protobuf codec 注册到工厂表。
func init() {
	Register(PROTO, func() Codec {
		return &protoCodec{}
	})
}
