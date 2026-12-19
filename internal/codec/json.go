package codec

import "encoding/json"

// JSON 是 JSON 编解码器在注册表中的类型标识。
const JSON Type = 1

// jSONCodec 基于标准库 encoding/json 实现编解码。
type jSONCodec struct{}

// Marshal 将对象序列化为 JSON 字节流。
func (j *jSONCodec) Marshal(v interface{}) ([]byte, error) {
	return json.Marshal(v)
}

// Unmarshal 将 JSON 字节流反序列化到对象。
func (j *jSONCodec) Unmarshal(data []byte, v interface{}) error {
	return json.Unmarshal(data, v)
}

// init 在包加载时把 JSON codec 注册到工厂表。
func init() {
	Register(JSON, func() Codec {
		return &jSONCodec{}
	})
}
