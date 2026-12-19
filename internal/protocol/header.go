package protocol

import "gorpc/internal/codec"

// CodecType 编解码器类型
type CodecType byte

const (
	CodecTypeJSON CodecType = iota + 1
	CodecTypeProto
)

// Header 是 RPC 消息的协议头，与 Body 一起构成一次完整的调用或响应。
type Header struct {
	RequestID   uint64                // 请求唯一 ID，客户端据此把响应与 pending 请求关联
	ServiceName string                // 服务名，服务端据此路由到对应服务
	MethodName  string                // 方法名，服务端据此路由到具体方法
	Error       string                // 错误信息，非空表示该消息为错误响应
	CodecType   CodecType             // body 使用的编解码类型
	Compression codec.CompressionType // body 使用的压缩类型
}
