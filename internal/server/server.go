// Package server 提供 RPC 服务端：监听 TCP 连接，为每个连接起一个
// 处理协程，负责读帧、限流、按服务名/方法名反射调用并回写响应。
package server

import (
	"gorpc/internal/codec"
	"gorpc/internal/limiter"
	"gorpc/internal/protocol"
	"gorpc/internal/transport"
	"log"
	"net"
)

// Server 是 RPC 服务端。
type Server struct {
	addr     string                 // 监听地址
	services map[string]interface{} // 服务名 -> 服务实现对象
	limiter  *limiter.TokenBucket   // 服务端限流器
	listener net.Listener           // TCP 监听器
	handler  *Handler               // 反射调用处理器
	codec    codec.Codec            // 响应体编解码器

	conns   map[*transport.TCPConnection]struct{} // 当前活跃连接集合
	closing chan struct{}                         // 关闭信号
}

// mustNewHandler 创建默认的 Handler（JSON 编解码），失败直接 panic。
// 这里采用 must 风格简化初始化，因为默认配置不应失败。
func mustNewHandler() *Handler {
	h, err := NewHandler(nil, WithHandlerCodec(codec.JSON))
	if err != nil {
		panic(err)
	}
	return h
}

// NewServer 创建服务端并应用可选配置项。
func NewServer(addr string, opts ...ServerOption) (*Server, error) {
	s := &Server{
		addr:     addr,
		services: make(map[string]interface{}),
		limiter:  limiter.NewTokenBucket(10000),
		handler:  mustNewHandler(),
		conns:    make(map[*transport.TCPConnection]struct{}),
		closing:  make(chan struct{}),
	}

	for _, opt := range opts {
		if err := opt(s); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// Register 注册一个服务实现，供客户端按名称调用。
func (s *Server) Register(name string, service interface{}) {
	s.services[name] = service
}

// Handle 处理单条连接：串行地读请求、限流、处理、写响应。
// 单连接单协程串行模型，请求层面可以像 HTTP/1.1 一样复用连接；
// 但响应层面当前只顺序处理第一个请求，处理完才处理下一个。
// TODO: 后续需要以流的形式优化。
func (s *Server) Handle(conn *transport.TCPConnection) {
	defer conn.Close()
	log.Println("测试一次")
	for {
		// 读取请求
		msg, err := conn.Read()
		if err != nil {
			// 连接被关闭或出错，退出
			return
		}

		// 限流检查
		if !s.limiter.Allow() {
			resp := &protocol.Message{
				Header: &protocol.Header{
					RequestID:   msg.Header.RequestID,
					Error:       "rate limit exceeded",
					Compression: codec.CompressionGzip,
				},
			}
			conn.Write(resp)
			continue
		}
		// 处理请求
		s.handler.Process(conn, msg, s.services[msg.Header.ServiceName])
	}
}

// Start 开始监听并接收连接，为每个连接起一个协程处理。
func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	s.listener = ln

	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-s.closing:
				return nil
			default:
				continue
			}
		}

		tcpConn := transport.NewTCPConnection(conn)

		s.conns[tcpConn] = struct{}{}

		go func() {
			s.Handle(tcpConn)
			delete(s.conns, tcpConn)
		}()
	}

}

// Close 关闭监听器，停止接收新连接。
func (s *Server) Close() {
	if s.listener != nil {
		s.listener.Close()
	}
}

// Shutdown 优雅关闭：发送关闭信号、关闭监听器并关闭所有活跃连接。
func (s *Server) Shutdown() {
	close(s.closing)

	if s.listener != nil {
		s.listener.Close()
	}

	for conn := range s.conns {
		conn.Close()
	}

	log.Println("server shutdown complete")
}
