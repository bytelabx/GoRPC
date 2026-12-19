package server

import "gorpc/internal/codec"

// HandleOption 是 Handler 的可选配置函数。
type HandleOption func(*Handler) error

// WithHandlerCodec 设置 Handler 使用的编解码类型。
func WithHandlerCodec(t codec.Type) HandleOption {
	return func(c *Handler) error {
		cc, err := codec.New(t)
		if err != nil {
			return err
		}
		c.codec = cc
		return nil
	}
}

// ServerOption 是 Server 的可选配置函数。
type ServerOption func(*Server) error

// WithServerCodec 设置 Server 使用的编解码类型。
func WithServerCodec(t codec.Type) ServerOption {
	return func(c *Server) error {
		cc, err := codec.New(t)
		if err != nil {
			return err
		}
		c.codec = cc
		return nil
	}
}
