package client

import (
	"gorpc/internal/codec"
	"gorpc/internal/loadbalance"
	"time"
)

// ClientOption 是客户端的可选配置函数，在 NewClient 时依次应用。
type ClientOption func(*Client) error

// WithClientCodec 设置请求体的编解码类型。
func WithClientCodec(t codec.Type) ClientOption {
	return func(c *Client) error {
		cc, err := codec.New(t)
		if err != nil {
			return err
		}
		c.codec = cc
		return nil
	}
}

// WithClientTimeout 设置单次调用超时时间。
func WithClientTimeout(d time.Duration) ClientOption {
	return func(c *Client) error {
		c.timeout = d
		return nil
	}
}

// WithClientLoadBalancer 自定义负载均衡策略。
func WithClientLoadBalancer(lb loadbalance.LoadBalancer) ClientOption {
	return func(c *Client) error {
		c.lb = lb
		return nil
	}
}
