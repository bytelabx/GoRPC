// Package client 提供 RPC 客户端，把服务发现、负载均衡、连接池、
// 限流与熔断串到同一条调用链路上，对上层暴露同步/异步两种调用方式。
package client

import (
	"context"
	"errors"
	"gorpc/internal/breaker"
	"gorpc/internal/codec"
	"gorpc/internal/limiter"
	"gorpc/internal/loadbalance"
	"gorpc/internal/protocol"
	"gorpc/internal/registry"
	"gorpc/internal/transport"
	"log"
	"sync"
	"time"
)

// Client 是 RPC 客户端，负责把一次调用转发到某个服务实例。
type Client struct {
	reg     *registry.Registry       // 服务注册中心，用于发现服务实例
	lb      loadbalance.LoadBalancer // 负载均衡策略
	limiter *limiter.TokenBucket     // 客户端限流器
	timeout time.Duration            // 单次调用超时时间
	codec   codec.Codec              // 请求体编解码器
	breaker sync.Map                 // key(service|addr) -> *CircuitBreaker，按实例维度熔断

	pools sync.Map // key(addr) -> *ConnectionPool，按地址复用连接池
}

// NewClient 创建客户端并应用可选配置项。
func NewClient(reg *registry.Registry, opts ...ClientOption) (*Client, error) {
	c := &Client{
		reg:     reg,
		lb:      &loadbalance.RoundRobin{},
		limiter: limiter.NewTokenBucket(10000),
		timeout: 5 * time.Second,
	}
	for _, opt := range opts {
		if err := opt(c); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// InvokeAsync 发起异步调用：限流 -> 服务发现 -> 熔断检查 ->
// 从连接池取连接 -> 编码并发送，返回 Future 供调用方等待结果。
func (c *Client) InvokeAsync(ctx context.Context, service string, method string, args interface{}) (*transport.Future, error) {

	if !c.limiter.Allow() {
		return nil, errors.New("rate limit exceeded")
	}

	addr, err := c.getAddr(service)
	if err != nil {
		return nil, err
	}
	br := c.getBreaker(service, addr)

	if !br.Allow() {
		return nil, errors.New("circuit breaker open")
	}

	pool := c.getPool(addr)

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}

	body, err := c.codec.Marshal(args)
	if err != nil {
		return nil, err
	}

	req := &protocol.Message{
		Header: &protocol.Header{
			ServiceName: service,
			MethodName:  method,
			Compression: codec.CompressionGzip,
		},
		Body: body,
	}
	future, err := conn.SendAsync(req)
	if err != nil {
		br.RecordFailure()
		return nil, err
	}

	future.OnComplete(func(err error) {
		if err != nil {
			br.RecordFailure()
		} else {
			br.RecordSuccess()
		}
	})

	return future, nil
}

// Invoke 同步调用 = 异步 + 等待，并把结果反序列化到 reply。
func (c *Client) Invoke(ctx context.Context, service string, method string, args interface{}, reply interface{}) error {

	future, err := c.InvokeAsync(ctx, service, method, args)
	if err != nil {
		return err
	}

	return future.GetResultWithContext(ctx, reply)
}

// getPool 按地址获取（或懒创建）连接池。
func (c *Client) getPool(addr string) *transport.ConnectionPool {
	if pool, ok := c.pools.Load(addr); ok {
		return pool.(*transport.ConnectionPool)
	}

	newPool := transport.NewConnectionPool(addr, 0, 1)
	actual, _ := c.pools.LoadOrStore(addr, newPool)
	return actual.(*transport.ConnectionPool)
}

// getAddr 从注册中心发现服务实例，并用负载均衡策略选出一个地址。
func (c *Client) getAddr(service string) (string, error) {
	if c.reg == nil {
		return "", errors.New("registry not configured")
	}

	instances, err := c.reg.Discover(service)
	if err != nil {
		return "", err
	}

	if len(instances) == 0 {
		return "", errors.New("no instance available")
	}

	instance := c.lb.Select(instances)
	log.Println("选择的地址为:", instance.Addr)
	return instance.Addr, nil
}

// Close 关闭客户端持有的所有连接池。
func (c *Client) Close() {
	c.pools.Range(func(key, value interface{}) bool {
		pool := value.(*transport.ConnectionPool)
		pool.Close()
		return true
	})
}

// getBreaker 按“服务+地址”维度获取（或懒创建）熔断器。
func (c *Client) getBreaker(service, addr string) *breaker.CircuitBreaker {

	key := service + "|" + addr

	if val, ok := c.breaker.Load(key); ok {
		return val.(*breaker.CircuitBreaker)
	}

	newBreaker := breaker.NewCircuitBreaker(
		10,
		0.6,           // 60% 错误率熔断
		5*time.Second, // 熔断 5 秒
	)

	actual, _ := c.breaker.LoadOrStore(key, newBreaker)

	return actual.(*breaker.CircuitBreaker)
}
