package loadbalance

import (
	"gorpc/internal/registry"
	"sync/atomic"
)

// RoundRobin 轮询负载均衡：每次调用按顺序选取下一个实例。
// 使用原子自增保证并发安全，无需加锁。
type RoundRobin struct {
	idx uint64 // 已分配次数计数，取模后得到实例下标
}

// NewRR 创建轮询负载均衡器。
func NewRR() *RoundRobin {
	r := &RoundRobin{}
	return r
}

// Select 按轮询顺序返回下一个实例。
// 注意：调用方需保证 list 非空，否则会因除零触发 panic。
func (r *RoundRobin) Select(list []registry.Instance) registry.Instance {
	i := atomic.AddUint64(&r.idx, 1)
	return list[i%uint64(len(list))]
}
