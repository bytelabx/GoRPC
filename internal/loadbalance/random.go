package loadbalance

import (
	"gorpc/internal/registry"
	"math/rand"
	"sync"
	"time"
)

// Random 随机负载均衡：每次从实例列表中等概率选出一个实例。
type Random struct {
	r *rand.Rand // 随机数发生器
	m sync.Mutex // 保护 r，rand.Rand 非并发安全
}

// NewRandom 创建随机负载均衡器。
func NewRandom() *Random {
	return &Random{
		r: rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

// Select 从列表中随机选出一个实例；列表为空时返回零值实例。
func (r *Random) Select(list []registry.Instance) registry.Instance {
	if len(list) == 0 {
		return registry.Instance{}
	}

	r.m.Lock()
	defer r.m.Unlock()
	return list[r.r.Intn(len(list))]
}
