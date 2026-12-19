// Package loadbalance 提供服务实例的负载均衡策略。
package loadbalance

import "gorpc/internal/registry"

// LoadBalancer 定义负载均衡接口：从实例列表中选出一个实例。
type LoadBalancer interface {
	Select([]registry.Instance) registry.Instance
}
