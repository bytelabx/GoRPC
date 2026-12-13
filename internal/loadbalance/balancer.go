package loadbalance

import "gorpc/internal/registry"

type LoadBalancer interface {
	Select([]registry.Instance) registry.Instance
}
