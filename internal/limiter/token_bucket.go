// Package limiter 提供限流能力，目前为固定速率的令牌桶实现。
package limiter

import (
	"sync"
	"time"
)

// TokenBucket 是固定速率的令牌桶。
// 每秒把令牌数重置为 rate，Allow 消费一个令牌。
type TokenBucket struct {
	tokens int        // 当前剩余令牌数
	rate   int        // 每秒补充的令牌数
	mu     sync.Mutex // 保护 tokens 的并发访问
}

// NewTokenBucket 创建令牌桶，并启动后台协程每秒补满令牌。
func NewTokenBucket(rate int) *TokenBucket {
	tb := &TokenBucket{tokens: rate, rate: rate}
	go func() {
		for {
			time.Sleep(time.Second)
			tb.mu.Lock()
			tb.tokens = tb.rate
			tb.mu.Unlock()
		}
	}()
	return tb
}

// Allow 尝试消费一个令牌，成功返回 true，令牌耗尽返回 false。
func (tb *TokenBucket) Allow() bool {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	if tb.tokens > 0 {
		tb.tokens--
		return true
	}
	return false
}
