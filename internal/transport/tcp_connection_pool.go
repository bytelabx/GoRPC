package transport

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

// ErrPoolClosed 表示连接池已关闭。
var ErrPoolClosed = errors.New("connection pool closed")

// ConnectionPool 是到某个地址的连接池，按轮询复用连接。
type ConnectionPool struct {
	addr string // 目标地址

	maxActive int // 最大活跃连接数

	conns []*TCPClient // 池中连接
	mu    sync.Mutex   // 保护 conns/closed/next

	closed bool // 池是否已关闭
	next   int  // 轮询起始下标
}

// NewConnectionPool 创建连接池；maxIdle 当前未使用，仅保留参数位。
func NewConnectionPool(addr string, maxIdle, maxActive int) *ConnectionPool {
	return &ConnectionPool{
		addr:      addr,
		maxActive: maxActive,
		conns:     make([]*TCPClient, 0, maxActive),
	}
}

// Acquire 获取一个可用连接：优先复用，未满则新建，死亡连接会被剔除。
func (p *ConnectionPool) Acquire(ctx context.Context) (*TCPClient, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return nil, ErrPoolClosed
	}

	// 如果没满，直接创建
	if len(p.conns) < p.maxActive {
		conn, err := newTCPClient(p.addr)
		if err != nil {
			return nil, err
		}
		p.conns = append(p.conns, conn)
		return conn, nil
	}

	// 轮询
	for i := 0; i < len(p.conns); i++ {
		idx := (p.next + i) % len(p.conns)
		conn := p.conns[idx]

		if atomic.LoadInt32(&conn.closed) == 0 {
			p.next = (idx + 1) % len(p.conns)
			return conn, nil
		}

		// 删除死亡连接
		p.conns = append(p.conns[:idx], p.conns[idx+1:]...)
		if len(p.conns) == 0 {
			break
		}
	}

	// 如果全死了，重新建
	conn, err := newTCPClient(p.addr)
	if err != nil {
		return nil, err
	}

	p.conns = append(p.conns, conn)
	return conn, nil
}

// Close 关闭连接池并关闭其中所有连接。
func (p *ConnectionPool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return
	}
	p.closed = true

	for _, conn := range p.conns {
		conn.Close()
	}
}
