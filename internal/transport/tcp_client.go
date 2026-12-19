package transport

import (
	"errors"
	"gorpc/internal/protocol"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// TCPClient 表示到服务端的一条 TCP 连接（客户端视角）。
// 通过 RequestID 把响应与 pending 请求关联，支持并发发送多个请求。
type TCPClient struct {
	conn *TCPConnection // 底层连接
	addr string         // 目标地址

	writeMu sync.Mutex // 串行化写操作
	seq     uint64     // 请求序号发生器

	pending sync.Map // seq -> *Future，等待响应的请求

	closed int32 // 原子标志：1 表示连接已关闭
}

// newTCPClient 建立到 addr 的 TCP 连接并启动读协程。
func newTCPClient(addr string) (*TCPClient, error) {
	rawConn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, err
	}

	c := &TCPClient{
		conn: NewTCPConnection(rawConn),
		addr: addr,
	}

	go c.readLoop()
	return c, nil
}

// nextSeq 生成下一个请求序号。
func (c *TCPClient) nextSeq() uint64 {
	return atomic.AddUint64(&c.seq, 1)
}

// SendAsync 异步发送请求，返回对应的 Future。
// 写入失败时失败所有 pending 请求并关闭连接。
func (c *TCPClient) SendAsync(msg *protocol.Message) (*Future, error) {
	if atomic.LoadInt32(&c.closed) == 1 {
		return nil, errors.New("connection closed")
	}

	seq := c.nextSeq()
	msg.Header.RequestID = seq

	future := NewFuture()
	c.pending.Store(seq, future)

	c.writeMu.Lock()
	err := c.conn.Write(msg)
	c.writeMu.Unlock()

	if err != nil {
		c.pending.Delete(seq)
		c.fail(err) // 关键：write 失败也要彻底杀死连接(解决之前连接bug)
		return nil, err
	}

	return future, nil
}

// readLoop 循环读取响应，按 RequestID 匹配 pending 请求并完成对应 Future。
func (c *TCPClient) readLoop() {
	for {
		msg, err := c.conn.Read()
		if err != nil {
			c.fail(err)
			return
		}

		seq := msg.Header.RequestID

		val, ok := c.pending.LoadAndDelete(seq)
		if !ok {
			continue
		}

		future := val.(*Future)

		if msg.Header.Error != "" {
			future.Done(nil, errors.New(msg.Header.Error))
		} else {
			future.Done(msg.Body, nil)
		}
	}
}

// fail 幂等地关闭连接并失败所有 pending 请求。
func (c *TCPClient) fail(err error) {
	if !atomic.CompareAndSwapInt32(&c.closed, 0, 1) {
		return
	}

	// 关闭底层连接
	// log.Println("底层连接被关闭")
	_ = c.conn.Close()

	// 失败所有 pending
	c.pending.Range(func(key, value interface{}) bool {
		future := value.(*Future)
		future.Done(nil, err)
		c.pending.Delete(key)
		return true
	})
}

// Close 幂等地关闭连接。
func (c *TCPClient) Close() error {
	if !atomic.CompareAndSwapInt32(&c.closed, 0, 1) {
		return nil
	}
	return c.conn.Close()
}
