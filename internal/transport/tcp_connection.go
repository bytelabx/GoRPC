// Package transport 提供 RPC 的传输层：TCP 连接的读写、粘包处理、
// 连接池以及异步请求的 Future 抽象。
package transport

import (
	"bufio"
	"gorpc/internal/protocol"
	"io"
	"net"
	"sync"
)

// BufferSize 是单次网络读缓冲大小。
const BufferSize = 4096

// PacketBuffer 是包缓冲区，用于把 TCP 字节流切分成完整的数据帧（处理粘包）。
type PacketBuffer struct {
	buf  []byte     // 待解析的字节
	lock sync.Mutex // 保护 buf 的并发访问
}

// Write 把新读到的字节追加到缓冲区。
func (pb *PacketBuffer) Write(data []byte) {
	pb.lock.Lock()
	pb.buf = append(pb.buf, data...)
	pb.lock.Unlock()
}

// Read 尝试从缓冲区取出一个完整帧；数据不足时返回 nil。
func (pb *PacketBuffer) Read() []byte {
	pb.lock.Lock()
	defer pb.lock.Unlock()

	// 最小包头长度校验
	if len(pb.buf) < 10 {
		return nil
	}

	headerLen := int(protocol.DecodeHeaderLen(pb.buf[2:6]))
	bodyLen := int(protocol.DecodeBodyLen(pb.buf[6:10]))
	totalLen := 10 + headerLen + bodyLen

	if len(pb.buf) < totalLen {
		return nil
	}

	packet := make([]byte, totalLen)
	copy(packet, pb.buf[:totalLen])

	// 移动窗口
	pb.buf = pb.buf[totalLen:]
	return packet
}

// TCPConnection 封装一条 TCP 连接及其读写缓冲。
type TCPConnection struct {
	conn   net.Conn
	reader *bufio.Reader
	buffer *PacketBuffer

	writeMu sync.Mutex // 串行化写操作
}

// 创建连接
func NewTCPConnection(conn net.Conn) *TCPConnection {
	return &TCPConnection{
		conn:   conn,
		reader: bufio.NewReaderSize(conn, BufferSize),
		buffer: &PacketBuffer{
			buf: make([]byte, 0, BufferSize*2),
		},
	}
}

// Read 阻塞读取一条完整消息：先从缓冲区取，不足则从网络读入。
func (tc *TCPConnection) Read() (*protocol.Message, error) {
	for {
		// 尝试从缓冲区取完整包
		if packet := tc.buffer.Read(); packet != nil {
			return protocol.Decode(packet)
		}

		tmp := make([]byte, BufferSize)
		n, err := tc.reader.Read(tmp)
		if err != nil {
			if err == io.EOF {
				return nil, err
			}
			return nil, err
		}

		if n > 0 {
			tc.buffer.Write(tmp[:n])
		}
	}
}

// Write 将消息编码为帧并完整写出。
func (tc *TCPConnection) Write(msg *protocol.Message) error {
	data, err := protocol.Encode(msg)
	if err != nil {
		return err
	}

	tc.writeMu.Lock()
	defer tc.writeMu.Unlock()

	total := 0
	for total < len(data) {
		n, err := tc.conn.Write(data[total:])
		if err != nil {
			return err
		}
		total += n
	}

	return nil
}

// Close 关闭连接；对 TCP 连接设置 Linger(0) 以立即释放（不等待 FIN）。
func (tc *TCPConnection) Close() error {
	if tcp, ok := tc.conn.(*net.TCPConn); ok {
		tcp.SetLinger(0)
	}
	return tc.conn.Close()
}

// RemoteAddr 返回对端地址字符串。
func (tc *TCPConnection) RemoteAddr() string {
	return tc.conn.RemoteAddr().String()
}
