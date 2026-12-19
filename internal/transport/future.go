package transport

import (
	"context"
	"gorpc/internal/codec"
	"sync"
	"time"
)

// Future 表示一次尚未完成的异步请求。
// 发送方拿到 Future 后可通过 Wait/GetResult 阻塞等待结果，
// 或通过 OnComplete 注册回调、DoneChan 配合 select 非阻塞等待。
type Future struct {
	done  chan struct{} // 完成信号，close 表示结果已就绪
	res   []byte        // 响应 body（未反序列化）
	err   error         // 请求错误
	mu    sync.Mutex    // 保护 res/err 的读写
	codec codec.Codec   // 用于把 res 反序列化到 reply

	onComplete func(error) // 完成回调
}

// NewFuture 创建 Future，默认使用 JSON 编解码。
func NewFuture() *Future {
	c, _ := codec.New(codec.JSON)
	return &Future{
		done:  make(chan struct{}),
		codec: c,
	}
}

// Done 由响应处理协程调用，写入结果并触发完成信号与回调。
// 只能调用一次：重复调用会因 close 已关闭的 channel 而 panic。
func (f *Future) Done(res []byte, err error) {
	f.mu.Lock()
	f.res = res
	f.err = err
	f.mu.Unlock()

	if f.onComplete != nil {
		f.onComplete(err)
	}

	close(f.done)
}

// Wait 阻塞直到完成，返回原始响应 body 与错误。
func (f *Future) Wait() ([]byte, error) {
	<-f.done
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.res, f.err
}

// OnComplete 注册完成回调；需在 Done 触发前设置。
func (f *Future) OnComplete(fn func(error)) {
	f.onComplete = fn
}

// WaitWithContext 阻塞等待完成或上下文取消。
func (f *Future) WaitWithContext(ctx context.Context) ([]byte, error) {
	select {
	case <-f.done:
		return f.Wait()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// DoneChan 返回完成信号通道，供 select 使用。
func (f *Future) DoneChan() <-chan struct{} {
	return f.done
}

// GetResult 阻塞等待完成，并把响应 body 反序列化到 reply。
func (f *Future) GetResult(reply interface{}) error {
	<-f.done
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.err != nil {
		return f.err
	}

	return f.codec.Unmarshal(f.res, reply)
}

// GetResultWithContext 阻塞等待完成或上下文取消，再反序列化到 reply。
func (f *Future) GetResultWithContext(ctx context.Context, reply interface{}) error {
	select {
	case <-f.done:
		return f.GetResult(reply)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// IsDone 非阻塞地判断是否已完成。
func (f *Future) IsDone() bool {
	select {
	case <-f.done:
		return true
	default:
		return false
	}
}

// WaitWithTimeout 在指定超时时间内等待结果。
func (f *Future) WaitWithTimeout(timeout time.Duration) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return f.WaitWithContext(ctx)
}
