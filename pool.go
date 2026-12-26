package reuse

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"
)

// ErrPoolExhausted 表示资源池中的资源数已达 maxActive 上限，且未开启等待
// （WithWait(false)），此时无法再分配新的资源。
var ErrPoolExhausted = errors.New("connection pool exhausted")

// ErrClosedPool 表示资源池已被 Close 关闭，此时调用 Get 获取资源会失败。
var ErrClosedPool = errors.New("pool already closed")

type options struct {
	// 池中空闲资源的最大数量。
	maxIdle int

	// 池中同时存在的资源的最大数量。
	// 为 0 时表示不限制资源数量。
	maxActive int

	// 资源空闲超过该时长后被关闭。为 0 时空闲资源不会被关闭。
	// 该时长应设置为小于服务端的超时时间。
	idleTimeout time.Duration

	// wait 为 true 且池中资源数达到 maxActive 上限时，Get() 会等待资源
	// 归还到池中后再返回。
	wait bool

	// 存活时间超过该时长的资源会被关闭。为 0 时不按资源存活时长关闭资源。
	maxLifetime time.Duration
}

type Option func(opts *options)

// WithMaxIdle 设置池中保留的空闲资源数量上限。
// 默认值为 0，表示归还的资源会被立即关闭，池中不保留空闲资源；
// 需要复用资源时需显式设置该值。
func WithMaxIdle(idle int) Option {
	return func(opts *options) {
		opts.maxIdle = idle
	}
}

func WithMaxActive(active int) Option {
	return func(opts *options) {
		opts.maxActive = active
	}
}

func WithIdleTimeout(timeout time.Duration) Option {
	return func(opts *options) {
		opts.idleTimeout = timeout
	}
}

func WithWait(wait bool) Option {
	return func(opts *options) {
		opts.wait = wait
	}
}

func WithMaxLifetime(lifetime time.Duration) Option {
	return func(opts *options) {
		opts.maxLifetime = lifetime
	}
}

type Pool[T io.Closer] struct {
	*options

	// newResource 由应用提供，用于创建并配置资源。
	newResource func(ctx context.Context) (T, error)

	// TestOnBorrow 是可选的应用侧函数，用于在空闲资源被应用再次使用前
	// 检查其健康状态。参数 t 是该资源归还到池中的时间。函数返回错误时，
	// 该资源会被关闭。
	TestOnBorrow func(resource T, t time.Time) error

	mu       sync.Mutex    // mu 保护以下字段
	closed   bool          // 资源池关闭后置为 true
	active   int           // 池中已打开的资源数
	initOnce sync.Once     // 通道只初始化一次
	ch       chan struct{} // wait 为 true 时限制池中打开的资源数
	idle     idleList[T]   // 空闲资源
}

// New 创建一个资源池。
func New[T io.Closer](newResource func(ctx context.Context) (T, error), opts ...Option) *Pool[T] {
	var pool = &Pool[T]{}
	pool.newResource = newResource
	pool.options = &options{}
	for _, opt := range opts {
		if opt != nil {
			opt(pool.options)
		}
	}
	return pool
}

// Get 使用给定的 context 获取一个资源。
//
// context 必须非 nil。如果在获取资源完成前 context 过期，将返回错误；
// context 过期不会影响已经返回的资源。
//
// 如果返回错误，则必须关闭返回的资源。
func (p *Pool[T]) Get(ctx context.Context) (*Element[T], error) {
	// 等待池中出现空闲资源。
	if err := p.waitVacant(ctx); err != nil {
		return nil, err
	}

	p.mu.Lock()

	// 只有需要比较时间时才读取时钟：没有空闲资源时也不用清理。
	var now time.Time
	if (p.idleTimeout > 0 && p.idle.count > 0) || (p.maxLifetime > 0 && p.idle.front != nil) {
		now = time.Now()
	}

	// 清理空闲链表尾部已过期的资源。
	if p.idleTimeout > 0 && p.idle.count > 0 {
		n := p.idle.count
		for i := 0; i < n && p.idle.back != nil && p.idle.back.updated.Add(p.idleTimeout).Before(now); i++ {
			elem := p.idle.back
			p.idle.popBack()
			p.mu.Unlock()
			_ = elem.resource.Close()
			p.mu.Lock()
			p.active--
		}
	}

	// 从空闲链表头部取出空闲资源。
	for p.idle.front != nil {
		elem := p.idle.front
		p.idle.popFront()
		// 复用空闲资源时重置归还标记，允许本次使用结束后再次归还。
		elem.released = false
		p.mu.Unlock()
		if (p.TestOnBorrow == nil || p.TestOnBorrow(elem.resource, elem.updated) == nil) &&
			(p.maxLifetime == 0 || now.Sub(elem.created) < p.maxLifetime) {
			return elem, nil
		}
		_ = elem.resource.Close()
		p.mu.Lock()
		p.active--
	}

	// 创建新资源前先判断资源池是否已关闭。
	if p.closed {
		p.mu.Unlock()
		return nil, ErrClosedPool
	}

	// 处理 wait == false 时的资源数上限。
	if !p.wait && p.maxActive > 0 && p.active >= p.maxActive {
		p.mu.Unlock()
		return nil, ErrPoolExhausted
	}

	p.active++
	p.mu.Unlock()
	resource, err := p.newResource(ctx)
	if err != nil {
		p.mu.Lock()
		p.active--
		if p.ch != nil && !p.closed {
			p.ch <- struct{}{}
		}
		p.mu.Unlock()
		return nil, err
	}
	elem := &Element[T]{pool: p, resource: resource}
	if p.maxLifetime > 0 {
		// 只有 maxLifetime 生效时才需要记录创建时间。
		elem.created = time.Now()
	}
	return elem, nil
}

// ActiveCount 返回池中资源的数量，包含空闲资源和正在使用的资源。
func (p *Pool[T]) ActiveCount() int {
	p.mu.Lock()
	active := p.active
	p.mu.Unlock()
	return active
}

// IdleCount 返回池中空闲资源的数量。
func (p *Pool[T]) IdleCount() int {
	p.mu.Lock()
	idle := p.idle.count
	p.mu.Unlock()
	return idle
}

// Close 关闭资源池，并释放其占用的资源。
func (p *Pool[T]) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	p.active -= p.idle.count
	elem := p.idle.front
	p.idle.count = 0
	p.idle.front, p.idle.back = nil, nil
	if p.ch != nil {
		close(p.ch)
	}
	p.mu.Unlock()

	var err error
	for ; elem != nil; elem = elem.next {
		if nErr := elem.resource.Close(); nErr != nil {
			err = nErr
		}
	}
	return err
}

func (p *Pool[T]) lazyInit() {
	p.initOnce.Do(func() {
		p.ch = make(chan struct{}, p.maxActive)
		if p.closed {
			close(p.ch)
		} else {
			for i := 0; i < p.maxActive; i++ {
				p.ch <- struct{}{}
			}
		}
	})
}

// waitVacant 在启用等待且资源数受限时，等待池中出现空闲资源，否则立即返回。
// 如果在此之前 context 过期，将返回错误。
func (p *Pool[T]) waitVacant(ctx context.Context) error {
	if !p.wait || p.maxActive <= 0 {
		// 不等待或没有资源数上限。
		return nil
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return ErrClosedPool
	}
	// 在锁内完成通道初始化，避免与 Close 并发时出现重复关闭或向已关闭通道发送。
	p.lazyInit()
	ch := p.ch
	p.mu.Unlock()

	select {
	case <-ch:
		// 等待期间还需要再判断 context 是否已过期，
		// 因为多个 case 同时就绪时 `select` 会随机选择一个。
		select {
		case <-ctx.Done():
			// 归还令牌前需在锁内判断资源池是否已关闭，
			// 避免向已关闭的通道发送导致 panic。
			p.mu.Lock()
			if !p.closed {
				ch <- struct{}{}
			}
			p.mu.Unlock()
			return ctx.Err()
		default:
		}
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

func (p *Pool[T]) put(elem *Element[T], forceClose bool) error {
	p.mu.Lock()
	// 同一个资源只能归还一次，重复归还会破坏空闲链表和资源数统计。
	if elem.released {
		p.mu.Unlock()
		return nil
	}
	elem.released = true
	if !p.closed && !forceClose {
		if p.idleTimeout > 0 || p.TestOnBorrow != nil {
			// 只有 idleTimeout 和 TestOnBorrow 会用到归还时间，避免无谓的时钟读取。
			elem.updated = time.Now()
		}
		p.idle.pushFront(elem)
		if p.idle.count > p.maxIdle {
			elem = p.idle.back
			p.idle.popBack()
		} else {
			elem = nil
		}
	}

	var err error
	if elem != nil {
		p.mu.Unlock()
		err = elem.resource.Close()
		p.mu.Lock()
		p.active--
	}

	if p.ch != nil && !p.closed {
		p.ch <- struct{}{}
	}
	p.mu.Unlock()
	return err
}

type idleList[T io.Closer] struct {
	count       int
	front, back *Element[T]
}

func (l *idleList[T]) pushFront(elem *Element[T]) {
	elem.next = l.front
	elem.prev = nil
	if l.count == 0 {
		l.back = elem
	} else {
		l.front.prev = elem
	}
	l.front = elem
	l.count++
}

func (l *idleList[T]) popFront() {
	elem := l.front
	l.count--
	if l.count == 0 {
		l.front, l.back = nil, nil
	} else {
		elem.next.prev = nil
		l.front = elem.next
	}
	elem.next, elem.prev = nil, nil
}

func (l *idleList[T]) popBack() {
	elem := l.back
	l.count--
	if l.count == 0 {
		l.front, l.back = nil, nil
	} else {
		elem.prev.next = nil
		l.back = elem.prev
	}
	elem.next, elem.prev = nil, nil
}
