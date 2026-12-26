package reuse

import (
	"io"
	"time"
)

// Element 表示从资源池中取出的一条资源。
//
// 资源使用完后必须调用 Release 归还到资源池，或调用 Close 直接关闭资源；
// 两者都只能调用一次，重复调用不会产生任何效果。
type Element[T io.Closer] struct {
	pool       *Pool[T]    // 所属资源池
	resource   T           // 实际资源
	created    time.Time   // 资源创建时间，用于 maxLifetime 的存活时长判定
	updated    time.Time   // 资源归还到池中的时间，用于 idleTimeout 的空闲时长判定
	released   bool        // 是否已归还到资源池，用于防止重复归还
	next, prev *Element[T] // 空闲资源链表的前后指针
}

// Resource 返回 Element 持有的资源。
func (elem *Element[T]) Resource() T {
	return elem.resource
}

// Close 关闭资源，并将其从资源池中移除。
//
// 关闭后资源不会归还到池中，池中的资源数同步减少。
// 重复调用不会产生任何效果。
func (elem *Element[T]) Close() error {
	return elem.pool.put(elem, true)
}

// Release 将资源归还到资源池。
//
// 归还后该资源可以被其它调用方复用；池中空闲资源数超过 maxIdle 时，
// 最久未使用的资源会被关闭。重复调用不会产生任何效果。
func (elem *Element[T]) Release() {
	elem.pool.put(elem, false)
}
