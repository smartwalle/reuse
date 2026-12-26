package main

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"github.com/smartwalle/reuse"
)

type Conn struct {
	Id int
}

func (c *Conn) Close() error {
	return nil
}

func main() {
	var p = reuse.New[*Conn](
		func(ctx context.Context) (*Conn, error) {
			var nc = &Conn{}
			nc.Id = rand.Int()
			return nc, nil
		},
		reuse.WithMaxActive(2),
		reuse.WithMaxIdle(2),
		reuse.WithWait(true),
	)
	var w = &sync.WaitGroup{}

	for i := 0; i < 3; i++ {
		w.Add(1)
		go do(i, w, p)
	}

	w.Wait()
	p.Close()
}

func do(key int, w *sync.WaitGroup, p *reuse.Pool[*Conn]) {
	for i := 0; i < 10; i++ {
		var elem, err = p.Get(context.Background())
		if err != nil {
			fmt.Println(err)
			return
		}
		fmt.Println(elem.Resource().Id, key, "di...")
		time.Sleep(time.Second * 1)
		elem.Release()
	}
	w.Done()
}
