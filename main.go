package main

import (
	"flag"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"
)

type queue struct {
	msgs    []string
	waiters []chan string
	mu      sync.Mutex
}

func (q *queue) put(msg string) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.waiters) > 0 {
		q.waiters[0] <- msg
		q.waiters = q.waiters[1:]
		return
	}
	q.msgs = append(q.msgs, msg)
}

func (q *queue) get(timeout time.Duration) (string, bool) {
	q.mu.Lock()

	if len(q.msgs) > 0 {
		msg := q.msgs[0]
		q.msgs = q.msgs[1:]
		q.mu.Unlock()
		return msg, true
	}

	if timeout <= 0 {
		q.mu.Unlock()
		return "", false
	}

	ch := make(chan string, 1)
	q.waiters = append(q.waiters, ch)
	q.mu.Unlock()

	select {
	case msg := <-ch:
		return msg, true
	case <-time.After(timeout):
		q.mu.Lock()
		for i, w := range q.waiters {
			if w == ch {
				q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
				break
			}
		}
		q.mu.Unlock()
		return "", false
	}
}

type broker struct {
	mu     sync.Mutex
	queues map[string]*queue
}

func (b *broker) getQueue(name string) *queue {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.queues[name] == nil {
		b.queues[name] = &queue{}
	}
	return b.queues[name]
}

func (b *broker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Path[1:]
	if name == "" {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	switch r.Method {
	case http.MethodPut:
		msg := r.URL.Query().Get("v")
		if msg == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		b.getQueue(name).put(msg)

	case http.MethodGet:
		var timeout time.Duration
		if s := r.URL.Query().Get("timeout"); s != "" {
			n, err := strconv.Atoi(s)
			if err != nil || n < 0 {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			timeout = time.Duration(n) * time.Second
		}
		msg, ok := b.getQueue(name).get(timeout)
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		fmt.Fprint(w, msg)

	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func main() {
	port := flag.Int("port", 8080, "port to listen on")
	flag.Parse()

	b := &broker{queues: make(map[string]*queue)}
	http.ListenAndServe(fmt.Sprintf(":%d", *port), b)
}
