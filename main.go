package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

type queue struct {
	msgs    []string
	waiters []chan string
}

func (q *queue) empty() bool {
	return len(q.msgs) == 0 && len(q.waiters) == 0
}

type broker struct {
	mu     sync.Mutex
	queues map[string]*queue
	ctx    context.Context
}

func (b *broker) cleanup(name string, q *queue) {
	if q.empty() && b.queues[name] == q {
		delete(b.queues, name)
	}
}

func (b *broker) put(name, msg string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	q := b.queues[name]
	if q == nil {
		q = &queue{}
		b.queues[name] = q
	}
	if len(q.waiters) > 0 {
		ch := q.waiters[0]
		q.waiters = q.waiters[1:]
		b.cleanup(name, q)
		ch <- msg
		return
	}
	q.msgs = append(q.msgs, msg)
}

func (b *broker) get(ctx context.Context, name string, timeout time.Duration) (string, bool) {
	b.mu.Lock()

	q := b.queues[name]
	if q == nil {
		q = &queue{}
		b.queues[name] = q
	}
	if len(q.msgs) > 0 {
		msg := q.msgs[0]
		q.msgs = q.msgs[1:]
		b.cleanup(name, q)
		b.mu.Unlock()
		return msg, true
	}
	if timeout <= 0 {
		b.cleanup(name, q)
		b.mu.Unlock()
		return "", false
	}

	ch := make(chan string, 1)
	q.waiters = append(q.waiters, ch)
	b.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}()

	select {
	case msg := <-ch:
		return msg, true
	case <-ctx.Done():
	case <-b.ctx.Done():
	case <-timer.C:
	}

	b.mu.Lock()
	for i, w := range q.waiters {
		if w == ch {
			copy(q.waiters[i:], q.waiters[i+1:])
			q.waiters[len(q.waiters)-1] = nil
			q.waiters = q.waiters[:len(q.waiters)-1]
			break
		}
	}
	b.cleanup(name, q)
	b.mu.Unlock()

	select {
	case msg := <-ch:
		return msg, true
	default:
	}
	return "", false
}

func (b *broker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimPrefix(r.URL.Path, "/")
	if name == "" {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	switch r.Method {
	case http.MethodPut:
		values := r.URL.Query()
		if !values.Has("v") {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		b.put(name, values.Get("v"))
		w.WriteHeader(http.StatusOK)

	case http.MethodGet:
		timeout := time.Duration(0)
		if t := r.URL.Query().Get("timeout"); t != "" {
			n, err := strconv.Atoi(t)
			if err != nil || n < 0 {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			timeout = time.Duration(n) * time.Second
		}
		if msg, ok := b.get(r.Context(), name, timeout); ok {
			w.Write([]byte(msg))
		} else {
			w.WriteHeader(http.StatusNotFound)
		}

	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: queue <port>")
		os.Exit(1)
	}
	port, err := strconv.Atoi(os.Args[1])
	if err != nil || port < 1 || port > 65535 {
		fmt.Fprintln(os.Stderr, "usage: queue <port>")
		os.Exit(1)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	b := &broker{queues: make(map[string]*queue), ctx: ctx}
	srv := &http.Server{Addr: ":" + os.Args[1], Handler: b, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 120 * time.Second}

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	<-sig

	cancel()
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Fatal(err)
	}
}
