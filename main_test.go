package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestBasicPutGet(t *testing.T) {
	b := newBroker()
	srv := httptest.NewServer(b)
	defer srv.Close()

	mustPut(t, srv, "pet", "cat", 200)
	mustPut(t, srv, "pet", "dog", 200)
	mustGet(t, srv, "pet", "cat", 200)
	mustGet(t, srv, "pet", "dog", 200)
	mustGet(t, srv, "pet", "", 404)
}

func TestEmptyMessage(t *testing.T) {
	b := newBroker()
	srv := httptest.NewServer(b)
	defer srv.Close()

	mustPut(t, srv, "q", "", 200)
	mustGet(t, srv, "q", "", 200)
}

func TestMissingValue(t *testing.T) {
	b := newBroker()
	srv := httptest.NewServer(b)
	defer srv.Close()

	req, _ := http.NewRequest(http.MethodPut, srv.URL+"/q", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 400 {
		t.Fatalf("want 400, got %d", resp.StatusCode)
	}
}

func TestTimeout(t *testing.T) {
	b := newBroker()
	srv := httptest.NewServer(b)
	defer srv.Close()

	start := time.Now()
	mustGet(t, srv, "q", "", 404)
	if time.Since(start) > 100*time.Millisecond {
		t.Fatal("no-timeout get should return immediately")
	}

	start = time.Now()
	mustGet(t, srv, "q?timeout=1", "", 404)
	if d := time.Since(start); d < 900*time.Millisecond || d > 2*time.Second {
		t.Fatalf("timeout expected ~1s, got %v", d)
	}
}

func TestTimeoutReceivesMessage(t *testing.T) {
	b := newBroker()
	srv := httptest.NewServer(b)
	defer srv.Close()

	var wg sync.WaitGroup
	wg.Add(1)
	var got string
	go func() {
		defer wg.Done()
		got = mustGetStr(t, srv, "q?timeout=5")
	}()

	time.Sleep(100 * time.Millisecond)
	mustPut(t, srv, "q", "hello", 200)
	wg.Wait()
	if got != "hello" {
		t.Fatalf("expected hello, got %q", got)
	}
}

func TestFifoWaiters(t *testing.T) {
	b := newBroker()
	srv := httptest.NewServer(b)
	defer srv.Close()

	results := make([]string, 3)
	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx] = mustGetStr(t, srv, "q?timeout=5")
		}(i)

		for {
			b.mu.Lock()
			n := 0
			if q := b.queues["q"]; q != nil {
				n = len(q.waiters)
			}
			b.mu.Unlock()
			if n == i+1 {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
	}

	for i := 0; i < 3; i++ {
		mustPut(t, srv, "q", fmt.Sprintf("m%d", i), 200)
	}
	wg.Wait()
	for i, r := range results {
		want := fmt.Sprintf("m%d", i)
		if r != want {
			t.Fatalf("waiter %d expected %s, got %s", i, want, r)
		}
	}
}

func TestClientDisconnectReleasesWaiter(t *testing.T) {
	b := newBroker()
	srv := httptest.NewServer(b)
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/q?timeout=10", nil)

	done := make(chan struct{})
	go func() {
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			resp.Body.Close()
		}
		close(done)
	}()

	time.Sleep(200 * time.Millisecond)
	b.mu.Lock()
	waiters := 0
	if q := b.queues["q"]; q != nil {
		waiters = len(q.waiters)
	}
	b.mu.Unlock()
	if waiters != 1 {
		t.Fatalf("expected 1 waiter, got %d", waiters)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("client request did not return")
	}

	for i := 0; i < 100; i++ {
		b.mu.Lock()
		q := b.queues["q"]
		n := 0
		if q != nil {
			n = len(q.waiters)
		}
		b.mu.Unlock()
		if n == 0 && q == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	b.mu.Lock()
	q := b.queues["q"]
	waiters = 0
	if q != nil {
		waiters = len(q.waiters)
	}
	b.mu.Unlock()
	if waiters != 0 {
		t.Fatalf("waiter not removed: %d", waiters)
	}
}

func TestQueueCleanup(t *testing.T) {
	b := newBroker()
	srv := httptest.NewServer(b)
	defer srv.Close()

	mustPut(t, srv, "tmp", "x", 200)
	mustGet(t, srv, "tmp", "x", 200)

	for i := 0; i < 100; i++ {
		b.mu.Lock()
		_, exists := b.queues["tmp"]
		b.mu.Unlock()
		if !exists {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("empty queue should be removed from map")
}

func TestBrokerContextCancelsWaiters(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	b := &broker{queues: make(map[string]*queue), ctx: ctx}
	srv := httptest.NewServer(b)
	defer srv.Close()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		mustGet(t, srv, "q?timeout=10", "", 404)
	}()

	time.Sleep(100 * time.Millisecond)
	cancel()
	wg.Wait()

	for i := 0; i < 100; i++ {
		b.mu.Lock()
		q := b.queues["q"]
		n := 0
		if q != nil {
			n = len(q.waiters)
		}
		b.mu.Unlock()
		if n == 0 && q == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	b.mu.Lock()
	q := b.queues["q"]
	waiters := 0
	if q != nil {
		waiters = len(q.waiters)
	}
	b.mu.Unlock()
	if waiters != 0 {
		t.Fatalf("waiters not cleaned: %d", waiters)
	}
}

func newBroker() *broker {
	return &broker{
		queues: make(map[string]*queue),
		ctx:    context.Background(),
	}
}

func mustPut(t *testing.T, srv *httptest.Server, path, val string, wantCode int) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPut, srv.URL+"/"+path+"?v="+val, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != wantCode {
		t.Fatalf("PUT %s?v=%s: want %d, got %d", path, val, wantCode, resp.StatusCode)
	}
}

func mustGet(t *testing.T, srv *httptest.Server, path, wantBody string, wantCode int) {
	t.Helper()
	resp, err := http.Get(srv.URL + "/" + path)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != wantCode || string(body) != wantBody {
		t.Fatalf("GET %s: want (%d, %q), got (%d, %q)", path, wantCode, wantBody, resp.StatusCode, string(body))
	}
}

func mustGetStr(t *testing.T, srv *httptest.Server, path string) string {
	t.Helper()
	resp, err := http.Get(srv.URL + "/" + path)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("GET %s: want 200, got %d", path, resp.StatusCode)
	}
	return string(body)
}
