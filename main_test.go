package main

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func newBroker() *broker {
	return &broker{queues: make(map[string]*queue)}
}

func put(b *broker, queue, msg string) *httptest.ResponseRecorder {
	url := "/" + queue
	if msg != "" {
		url += "?v=" + msg
	}
	r := httptest.NewRequest(http.MethodPut, url, nil)
	w := httptest.NewRecorder()
	b.ServeHTTP(w, r)
	return w
}

func get(b *broker, queue, timeout string) *httptest.ResponseRecorder {
	url := "/" + queue
	if timeout != "" {
		url += "?timeout=" + timeout
	}
	r := httptest.NewRequest(http.MethodGet, url, nil)
	w := httptest.NewRecorder()
	b.ServeHTTP(w, r)
	return w
}

func TestPutNoParam(t *testing.T) {
	w := put(newBroker(), "pet", "")
	if w.Code != http.StatusBadRequest {
		t.Fatalf("want 400, got %d", w.Code)
	}
	if w.Body.Len() != 0 {
		t.Fatal("want empty body")
	}
}

func TestPutOK(t *testing.T) {
	w := put(newBroker(), "pet", "cat")
	if w.Code != http.StatusOK {
		t.Fatalf("want 200, got %d", w.Code)
	}
	if w.Body.Len() != 0 {
		t.Fatal("want empty body")
	}
}

func TestGetEmpty(t *testing.T) {
	w := get(newBroker(), "pet", "")
	if w.Code != http.StatusNotFound {
		t.Fatalf("want 404, got %d", w.Code)
	}
	if w.Body.Len() != 0 {
		t.Fatal("want empty body")
	}
}

func TestPutGet(t *testing.T) {
	b := newBroker()
	put(b, "pet", "cat")
	w := get(b, "pet", "")
	if w.Code != http.StatusOK {
		t.Fatalf("want 200, got %d", w.Code)
	}
	if w.Body.String() != "cat" {
		t.Fatalf("want cat, got %q", w.Body.String())
	}
}

func TestFIFO(t *testing.T) {
	b := newBroker()
	put(b, "pet", "cat")
	put(b, "pet", "dog")

	if msg := get(b, "pet", "").Body.String(); msg != "cat" {
		t.Fatalf("want cat, got %q", msg)
	}
	if msg := get(b, "pet", "").Body.String(); msg != "dog" {
		t.Fatalf("want dog, got %q", msg)
	}
	if w := get(b, "pet", ""); w.Code != http.StatusNotFound {
		t.Fatalf("want 404, got %d", w.Code)
	}
}

func TestQueuesIsolated(t *testing.T) {
	b := newBroker()
	put(b, "role", "manager")
	put(b, "pet", "cat")

	if msg := get(b, "pet", "").Body.String(); msg != "cat" {
		t.Fatalf("want cat, got %q", msg)
	}
	if msg := get(b, "role", "").Body.String(); msg != "manager" {
		t.Fatalf("want manager, got %q", msg)
	}
}

func TestEmptyQueueName(t *testing.T) {
	b := newBroker()
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	w := httptest.NewRecorder()
	b.ServeHTTP(w, r)
	if w.Code != http.StatusNotFound {
		t.Fatalf("want 404, got %d", w.Code)
	}
}

func TestMethodNotAllowed(t *testing.T) {
	b := newBroker()
	r := httptest.NewRequest(http.MethodDelete, "/pet", nil)
	w := httptest.NewRecorder()
	b.ServeHTTP(w, r)
	if w.Code != http.StatusMethodNotAllowed {
		t.Fatalf("want 405, got %d", w.Code)
	}
}

func TestTimeoutZero(t *testing.T) {
	start := time.Now()
	w := get(newBroker(), "pet", "0")
	if w.Code != http.StatusNotFound {
		t.Fatalf("want 404, got %d", w.Code)
	}
	if time.Since(start) > 100*time.Millisecond {
		t.Fatal("should return immediately")
	}
}

func TestTimeoutReceivesMessage(t *testing.T) {
	b := newBroker()
	var wg sync.WaitGroup
	wg.Add(1)

	var w *httptest.ResponseRecorder
	go func() {
		defer wg.Done()
		w = get(b, "pet", "2")
	}()

	time.Sleep(50 * time.Millisecond)
	put(b, "pet", "cat")
	wg.Wait()

	if w.Code != http.StatusOK {
		t.Fatalf("want 200, got %d", w.Code)
	}
	if w.Body.String() != "cat" {
		t.Fatalf("want cat, got %q", w.Body.String())
	}
}

func TestTimeoutExpires(t *testing.T) {
	start := time.Now()
	w := get(newBroker(), "pet", "1")
	elapsed := time.Since(start)

	if w.Code != http.StatusNotFound {
		t.Fatalf("want 404, got %d", w.Code)
	}
	if elapsed < 900*time.Millisecond {
		t.Fatalf("should wait ~1s, waited %v", elapsed)
	}
}

func TestTimeoutInvalid(t *testing.T) {
	for _, tc := range []string{"abc", "-1", "1.5"} {
		w := get(newBroker(), "pet", tc)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("timeout=%q: want 400, got %d", tc, w.Code)
		}
	}
}

func TestWaitersFIFO(t *testing.T) {
	b := newBroker()
	results := make([]string, 2)
	var wg sync.WaitGroup

	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx] = get(b, "pet", "3").Body.String()
		}(i)
		time.Sleep(30 * time.Millisecond)
	}

	time.Sleep(50 * time.Millisecond)
	put(b, "pet", "first")
	put(b, "pet", "second")
	wg.Wait()

	if results[0] != "first" {
		t.Fatalf("first waiter: want first, got %q", results[0])
	}
	if results[1] != "second" {
		t.Fatalf("second waiter: want second, got %q", results[1])
	}
}

func TestPutDeliversToWaiter(t *testing.T) {
	b := newBroker()
	done := make(chan string, 1)

	go func() {
		done <- get(b, "chat", "2").Body.String()
	}()

	time.Sleep(30 * time.Millisecond)
	put(b, "chat", "hello")

	select {
	case msg := <-done:
		if msg != "hello" {
			t.Fatalf("want hello, got %q", msg)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timeout waiting for message delivery")
	}
}

func TestConcurrency(t *testing.T) {
	b := newBroker()
	const n = 50
	var wg sync.WaitGroup

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			put(b, "stress", "msg")
		}()
	}
	wg.Wait()

	got := 0
	for i := 0; i < n; i++ {
		if get(b, "stress", "").Code == http.StatusOK {
			got++
		}
	}
	if got != n {
		t.Fatalf("want %d messages, got %d", n, got)
	}
}
