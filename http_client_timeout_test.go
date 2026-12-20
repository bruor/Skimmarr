package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestUpstreamReadTimeoutPreservesHTTP11KeepAliveAndAbortsStalledRead(t *testing.T) {
	origConfig := GlobalConfig
	origClient := UpstreamHTTPClient
	defer func() {
		if UpstreamHTTPClient != nil && UpstreamHTTPClient != origClient {
			UpstreamHTTPClient.CloseIdleConnections()
		}
		GlobalConfig = origConfig
		UpstreamHTTPClient = origClient
	}()

	GlobalConfig = &Config{
		UpstreamReadTimeout: 120 * time.Millisecond,
	}
	InitHTTPClient()
	t.Cleanup(func() {
		if UpstreamHTTPClient != nil {
			UpstreamHTTPClient.CloseIdleConnections()
		}
	})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/fast":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(r.RemoteAddr))
		case "/stall":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("head"))
			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush()
			}
			timer := time.NewTimer(5 * time.Second)
			defer timer.Stop()
			select {
			case <-r.Context().Done():
			case <-timer.C:
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	t.Run("keepalive_survives_idle_beyond_read_timeout", func(t *testing.T) {
		resp1, err := UpstreamHTTPClient.Get(srv.URL + "/fast")
		if err != nil {
			t.Fatalf("first GET /fast failed: %v", err)
		}
		body1, err := io.ReadAll(resp1.Body)
		_ = resp1.Body.Close()
		if err != nil {
			t.Fatalf("reading first /fast body failed: %v", err)
		}
		addr1 := strings.TrimSpace(string(body1))
		if addr1 == "" {
			t.Fatalf("expected non-empty RemoteAddr from first /fast")
		}

		// Idle longer than 2x UpstreamReadTimeout (120ms).
		time.Sleep(300 * time.Millisecond)

		resp2, err := UpstreamHTTPClient.Get(srv.URL + "/fast")
		if err != nil {
			t.Fatalf("second GET /fast failed: %v", err)
		}
		body2, err := io.ReadAll(resp2.Body)
		_ = resp2.Body.Close()
		if err != nil {
			t.Fatalf("reading second /fast body failed: %v", err)
		}
		addr2 := strings.TrimSpace(string(body2))
		if addr1 != addr2 {
			t.Fatalf("expected HTTP/1.1 keep-alive connection reuse across idle period, got addr1=%q addr2=%q", addr1, addr2)
		}
	})

	t.Run("stalled_body_read_aborts_with_deadline_exceeded", func(t *testing.T) {
		parentCtx := context.Background()
		reqCtx, reqCancel := context.WithCancel(parentCtx)
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, srv.URL+"/stall", nil)
		if err != nil {
			reqCancel()
			t.Fatalf("creating GET /stall request failed: %v", err)
		}
		resp, err := UpstreamHTTPClient.Do(req)
		if err != nil {
			reqCancel()
			t.Fatalf("GET /stall failed: %v", err)
		}
		defer func() {
			_ = resp.Body.Close()
			reqCancel()
		}()

		buf := make([]byte, 16)
		n, err := readWithIdleTimeout(parentCtx, resp.Body, buf, GlobalConfig.GetUpstreamReadTimeout(), reqCancel)
		if err != nil {
			t.Fatalf("expected first readWithIdleTimeout to succeed, got err=%v", err)
		}
		if got := string(buf[:n]); got != "head" {
			t.Fatalf("expected first chunk %q, got %q", "head", got)
		}

		start := time.Now()
		_, err = readWithIdleTimeout(parentCtx, resp.Body, buf, GlobalConfig.GetUpstreamReadTimeout(), reqCancel)
		elapsed := time.Since(start)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded on stalled read, got %v", err)
		}
		if elapsed >= 1500*time.Millisecond {
			t.Fatalf("expected stalled read to abort promptly (<1.5s), took %s", elapsed)
		}
		if parentCtx.Err() != nil {
			t.Fatalf("expected parentCtx to remain uncanceled, got %v", parentCtx.Err())
		}
	})

	t.Run("read_with_idle_timeout_eof_preserves_keepalive", func(t *testing.T) {
		readAllFast := func() string {
			t.Helper()
			parentCtx := context.Background()
			reqCtx, reqCancel := context.WithCancel(parentCtx)
			req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, srv.URL+"/fast", nil)
			if err != nil {
				reqCancel()
				t.Fatalf("creating GET /fast request failed: %v", err)
			}
			resp, err := UpstreamHTTPClient.Do(req)
			if err != nil {
				reqCancel()
				t.Fatalf("GET /fast failed: %v", err)
			}

			var out strings.Builder
			buf := make([]byte, 64)
			for {
				n, rerr := readWithIdleTimeout(parentCtx, resp.Body, buf, GlobalConfig.GetUpstreamReadTimeout(), reqCancel)
				if n > 0 {
					out.Write(buf[:n])
				}
				if rerr == io.EOF {
					break
				}
				if rerr != nil {
					_ = resp.Body.Close()
					reqCancel()
					t.Fatalf("unexpected read error on /fast: %v", rerr)
				}
			}
			// Match coordinator.go closeConnection(): close body BEFORE canceling child context.
			_ = resp.Body.Close()
			reqCancel()
			return strings.TrimSpace(out.String())
		}

		addr1 := readAllFast()
		if addr1 == "" {
			t.Fatalf("expected non-empty RemoteAddr from first readAllFast")
		}

		time.Sleep(250 * time.Millisecond)

		addr2 := readAllFast()
		if addr1 != addr2 {
			t.Fatalf("expected keep-alive socket reuse after EOF+Close+Cancel, got addr1=%q addr2=%q", addr1, addr2)
		}
	})
}
