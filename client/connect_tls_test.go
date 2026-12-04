package memcached

import (
	"crypto/tls"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// A server that accepts the connection but never answers the TLS handshake (e.g. a hung memcached) fails ConnectTLS
// after DefaultDialTimeout, rather than holding it forever; a server that does answer still connects
func TestConnectTLSHandshakeTimeout(t *testing.T) {
	old := DefaultDialTimeout
	DefaultDialTimeout = 200 * time.Millisecond
	defer func() { DefaultDialTimeout = old }()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	var mu sync.Mutex
	var held []net.Conn
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			held = append(held, c)
			mu.Unlock()
		}
	}()
	defer func() {
		ln.Close()
		mu.Lock()
		for _, c := range held {
			c.Close()
		}
		mu.Unlock()
	}()

	cfg := &tls.Config{InsecureSkipVerify: true}
	start := time.Now()
	c, err := ConnectTLS("tcp", ln.Addr().String(), cfg)
	if err == nil {
		c.Close()
		t.Fatalf("connected to a server that doesn't answer the handshake")
	}
	if el := time.Since(start); el > 5*time.Second {
		t.Errorf("failed after %v, expected about the dial timeout", el)
	}
	if ne, ok := err.(net.Error); !ok || !ne.Timeout() {
		t.Errorf("error %v: expected a timeout", err)
	}

	// a server that completes the handshake connects
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	srv.StartTLS()
	defer srv.Close()
	c, err = ConnectTLS("tcp", strings.TrimPrefix(srv.URL, "https://"), cfg)
	if err != nil {
		t.Fatalf("ConnectTLS to a TLS server: %v", err)
	}
	c.Close()
}
