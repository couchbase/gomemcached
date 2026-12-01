package memcached

import (
	"bufio"
	"bytes"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/couchbase/gomemcached"
)

// countingConn counts the reads and writes the client makes on its connection
type countingConn struct {
	net.Conn
	reads  int32
	writes int32
}

func (c *countingConn) Read(b []byte) (int, error) {
	atomic.AddInt32(&c.reads, 1)
	return c.Conn.Read(b)
}

func (c *countingConn) Write(b []byte) (int, error) {
	atomic.AddInt32(&c.writes, 1)
	return c.Conn.Write(b)
}

// fakeKV serves requests on a loopback connection: respond gives the responses to one request.
// Responses are held back while more requests are waiting to be read, and then sent in one write,
// so that the client can get several in one read.
func fakeKV(t *testing.T, respond func(req *gomemcached.MCRequest) []*gomemcached.MCResponse) (*Client, *countingConn) {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		br := bufio.NewReader(conn)
		hdr := make([]byte, gomemcached.HDR_LEN)
		var out bytes.Buffer
		for {
			req := &gomemcached.MCRequest{}
			if _, err := req.Receive(br, hdr); err != nil {
				return
			}
			for _, res := range respond(req) {
				out.Write(res.Bytes())
			}
			if br.Buffered() > 0 {
				continue
			}
			if _, err := conn.Write(out.Bytes()); err != nil {
				return
			}
			out.Reset()
		}
	}()

	raw, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		ln.Close()
		t.Fatalf("dial: %v", err)
	}
	conn := &countingConn{Conn: raw}
	client, err := Wrap(conn)
	if err != nil {
		t.Fatalf("Wrap: %v", err)
	}
	t.Cleanup(func() {
		raw.Close()
		ln.Close()
		wg.Wait()
	})
	return client, conn
}

func bigValue(key string) []byte {
	return bytes.Repeat([]byte(key), 4*respReaderSize/len(key))
}

// a KV that has every key except those starting "missing", the value of those starting "big" being
// larger than the response read buffer
func kvResponse(req *gomemcached.MCRequest) *gomemcached.MCResponse {
	res := &gomemcached.MCResponse{Opcode: req.Opcode, Opaque: req.Opaque, Key: req.Key}
	key := string(req.Key)
	switch {
	case strings.HasPrefix(key, "missing"):
		res.Status = gomemcached.KEY_ENOENT
	case strings.HasPrefix(key, "big"):
		res.Body = bigValue(key)
	default:
		res.Body = []byte("value of " + key)
	}
	return res
}

func kvRespond(req *gomemcached.MCRequest) []*gomemcached.MCResponse {
	return []*gomemcached.MCResponse{kvResponse(req)}
}

// A Get whose response arrives in one piece takes one read, rather than one for the header and
// one for the body; keys missing or with values larger than the read buffer work as before.
func TestGetBuffered(t *testing.T) {
	client, conn := fakeKV(t, kvRespond)

	for i := 0; i < 3; i++ {
		before := atomic.LoadInt32(&conn.reads)
		res, err := client.Get(0, "k1")
		if err != nil || string(res.Body) != "value of k1" {
			t.Fatalf("Get = %v, %v", res, err)
		}
		if reads := atomic.LoadInt32(&conn.reads) - before; reads != 1 {
			t.Errorf("Get took %v reads, expected 1", reads)
		}
	}

	res, err := client.Get(0, "missing1")
	if err == nil || res == nil || res.Status != gomemcached.KEY_ENOENT {
		t.Fatalf("Get of a missing key = %v, %v, expected KEY_ENOENT", res, err)
	}

	res, err = client.Get(0, "big1")
	if err != nil || !bytes.Equal(res.Body, bigValue("big1")) {
		t.Fatalf("Get of a big value = %v bytes, %v", len(res.Body), err)
	}

	// and the connection is still in step
	res, err = client.Get(0, "k2")
	if err != nil || string(res.Body) != "value of k2" {
		t.Fatalf("Get = %v, %v", res, err)
	}
	if !client.IsHealthy() {
		t.Error("unhealthy after successful and KEY_ENOENT responses")
	}
}

func TestGetOpaqueMismatch(t *testing.T) {
	client, _ := fakeKV(t, func(req *gomemcached.MCRequest) []*gomemcached.MCResponse {
		res := kvResponse(req)
		res.Opaque++
		return []*gomemcached.MCResponse{res}
	})

	res, err := client.Get(0, "k1")
	if err == nil || res == nil || res.Status != gomemcached.EINVAL {
		t.Fatalf("Get = %v, %v, expected EINVAL", res, err)
	}
	if client.IsHealthy() {
		t.Error("healthy after an opaque mismatch")
	}
}

// Get of a key whose response comes with bytes after it: they would be lost with the buffer, so
// the connection can't be used any more
func TestGetBytesAfterResponse(t *testing.T) {
	client, _ := fakeKV(t, func(req *gomemcached.MCRequest) []*gomemcached.MCResponse {
		return append(kvRespond(req), &gomemcached.MCResponse{Opcode: gomemcached.NOOP, Opaque: 12345})
	})

	res, err := client.Get(0, "k1")
	if err != nil || string(res.Body) != "value of k1" {
		t.Fatalf("Get = %v, %v", res, err)
	}
	if client.IsHealthy() {
		t.Error("healthy with bytes left after the response")
	}
}
