package memcached

import (
	"bytes"
	"io"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/couchbase/gomemcached"
)

func checkGetBulk(t *testing.T, keys []string, rv map[string]*gomemcached.MCResponse) {
	t.Helper()
	found := 0
	for _, k := range keys {
		res, ok := rv[k]
		if strings.HasPrefix(k, "missing") {
			if ok {
				t.Errorf("%v: unexpected %v", k, res)
			}
			continue
		}
		found++
		exp := kvResponse(&gomemcached.MCRequest{Opcode: gomemcached.GET, Key: []byte(k)}).Body
		if !ok {
			t.Errorf("%v: missing", k)
		} else if !bytes.Equal(res.Body, exp) {
			t.Errorf("%v: %d byte value, expected %d bytes", k, len(res.Body), len(exp))
		}
	}
	if len(rv) != found {
		t.Errorf("%d results, expected %d", len(rv), found)
	}
}

// GetBulk sends all its requests in one write, gets every key, skips the missing ones, and leaves
// nothing behind it on the connection
func TestGetBulkOneWrite(t *testing.T) {
	client, conn := fakeKV(t, kvRespond)

	var keys []string
	for i := 0; i < 200; i++ {
		switch {
		case i%10 == 3:
			keys = append(keys, "missing"+strings.Repeat("x", i))
		case i%50 == 7:
			// larger than the bulk read buffer
			keys = append(keys, "big"+strings.Repeat("y", i))
		default:
			keys = append(keys, "key"+strings.Repeat("z", i))
		}
	}

	for round := 0; round < 3; round++ {
		before := atomic.LoadInt32(&conn.writes)
		rv := map[string]*gomemcached.MCResponse{}
		if err := client.GetBulk(0, keys, rv, nil); err != nil {
			t.Fatalf("GetBulk: %v", err)
		}
		if w := atomic.LoadInt32(&conn.writes) - before; w != 1 {
			t.Errorf("GetBulk made %d writes, expected 1", w)
		}
		checkGetBulk(t, keys, rv)
		if !client.IsHealthy() {
			t.Fatal("unhealthy after GetBulk")
		}

		// the next requests on the connection see their own responses
		res, err := client.Get(0, "bigafter")
		if err != nil || !bytes.Equal(res.Body, bigValue("bigafter")) {
			t.Fatalf("Get after GetBulk: %v", err)
		}
		res, err = client.Get(0, "after")
		if err != nil || string(res.Body) != "value of after" {
			t.Fatalf("Get after GetBulk: %v, %v", res, err)
		}
		if _, err = client.Get(0, "missingafter"); !gomemcached.IsNotFound(err) {
			t.Fatalf("Get of a missing key: %v", err)
		}
		if !client.IsHealthy() {
			t.Fatal("unhealthy after Get")
		}
	}
}

// The responses come in reads of many at a time, not two reads per response
func TestGetBulkBufferedReads(t *testing.T) {
	client, conn := fakeKV(t, kvRespond)

	keys := make([]string, 500)
	for i := range keys {
		keys[i] = "key" + strconv.Itoa(i)
	}
	before := atomic.LoadInt32(&conn.reads)
	rv := map[string]*gomemcached.MCResponse{}
	if err := client.GetBulk(0, keys, rv, nil); err != nil {
		t.Fatalf("GetBulk: %v", err)
	}
	checkGetBulk(t, keys, rv)

	// unbuffered, it's two reads per response; the responses are about 50 bytes each
	if reads := atomic.LoadInt32(&conn.reads) - before; reads > int32(len(keys))/4 {
		t.Errorf("%d reads for %d responses", reads, len(keys)+1)
	}
}

// A key answered with an error status (here ENOMEM or not my v-bucket) fails GetBulk with that status, once every
// response has been read: the other keys are got, and the connection stays usable
func TestGetBulkErrorResponse(t *testing.T) {
	for _, status := range []gomemcached.Status{gomemcached.ENOMEM, gomemcached.NOT_MY_VBUCKET, gomemcached.TMPFAIL} {
		client, _ := fakeKV(t, func(req *gomemcached.MCRequest) []*gomemcached.MCResponse {
			res := kvResponse(req)
			if string(req.Key) == "k2" {
				res.Status = status
				res.Body = nil
			}
			return []*gomemcached.MCResponse{res}
		})

		rv := map[string]*gomemcached.MCResponse{}
		err := client.GetBulk(0, []string{"k1", "k2", "k3"}, rv, nil)
		if res, ok := err.(*gomemcached.MCResponse); !ok || res.Status != status {
			t.Fatalf("GetBulk = %v, expected %v", err, status)
		}
		checkGetBulk(t, []string{"k1", "k3"}, rv)

		// ENOMEM is fatal for the connection: it is acted on once every response has been read
		if fatal := gomemcached.IsFatal(err); client.IsHealthy() == fatal {
			t.Errorf("%v: healthy %v after a whole error response", status, client.IsHealthy())
		} else if !fatal {
			res, err := client.Get(0, "after")
			if err != nil || string(res.Body) != "value of after" {
				t.Fatalf("%v: Get after GetBulk: %v, %v", status, res, err)
			}
		}
	}
}

// A throttled key doesn't stop GetBulk: the other keys are returned, with the throttle error
func TestGetBulkThrottled(t *testing.T) {
	client, _ := fakeKV(t, func(req *gomemcached.MCRequest) []*gomemcached.MCResponse {
		res := kvResponse(req)
		if string(req.Key) == "k2" {
			res.Status = gomemcached.WOULD_THROTTLE
			res.Body = nil
		}
		return []*gomemcached.MCResponse{res}
	})

	rv := map[string]*gomemcached.MCResponse{}
	err := client.GetBulk(0, []string{"k1", "k2", "k3"}, rv, nil)
	if res, ok := err.(*gomemcached.MCResponse); !ok || res.Status != gomemcached.WOULD_THROTTLE {
		t.Fatalf("GetBulk = %v, expected WOULD_THROTTLE", err)
	}
	checkGetBulk(t, []string{"k1", "k3"}, rv)
	if !client.IsHealthy() {
		t.Error("unhealthy after a throttled key")
	}
}

// A panic receiving the responses is an error, not a GetBulk that returns some of the keys
func TestGetBulkReceivePanic(t *testing.T) {
	client, _ := fakeKV(t, kvRespond)

	defer func() { ReceiveHook = nil }()
	n := int32(0)
	ReceiveHook = func(*gomemcached.MCResponse, int, error) {
		if atomic.AddInt32(&n, 1) == 2 {
			panic("receive hook")
		}
	}

	rv := map[string]*gomemcached.MCResponse{}
	err := client.GetBulk(0, []string{"k1", "k2", "k3"}, rv, nil)
	if err == nil || !strings.Contains(err.Error(), "panic") {
		t.Fatalf("GetBulk = %v with %d results, expected the panic", err, len(rv))
	}
	if client.IsHealthy() {
		t.Error("healthy after a panic receiving")
	}
}

// Bytes after the last response are something the client does not know how to read: the
// connection must not be reused
func TestGetBulkBytesAfterNoop(t *testing.T) {
	client, _ := fakeKV(t, func(req *gomemcached.MCRequest) []*gomemcached.MCResponse {
		rv := kvRespond(req)
		if req.Opcode == gomemcached.NOOP {
			rv = append(rv, &gomemcached.MCResponse{Opcode: gomemcached.NOOP, Opaque: 12345})
		}
		return rv
	})

	keys := []string{"k1", "k2", "missing3"}
	rv := map[string]*gomemcached.MCResponse{}
	if err := client.GetBulk(0, keys, rv, nil); err != nil {
		t.Fatalf("GetBulk: %v", err)
	}
	checkGetBulk(t, keys, rv)
	if client.IsHealthy() {
		t.Error("healthy with bytes left after the NOOP")
	}
}

// A request that can't be built fails GetBulk at once, with nothing sent, rather than leaving it waiting for
// responses that never come
func TestGetBulkBadContext(t *testing.T) {
	client, conn := fakeKV(t, kvRespond)

	done := make(chan error, 1)
	go func() {
		rv := map[string]*gomemcached.MCResponse{}
		done <- client.GetBulk(0, []string{"k1", "k2"}, rv, nil, &ClientContext{PreserveExpiry: true})
	}()
	select {
	case err := <-done:
		if err != ErrPreserveExpiryNotSupported {
			t.Fatalf("GetBulk = %v, expected %v", err, ErrPreserveExpiryNotSupported)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("GetBulk hung")
	}
	if w := atomic.LoadInt32(&conn.writes); w != 0 {
		t.Errorf("%d writes, expected none", w)
	}

	// the connection is still in step
	res, err := client.Get(0, "k3")
	if err != nil || string(res.Body) != "value of k3" {
		t.Fatalf("Get = %v, %v", res, err)
	}
}

// A failed write fails GetBulk at once, rather than waiting for responses to requests never sent
func TestGetBulkWriteFails(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	go func() {
		conn, err := ln.Accept()
		if err == nil {
			defer conn.Close()
			io.Copy(io.Discard, conn)
		}
	}()
	raw, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer raw.Close()
	client, err := Wrap(&failWriteConn{raw})
	if err != nil {
		t.Fatalf("Wrap: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		done <- client.GetBulk(0, []string{"k1", "k2"}, map[string]*gomemcached.MCResponse{}, nil)
	}()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "write failed") {
			t.Fatalf("GetBulk = %v, expected the write error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("GetBulk hung after a failed write")
	}
}

// A throttle in a batch is reported even when another key got another status, so that the caller backs off
func TestGetBulkThrottleFirst(t *testing.T) {
	client, _ := fakeKV(t, func(req *gomemcached.MCRequest) []*gomemcached.MCResponse {
		res := kvResponse(req)
		switch string(req.Key) {
		case "k1":
			res.Status = gomemcached.NOT_MY_VBUCKET
			res.Body = nil
		case "k2":
			res.Status = gomemcached.WOULD_THROTTLE
			res.Body = nil
		}
		return []*gomemcached.MCResponse{res}
	})
	err := client.GetBulk(0, []string{"k1", "k2", "k3"}, map[string]*gomemcached.MCResponse{}, nil)
	if res, ok := err.(*gomemcached.MCResponse); !ok || res.Status != gomemcached.WOULD_THROTTLE {
		t.Fatalf("GetBulk = %v, expected WOULD_THROTTLE", err)
	}
}

// A NOOP that isn't the batch's isn't taken as its end
func TestGetBulkWrongNoop(t *testing.T) {
	client, _ := fakeKV(t, func(req *gomemcached.MCRequest) []*gomemcached.MCResponse {
		res := kvResponse(req)
		if req.Opcode == gomemcached.NOOP {
			res.Opaque += 7
		}
		return []*gomemcached.MCResponse{res}
	})
	if err := client.GetBulk(0, []string{"k1", "k2"}, map[string]*gomemcached.MCResponse{}, nil); err == nil {
		t.Fatal("GetBulk succeeded on another NOOP")
	}
	if client.IsHealthy() {
		t.Error("healthy after an unexpected NOOP")
	}
}

// The NOOP that ends a batch ends it whatever its status, rather than being skipped as an error response
func TestGetBulkNoopWithStatus(t *testing.T) {
	client, _ := fakeKV(t, func(req *gomemcached.MCRequest) []*gomemcached.MCResponse {
		res := kvResponse(req)
		if req.Opcode == gomemcached.NOOP {
			res.Status = gomemcached.EINVAL
		}
		return []*gomemcached.MCResponse{res}
	})
	client.SetDeadline(time.Now().Add(5 * time.Second))
	start := time.Now()
	rv := map[string]*gomemcached.MCResponse{}
	if err := client.GetBulk(0, []string{"k1", "k2"}, rv, nil); err != nil {
		t.Fatalf("GetBulk: %v", err)
	}
	if el := time.Since(start); el > time.Second {
		t.Errorf("took %v: the NOOP wasn't seen", el)
	}
	checkGetBulk(t, []string{"k1", "k2"}, rv)
}
