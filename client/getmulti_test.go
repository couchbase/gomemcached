package memcached

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/couchbase/gomemcached"
)

// rawKV serves a loopback connection with serve, which reads requests from br and writes to conn as it likes
func rawKV(t *testing.T, serve func(conn net.Conn, br *bufio.Reader)) (*Client, *countingConn) {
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
		serve(conn, bufio.NewReader(conn))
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

// keys and their v-buckets (key i in v-bucket i % 7), every tenth missing and every fiftieth larger than the read
// buffer
func multiKeys(n int) ([]string, []uint16) {
	keys := make([]string, n)
	vbs := make([]uint16, n)
	for i := range keys {
		switch {
		case i%10 == 3:
			keys[i] = "missing" + strconv.Itoa(i)
		case i%50 == 7:
			keys[i] = "big" + strconv.Itoa(i)
		default:
			keys[i] = "key" + strconv.Itoa(i)
		}
		vbs[i] = uint16(i % 7)
	}
	return keys, vbs
}

// GetMulti sends all its requests, each with its own v-bucket, in one write, and gets every key
func TestGetMultiOneWrite(t *testing.T) {
	var mu sync.Mutex
	gotVB := map[string]uint16{}
	client, conn := fakeKV(t, func(req *gomemcached.MCRequest) []*gomemcached.MCResponse {
		mu.Lock()
		gotVB[string(req.Key)] = req.VBucket
		mu.Unlock()
		return kvRespond(req)
	})

	keys, vbs := multiKeys(300)
	for round := 0; round < 3; round++ {
		before := atomic.LoadInt32(&conn.writes)
		rv := map[string]*gomemcached.MCResponse{}
		retry, err := client.GetMulti(keys, vbs, rv, nil, time.Time{}, 0)
		if err != nil || len(retry) != 0 {
			t.Fatalf("GetMulti = %v, %v", retry, err)
		}
		if w := atomic.LoadInt32(&conn.writes) - before; w != 1 {
			t.Errorf("GetMulti made %d writes, expected 1", w)
		}
		checkGetBulk(t, keys, rv)
		if !client.IsHealthy() {
			t.Fatal("unhealthy after GetMulti")
		}
		res, err := client.Get(0, "after")
		if err != nil || string(res.Body) != "value of after" {
			t.Fatalf("Get after GetMulti: %v, %v", res, err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	for i, k := range keys {
		if gotVB[k] != vbs[i] {
			t.Errorf("%v sent for v-bucket %d, expected %d", k, gotVB[k], vbs[i])
		}
	}
}

// Keys answered with a status other than not found come back to be retried, with their responses; the others are
// got, and the connection stays usable
func TestGetMultiRetryStatuses(t *testing.T) {
	statuses := map[string]gomemcached.Status{
		"key1": gomemcached.NOT_MY_VBUCKET,
		"key2": gomemcached.WOULD_THROTTLE,
		"key4": gomemcached.TMPFAIL,
		"key5": gomemcached.ENOMEM,
		"key6": gomemcached.UNKNOWN_COLLECTION,
	}
	client, _ := fakeKV(t, func(req *gomemcached.MCRequest) []*gomemcached.MCResponse {
		res := kvResponse(req)
		if s, ok := statuses[string(req.Key)]; ok {
			res.Status = s
			res.Body = []byte(`{"status":"` + s.String() + `"}`)
		}
		return []*gomemcached.MCResponse{res}
	})

	keys := []string{"key0", "key1", "key2", "missing3", "key4", "key5", "key6", "key7"}
	vbs := make([]uint16, len(keys))
	rv := map[string]*gomemcached.MCResponse{}
	retry, err := client.GetMulti(keys, vbs, rv, nil, time.Time{}, 0)
	if err != nil {
		t.Fatalf("GetMulti: %v", err)
	}
	got := map[string]gomemcached.Status{}
	for _, r := range retry {
		if r.Res == nil || string(r.Res.Key) != keys[r.Index] {
			t.Fatalf("retry %v: response %v isn't for %v", r.Index, r.Res, keys[r.Index])
		}
		got[keys[r.Index]] = r.Res.Status
	}
	if fmt.Sprint(got) != fmt.Sprint(statuses) {
		t.Errorf("retry %v, expected %v", got, statuses)
	}
	checkGetBulk(t, []string{"key0", "missing3", "key7"}, rv)

	// ENOMEM is fatal for the connection, once every response has been read
	if client.IsHealthy() {
		t.Fatal("healthy after a fatal status")
	}

	// without a fatal status the connection stays usable
	delete(statuses, "key5")
	client, _ = fakeKV(t, func(req *gomemcached.MCRequest) []*gomemcached.MCResponse {
		res := kvResponse(req)
		if s, ok := statuses[string(req.Key)]; ok {
			res.Status = s
			res.Body = nil
		}
		return []*gomemcached.MCResponse{res}
	})
	if _, err := client.GetMulti(keys, vbs, map[string]*gomemcached.MCResponse{}, nil, time.Time{}, 0); err != nil {
		t.Fatalf("GetMulti: %v", err)
	}
	if !client.IsHealthy() {
		t.Fatal("unhealthy after per-key statuses")
	}
	res, err := client.Get(0, "after")
	if err != nil || string(res.Body) != "value of after" {
		t.Fatalf("Get after GetMulti: %v, %v", res, err)
	}
}

// Subdoc lookups with some paths missing are results, as in GetBulk
func TestGetMultiSubdoc(t *testing.T) {
	var opcodes sync.Map
	client, _ := fakeKV(t, func(req *gomemcached.MCRequest) []*gomemcached.MCResponse {
		opcodes.Store(string(req.Key), req.Opcode)
		res := kvResponse(req)
		if string(req.Key) == "key1" {
			res.Status = gomemcached.SUBDOC_BAD_MULTI
		}
		return []*gomemcached.MCResponse{res}
	})

	keys := []string{"key0", "key1", "missing2"}
	rv := map[string]*gomemcached.MCResponse{}
	retry, err := client.GetMulti(keys, []uint16{1, 2, 3}, rv, []string{"a", "b"}, time.Time{}, 0)
	if err != nil || len(retry) != 0 {
		t.Fatalf("GetMulti = %v, %v", retry, err)
	}
	if len(rv) != 2 || rv["key0"] == nil || rv["key1"] == nil {
		t.Errorf("results %v, expected key0 and key1", rv)
	}
	for _, k := range keys {
		if op, _ := opcodes.Load(k); op != gomemcached.SUBDOC_MULTI_LOOKUP {
			t.Errorf("%v sent as %v", k, op)
		}
	}
}

// The same key twice is got twice
func TestGetMultiDuplicateKeys(t *testing.T) {
	client, _ := fakeKV(t, kvRespond)
	keys := []string{"key0", "key1", "key0", "missing3", "missing3"}
	rv := map[string]*gomemcached.MCResponse{}
	retry, err := client.GetMulti(keys, make([]uint16, len(keys)), rv, nil, time.Time{}, 0)
	if err != nil || len(retry) != 0 {
		t.Fatalf("GetMulti = %v, %v", retry, err)
	}
	checkGetBulk(t, []string{"key0", "key1", "missing3"}, rv)
}

// A connection dropped before the NOOP is an error: what was received is kept, the connection can't be used
func TestGetMultiConnectionDropped(t *testing.T) {
	client, _ := rawKV(t, func(conn net.Conn, br *bufio.Reader) {
		hdr := make([]byte, gomemcached.HDR_LEN)
		for i := 0; i < 3; i++ {
			req := &gomemcached.MCRequest{}
			if _, err := req.Receive(br, hdr); err != nil {
				return
			}
			conn.Write(kvResponse(req).Bytes())
		}
	})

	keys := []string{"key0", "key1", "key2", "key3", "key4"}
	rv := map[string]*gomemcached.MCResponse{}
	_, err := client.GetMulti(keys, make([]uint16, len(keys)), rv, nil, time.Time{}, 0)
	if err == nil {
		t.Fatal("GetMulti succeeded on a dropped connection")
	}
	checkGetBulk(t, keys[:3], rv)
	if client.IsHealthy() {
		t.Error("healthy after the connection dropped")
	}
}

// A response that isn't to one of the requests is an error, and the connection can't be used
func TestGetMultiBadOpaque(t *testing.T) {
	client, _ := fakeKV(t, func(req *gomemcached.MCRequest) []*gomemcached.MCResponse {
		res := kvResponse(req)
		if string(req.Key) == "key1" {
			res.Opaque += 1000
		}
		return []*gomemcached.MCResponse{res}
	})

	keys := []string{"key0", "key1", "key2"}
	_, err := client.GetMulti(keys, make([]uint16, len(keys)), map[string]*gomemcached.MCResponse{}, nil, time.Time{}, 0)
	if err == nil || !strings.Contains(err.Error(), "unexpected response") {
		t.Fatalf("GetMulti = %v, expected an unexpected response", err)
	}
	if client.IsHealthy() {
		t.Error("healthy after a bad opaque")
	}
}

// Bytes after the NOOP: the keys are got, but the connection can't be used (as with GetBulk)
func TestGetMultiBytesAfterNoop(t *testing.T) {
	client, _ := fakeKV(t, func(req *gomemcached.MCRequest) []*gomemcached.MCResponse {
		rv := kvRespond(req)
		if req.Opcode == gomemcached.NOOP {
			rv = append(rv, &gomemcached.MCResponse{Opcode: gomemcached.NOOP, Opaque: 12345})
		}
		return rv
	})

	keys := []string{"key0", "key1", "missing2"}
	rv := map[string]*gomemcached.MCResponse{}
	if _, err := client.GetMulti(keys, make([]uint16, len(keys)), rv, nil, time.Time{}, 0); err != nil {
		t.Fatalf("GetMulti: %v", err)
	}
	checkGetBulk(t, keys, rv)
	if client.IsHealthy() {
		t.Error("healthy with bytes after the NOOP")
	}
}

// A panic receiving is an error
func TestGetMultiReceivePanic(t *testing.T) {
	client, _ := fakeKV(t, kvRespond)

	defer func() { ReceiveHook = nil }()
	n := int32(0)
	ReceiveHook = func(*gomemcached.MCResponse, int, error) {
		if atomic.AddInt32(&n, 1) == 2 {
			panic("receive hook")
		}
	}

	keys := []string{"key0", "key1", "key2"}
	_, err := client.GetMulti(keys, make([]uint16, len(keys)), map[string]*gomemcached.MCResponse{}, nil, time.Time{}, 0)
	if err == nil || !strings.Contains(err.Error(), "panic") {
		t.Fatalf("GetMulti = %v, expected the panic", err)
	}
	if client.IsHealthy() {
		t.Error("healthy after a panic receiving")
	}
}

// slowKV answers every request after delay, one response per write
func slowKV(t *testing.T, delay time.Duration) *Client {
	client, _ := rawKV(t, func(conn net.Conn, br *bufio.Reader) {
		hdr := make([]byte, gomemcached.HDR_LEN)
		for {
			req := &gomemcached.MCRequest{}
			if _, err := req.Receive(br, hdr); err != nil {
				return
			}
			time.Sleep(delay)
			if _, err := conn.Write(kvResponse(req).Bytes()); err != nil {
				return
			}
		}
	})
	return client
}

// Nothing received for progress times the reads out, but a batch that keeps making progress can take longer
func TestGetMultiProgress(t *testing.T) {
	keys := []string{"key0", "key1", "key2", "key3", "key4", "key5"}
	vbs := make([]uint16, len(keys))

	// 7 responses 40 ms apart: 280 ms in all, never 150 ms without one
	client := slowKV(t, 40*time.Millisecond)
	rv := map[string]*gomemcached.MCResponse{}
	retry, err := client.GetMulti(keys, vbs, rv, nil, time.Time{}, 150*time.Millisecond)
	if err != nil || len(retry) != 0 {
		t.Fatalf("GetMulti = %v, %v", retry, err)
	}
	checkGetBulk(t, keys, rv)

	// responses 300 ms apart
	client = slowKV(t, 300*time.Millisecond)
	start := time.Now()
	_, err = client.GetMulti(keys, vbs, map[string]*gomemcached.MCResponse{}, nil, time.Time{}, 100*time.Millisecond)
	if el := time.Since(start); err == nil || !strings.Contains(err.Error(), "timeout") || el > time.Second {
		t.Fatalf("GetMulti = %v after %v, expected a timeout after about 100ms", err, el)
	}
	if client.IsHealthy() {
		t.Error("healthy after a timeout")
	}
}

// The deadline caps a batch that is making progress
func TestGetMultiDeadline(t *testing.T) {
	keys := []string{"key0", "key1", "key2", "key3", "key4", "key5"}
	client := slowKV(t, 40*time.Millisecond)
	start := time.Now()
	_, err := client.GetMulti(keys, make([]uint16, len(keys)), map[string]*gomemcached.MCResponse{}, nil,
		time.Now().Add(100*time.Millisecond), 150*time.Millisecond)
	if el := time.Since(start); err == nil || !strings.Contains(err.Error(), "timeout") || el > time.Second {
		t.Fatalf("GetMulti = %v after %v, expected a timeout after about 100ms", err, el)
	}
}

// The read deadline is cleared after a batch, so that it doesn't time out the connection's next user
func TestGetMultiClearsDeadline(t *testing.T) {
	client := slowKV(t, 0)
	keys := []string{"key0", "key1"}
	if _, err := client.GetMulti(keys, make([]uint16, 2), map[string]*gomemcached.MCResponse{}, nil, time.Time{},
		50*time.Millisecond); err != nil {
		t.Fatalf("GetMulti: %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	res, err := client.Get(0, "after")
	if err != nil || string(res.Body) != "value of after" {
		t.Fatalf("Get after GetMulti: %v, %v", res, err)
	}
}

// A request that can't be built fails at once, with nothing sent; so does a v-bucket list that doesn't match the keys
func TestGetMultiBadRequest(t *testing.T) {
	client, conn := fakeKV(t, kvRespond)
	_, err := client.GetMulti([]string{"k1", "k2"}, []uint16{0, 0}, map[string]*gomemcached.MCResponse{}, nil,
		time.Time{}, 0, &ClientContext{PreserveExpiry: true})
	if err != ErrPreserveExpiryNotSupported {
		t.Errorf("GetMulti = %v, expected %v", err, ErrPreserveExpiryNotSupported)
	}
	_, err = client.GetMulti([]string{"k1", "k2"}, []uint16{0}, map[string]*gomemcached.MCResponse{}, nil,
		time.Time{}, 0)
	if err == nil {
		t.Error("GetMulti accepted 2 keys with 1 v-bucket")
	}
	if w := atomic.LoadInt32(&conn.writes); w != 0 {
		t.Errorf("%d writes, expected none", w)
	}
	if !client.IsHealthy() {
		t.Error("unhealthy after a request that wasn't sent")
	}
}

// big values come through whole after smaller ones in the same buffer
func TestGetMultiBigValues(t *testing.T) {
	client, _ := fakeKV(t, kvRespond)
	keys := []string{"key0", "big1", "key2", "big3", "big4", "key5"}
	rv := map[string]*gomemcached.MCResponse{}
	if _, err := client.GetMulti(keys, make([]uint16, len(keys)), rv, nil, time.Time{}, 0); err != nil {
		t.Fatalf("GetMulti: %v", err)
	}
	for _, k := range keys {
		exp := kvResponse(&gomemcached.MCRequest{Key: []byte(k)}).Body
		if !bytes.Equal(rv[k].Body, exp) {
			t.Errorf("%v: %d bytes, expected %d", k, len(rv[k].Body), len(exp))
		}
	}
}

// failWriteConn fails every write; reads wait for the server, which never answers
type failWriteConn struct {
	net.Conn
}

func (c *failWriteConn) Write(b []byte) (int, error) {
	return 0, fmt.Errorf("write failed")
}

// A failed write fails GetMulti at once, rather than leaving it waiting for responses to requests never sent
func TestGetMultiWriteFails(t *testing.T) {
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
		_, err := client.GetMulti([]string{"k1", "k2"}, []uint16{0, 0}, map[string]*gomemcached.MCResponse{}, nil,
			time.Time{}, 0)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "write failed") {
			t.Fatalf("GetMulti = %v, expected the write error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("GetMulti hung after a failed write")
	}
	if client.IsHealthy() {
		t.Error("healthy after a failed write")
	}
}

// A deadline that an earlier user of the connection left on it, long past, doesn't fail the write
func TestGetMultiStaleDeadline(t *testing.T) {
	client, conn := fakeKV(t, kvRespond)
	conn.SetDeadline(time.Now().Add(-time.Hour))

	keys := []string{"key0", "key1", "missing2"}
	rv := map[string]*gomemcached.MCResponse{}
	if _, err := client.GetMulti(keys, make([]uint16, len(keys)), rv, nil, time.Now().Add(5*time.Second),
		time.Second); err != nil {
		t.Fatalf("GetMulti: %v", err)
	}
	checkGetBulk(t, keys, rv)
	if !client.IsHealthy() {
		t.Error("unhealthy")
	}
}

// GetMulti leaves no deadline on the connection for its next user
func TestGetMultiClearsWriteDeadline(t *testing.T) {
	client, _ := fakeKV(t, kvRespond)
	if _, err := client.GetMulti([]string{"key0", "key1"}, make([]uint16, 2), map[string]*gomemcached.MCResponse{}, nil,
		time.Now().Add(50*time.Millisecond), 0); err != nil {
		t.Fatalf("GetMulti: %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	if err := client.Transmit(&gomemcached.MCRequest{Opcode: gomemcached.NOOP, Opaque: 1}); err != nil {
		t.Fatalf("write after GetMulti: %v", err)
	}
}

// badThenDeafKV answers the first request with a response to no request, then stops reading
func badThenDeafKV(t *testing.T) *Client {
	client, _ := rawKV(t, func(conn net.Conn, br *bufio.Reader) {
		req := &gomemcached.MCRequest{}
		if _, err := req.Receive(br, make([]byte, gomemcached.HDR_LEN)); err != nil {
			return
		}
		res := kvResponse(req)
		res.Opaque += 1 << 20
		conn.Write(res.Bytes())
		time.Sleep(10 * time.Second)
	})
	return client
}

func manyKeys(n int) ([]string, []uint16) {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = "key" + strconv.Itoa(i) + strings.Repeat("x", 100)
	}
	return keys, make([]uint16, n)
}

// A response the receiver can't take stops a batch at once, with that error, even while its requests are still being
// written (to a server that no longer reads)
func TestGetMultiReceiverFailsDuringWrite(t *testing.T) {
	client := badThenDeafKV(t)
	keys, vbs := manyKeys(50000)
	start := time.Now()
	_, err := client.GetMulti(keys, vbs, map[string]*gomemcached.MCResponse{}, nil, time.Now().Add(8*time.Second), 0)
	if el := time.Since(start); err == nil || !strings.Contains(err.Error(), "unexpected response") || el > 3*time.Second {
		t.Fatalf("GetMulti = %v after %v, expected the unexpected response at once", err, el)
	}
}

func TestGetBulkReceiverFailsDuringWrite(t *testing.T) {
	client := badThenDeafKV(t)
	keys, _ := manyKeys(50000)
	client.SetDeadline(time.Now().Add(8 * time.Second))
	start := time.Now()
	err := client.GetBulk(0, keys, map[string]*gomemcached.MCResponse{}, nil)
	if el := time.Since(start); err == nil || !strings.Contains(err.Error(), "Out of Bounds") || el > 3*time.Second {
		t.Fatalf("GetBulk = %v after %v, expected the bad opaque at once", err, el)
	}
}

// A stale read deadline on the connection doesn't fail a GetMulti without one of its own
func TestGetMultiStaleReadDeadline(t *testing.T) {
	client, conn := fakeKV(t, kvRespond)
	conn.SetReadDeadline(time.Now().Add(-time.Hour))
	keys := []string{"key0", "key1"}
	rv := map[string]*gomemcached.MCResponse{}
	if _, err := client.GetMulti(keys, make([]uint16, 2), rv, nil, time.Time{}, 0); err != nil {
		t.Fatalf("GetMulti: %v", err)
	}
	checkGetBulk(t, keys, rv)
}

// partialWriteConn sends the first limit bytes written to it, then fails
type partialWriteConn struct {
	net.Conn
	limit int
}

func (c *partialWriteConn) Write(b []byte) (int, error) {
	if len(b) <= c.limit {
		c.limit -= len(b)
		return c.Conn.Write(b)
	}
	n, _ := c.Conn.Write(b[:c.limit])
	c.limit = 0
	return n, fmt.Errorf("write failed")
}

type hookReport struct {
	key  string
	n    int
	size int
	err  error
}

func recordTransmits(t *testing.T) *[]hookReport {
	var mu sync.Mutex
	var reports []hookReport
	TransmitHook = func(req *gomemcached.MCRequest, n int, err error) {
		mu.Lock()
		reports = append(reports, hookReport{string(req.Key), n, req.Size(), err})
		mu.Unlock()
	}
	t.Cleanup(func() { TransmitHook = nil })
	return &reports
}

// TransmitHook reports every request of a batch with the bytes of it that were sent, and the write's error for those
// not sent in full
func TestBatchTransmitHook(t *testing.T) {
	keys := []string{"key0", "key1", "key2", "key3"}

	// all sent
	client, _ := fakeKV(t, kvRespond)
	reports := recordTransmits(t)
	if _, err := client.GetMulti(keys, make([]uint16, 4), map[string]*gomemcached.MCResponse{}, nil, time.Time{},
		0); err != nil {
		t.Fatalf("GetMulti: %v", err)
	}
	if len(*reports) != 5 {
		t.Fatalf("%d reports, expected 5", len(*reports))
	}
	for _, r := range *reports {
		if r.n != r.size || r.err != nil {
			t.Errorf("%q reported %d of %d bytes, %v", r.key, r.n, r.size, r.err)
		}
	}

	// the write stops part way through the third request
	for _, getBulk := range []bool{false, true} {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		go func() {
			if conn, err := ln.Accept(); err == nil {
				io.Copy(io.Discard, conn)
				conn.Close()
			}
		}()
		raw, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		size := (&gomemcached.MCRequest{Opcode: gomemcached.GET, Key: []byte("key0")}).Size()
		client, err := Wrap(&partialWriteConn{Conn: raw, limit: 2*size + 5})
		if err != nil {
			t.Fatalf("Wrap: %v", err)
		}
		*reports = nil
		if getBulk {
			err = client.GetBulk(0, keys, map[string]*gomemcached.MCResponse{}, nil)
		} else {
			_, err = client.GetMulti(keys, make([]uint16, 4), map[string]*gomemcached.MCResponse{}, nil, time.Time{}, 0)
		}
		raw.Close()
		ln.Close()
		if err == nil {
			t.Fatalf("getBulk %v: no error from a failed write", getBulk)
		}
		exp := []int{size, size, 5, 0, 0}
		if len(*reports) != len(exp) {
			t.Fatalf("getBulk %v: %d reports, expected %d", getBulk, len(*reports), len(exp))
		}
		for i, r := range *reports {
			if r.n != exp[i] || (r.n < r.size) != (r.err != nil) {
				t.Errorf("getBulk %v: request %d (%q) reported %d bytes, %v; expected %d", getBulk, i, r.key, r.n, r.err,
					exp[i])
			}
		}
	}
}

// After GetMulti the deadline SetDeadline remembers is clear, like the connection's: setting one again applies it
func TestGetMultiDeadlineCache(t *testing.T) {
	client, _ := fakeKV(t, kvRespond)
	dl := time.Now().Add(-time.Hour)
	client.SetDeadline(dl)
	if _, err := client.GetMulti([]string{"key0", "key1"}, make([]uint16, 2), map[string]*gomemcached.MCResponse{}, nil,
		time.Time{}, 0); err != nil {
		t.Fatalf("GetMulti: %v", err)
	}

	// the same deadline, in the past, must make the next read fail at once (rather than be skipped as already set)
	client.SetDeadline(dl)
	done := make(chan error, 1)
	go func() {
		_, err := client.Receive()
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "timeout") {
			t.Fatalf("Receive = %v, expected a timeout", err)
		}
	case <-time.After(2 * time.Second):
		client.Close()
		t.Fatal("Receive had no deadline")
	}
}

// writeBatch gives each piece DefaultWriteTimeout, rather than the whole batch
func TestWriteBatchChunks(t *testing.T) {
	client, conn := fakeKV(t, kvRespond)
	old := DefaultWriteTimeout
	DefaultWriteTimeout = time.Second
	defer func() { DefaultWriteTimeout = old }()

	before := atomic.LoadInt32(&conn.writes)
	keys, vbs := manyKeys(5000) // well over one piece
	if _, err := client.GetMulti(keys, vbs, map[string]*gomemcached.MCResponse{}, nil, time.Time{}, 0); err != nil {
		t.Fatalf("GetMulti: %v", err)
	}
	if w := atomic.LoadInt32(&conn.writes) - before; w < 2 {
		t.Errorf("%d writes, expected one per %d bytes", w, writeChunkSize)
	}
}

// lateErrConn writes everything, but reports an error (as a TLS write can, after its last record)
type lateErrConn struct {
	net.Conn
}

func (c *lateErrConn) Write(b []byte) (int, error) {
	n, _ := c.Conn.Write(b)
	return n, fmt.Errorf("late error")
}

// A write that sends every byte but fails is reported with its error, on the batch's last request
func TestBatchTransmitHookLateError(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	go func() {
		if conn, err := ln.Accept(); err == nil {
			io.Copy(io.Discard, conn)
			conn.Close()
		}
	}()
	raw, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer raw.Close()
	client, _ := Wrap(&lateErrConn{raw})
	reports := recordTransmits(t)
	client.GetMulti([]string{"key0", "key1"}, make([]uint16, 2), map[string]*gomemcached.MCResponse{}, nil, time.Time{},
		0)
	if n := len(*reports); n != 3 || (*reports)[n-1].err == nil {
		t.Fatalf("reports %v, expected the last of 3 with the write's error", *reports)
	}
}

// Of a batch's not my v-bucket responses, only the first keeps the node's map
func TestGetMultiOneNMVBMap(t *testing.T) {
	client, _ := fakeKV(t, func(req *gomemcached.MCRequest) []*gomemcached.MCResponse {
		res := kvResponse(req)
		if strings.HasPrefix(string(req.Key), "moved") {
			res.Status = gomemcached.NOT_MY_VBUCKET
			res.Body = []byte(`{"vBucketServerMap":{"serverList":["a:1"]}}`)
		}
		return []*gomemcached.MCResponse{res}
	})
	keys := []string{"key0", "moved1", "moved2", "key3", "moved4"}
	retry, err := client.GetMulti(keys, make([]uint16, len(keys)), map[string]*gomemcached.MCResponse{}, nil,
		time.Time{}, 0)
	if err != nil || len(retry) != 3 {
		t.Fatalf("GetMulti = %v, %v", retry, err)
	}
	if len(retry[0].Res.Body) == 0 || len(retry[1].Res.Body) != 0 || len(retry[2].Res.Body) != 0 {
		t.Errorf("bodies %d, %d, %d bytes, expected only the first", len(retry[0].Res.Body), len(retry[1].Res.Body),
			len(retry[2].Res.Body))
	}
	if !client.IsHealthy() {
		t.Error("unhealthy")
	}
}

// The not my v-bucket bodies GetMulti drops go back to the data pool they came from
func TestGetMultiNMVBMapsToPool(t *testing.T) {
	client, _ := fakeKV(t, func(req *gomemcached.MCRequest) []*gomemcached.MCResponse {
		res := kvResponse(req)
		if strings.HasPrefix(string(req.Key), "moved") {
			res.Status = gomemcached.NOT_MY_VBUCKET
			res.Body = []byte(`{"vBucketServerMap":{"serverList":["a:1"]}}`)
		}
		return []*gomemcached.MCResponse{res}
	})
	// the buffers given out, by their first byte's address, and those given back
	var mu sync.Mutex
	given := map[*byte]int{}
	var returned int32
	client.EnableDataPool(func(n uint64) ([]byte, error) {
		b := make([]byte, n)
		mu.Lock()
		given[&b[0]] = len(b)
		mu.Unlock()
		return b, nil
	}, func(b []byte) {
		mu.Lock()
		defer mu.Unlock()
		if n, ok := given[&b[0]]; !ok || n != len(b) {
			t.Errorf("a %d byte slice returned that isn't a whole buffer given out", len(b))
		}
		atomic.AddInt32(&returned, 1)
	})

	keys := []string{"key0", "moved1", "moved2", "key3", "moved4"}
	retry, err := client.GetMulti(keys, make([]uint16, len(keys)), map[string]*gomemcached.MCResponse{}, nil,
		time.Time{}, 0)
	if err != nil || len(retry) != 3 {
		t.Fatalf("GetMulti = %v, %v", retry, err)
	}
	if n := atomic.LoadInt32(&returned); n != 2 {
		t.Errorf("%d bodies returned to the pool, expected the 2 dropped", n)
	}
}

// zeroWriteConn takes nothing and reports no error
type zeroWriteConn struct {
	net.Conn
}

func (c *zeroWriteConn) Write(b []byte) (int, error) {
	return 0, nil
}

// A connection that makes no progress fails the write instead of being written to forever
func TestWriteBatchNoProgress(t *testing.T) {
	_, conn := fakeKV(t, kvRespond)
	client, err := Wrap(&zeroWriteConn{conn})
	if err != nil {
		t.Fatalf("Wrap: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := client.writeAll([]byte("request"))
		done <- err
	}()
	select {
	case err := <-done:
		if err != io.ErrShortWrite {
			t.Fatalf("writeAll = %v, expected %v", err, io.ErrShortWrite)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("writeAll spun on a connection that takes nothing")
	}
	if client.IsHealthy() {
		t.Error("healthy after a failed write")
	}
}

// GetBulk leaves the deadline the caller set with SetDeadline in place for later writes
func TestGetBulkKeepsDeadline(t *testing.T) {
	client, conn := fakeKV(t, kvRespond)
	old := DefaultWriteTimeout
	DefaultWriteTimeout = time.Second
	defer func() { DefaultWriteTimeout = old }()

	client.SetDeadline(time.Now().Add(200 * time.Millisecond))
	if err := client.GetBulk(0, []string{"key0", "key1"}, map[string]*gomemcached.MCResponse{}, nil); err != nil {
		t.Fatalf("GetBulk: %v", err)
	}
	time.Sleep(300 * time.Millisecond)

	// a write that doesn't set a deadline of its own
	_, err := conn.Write((&gomemcached.MCRequest{Opcode: gomemcached.NOOP, Opaque: 1}).Bytes())
	if ne, ok := err.(net.Error); !ok || !ne.Timeout() {
		t.Fatalf("write after the deadline = %v, expected a timeout", err)
	}
}

// The batch is sized right for requests with a collection (more header bytes, the same for every key)
func TestGetMultiCollectionContext(t *testing.T) {
	var requests int32
	client, _ := fakeKV(t, func(req *gomemcached.MCRequest) []*gomemcached.MCResponse {
		if req.Opcode != gomemcached.NOOP {
			atomic.AddInt32(&requests, 1)
		}
		return kvRespond(req)
	})
	atomic.StoreUint32(&client.collectionsEnabled, 1)
	ctx := &ClientContext{CollId: 300}

	keys := []string{"key0", "key1", "a-longer-key2"}
	rv := map[string]*gomemcached.MCResponse{}
	if _, err := client.GetMulti(keys, make([]uint16, len(keys)), rv, nil, time.Now().Add(5*time.Second), time.Second,
		ctx); err != nil {
		t.Fatalf("GetMulti: %v", err)
	}
	if err := client.GetBulk(0, keys, map[string]*gomemcached.MCResponse{}, nil, ctx); err != nil {
		t.Fatalf("GetBulk: %v", err)
	}
	if n := atomic.LoadInt32(&requests); n != int32(2*len(keys)) {
		t.Errorf("%d requests read, expected %d", n, 2*len(keys))
	}
	if !client.IsHealthy() {
		t.Error("unhealthy")
	}
}

// A GetBulk retried into the same rv gives the responses it replaces back to the data pool
func TestGetBulkRetryRecycles(t *testing.T) {
	client, _ := fakeKV(t, kvRespond)
	var returned int32
	client.EnableDataPool(func(n uint64) ([]byte, error) { return make([]byte, n), nil },
		func([]byte) { atomic.AddInt32(&returned, 1) })

	keys := []string{"key0", "key1", "key2"}
	rv := map[string]*gomemcached.MCResponse{}
	for i := 0; i < 2; i++ {
		if err := client.GetBulk(0, keys, rv, nil); err != nil {
			t.Fatalf("GetBulk: %v", err)
		}
	}
	checkGetBulk(t, keys, rv)
	if n := atomic.LoadInt32(&returned); n != int32(len(keys)) {
		t.Errorf("%d responses returned to the pool, expected the %d replaced", n, len(keys))
	}
}

// Transmit, as GetBulk, leaves the deadline the caller set with SetDeadline in place for later writes
func TestTransmitKeepsDeadline(t *testing.T) {
	client, conn := fakeKV(t, kvRespond)
	old := DefaultWriteTimeout
	DefaultWriteTimeout = time.Second
	defer func() { DefaultWriteTimeout = old }()

	client.SetDeadline(time.Now().Add(200 * time.Millisecond))
	if err := client.Transmit(&gomemcached.MCRequest{Opcode: gomemcached.NOOP, Opaque: 1}); err != nil {
		t.Fatalf("Transmit: %v", err)
	}
	time.Sleep(300 * time.Millisecond)

	// a write that doesn't set a deadline of its own
	_, err := conn.Write((&gomemcached.MCRequest{Opcode: gomemcached.NOOP, Opaque: 2}).Bytes())
	if ne, ok := err.(net.Error); !ok || !ne.Timeout() {
		t.Fatalf("write after the deadline = %v, expected a timeout", err)
	}
}

// A key asked for twice in one GetMulti batch gives its first response back to the data pool
func TestGetMultiRepeatedKeyRecycles(t *testing.T) {
	client, _ := fakeKV(t, kvRespond)
	var returned int32
	client.EnableDataPool(func(n uint64) ([]byte, error) { return make([]byte, n), nil },
		func([]byte) { atomic.AddInt32(&returned, 1) })

	keys := []string{"key0", "key1", "key0"}
	rv := map[string]*gomemcached.MCResponse{}
	if _, err := client.GetMulti(keys, make([]uint16, len(keys)), rv, nil, time.Now().Add(5*time.Second), time.Second); err != nil {
		t.Fatalf("GetMulti: %v", err)
	}
	if len(rv) != 2 {
		t.Errorf("%d responses, expected 2", len(rv))
	}
	if n := atomic.LoadInt32(&returned); n != 1 {
		t.Errorf("%d responses returned to the pool, expected the 1 replaced", n)
	}
}
