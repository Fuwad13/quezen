package ratelimiter

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

const testPoolSize = 5

type attemptCounter struct{ attempts atomic.Int64 }

func (c *attemptCounter) DialHook(next redis.DialHook) redis.DialHook { return next }

func (c *attemptCounter) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if name := cmd.Name(); name == "evalsha" || name == "zrem" {
			c.attempts.Add(1)
		}
		return next(ctx, cmd)
	}
}

func (c *attemptCounter) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func newCountedStore(t *testing.T, opts *redis.Options, prefix string) (*RedisStore, *attemptCounter) {
	t.Helper()
	opts.PoolSize = testPoolSize
	opts.MaxRetries = -1
	opts.DialerRetries = 1
	opts.ContextTimeoutEnabled = true
	client := redis.NewClient(opts)
	t.Cleanup(func() { client.Close() })
	counter := &attemptCounter{}
	client.AddHook(counter)
	return NewRedisStore(client, prefix), counter
}

func wantAttempts(t *testing.T, c *attemptCounter, want int64) {
	t.Helper()
	if got := c.attempts.Load(); got != want {
		t.Errorf("command run %d times, want %d", got, want)
	}
}

func testCertificate(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1)},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, roots
}

func serve(t *testing.T, handle func(net.Conn)) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go handle(conn)
		}
	}()
	return listener.Addr().String()
}

type proxiedConn struct {
	conn *tls.Conn
	done chan struct{}
}

type tlsProxy struct {
	addr  string
	roots *x509.CertPool

	mu    sync.Mutex
	conns []proxiedConn
}

func newTLSProxy(t *testing.T, upstream string) *tlsProxy {
	t.Helper()
	cert, roots := testCertificate(t)
	p := &tlsProxy{roots: roots}
	p.addr = serve(t, func(raw net.Conn) {
		conn := tls.Server(raw, &tls.Config{Certificates: []tls.Certificate{cert}})
		server, err := net.Dial("tcp", upstream)
		if err != nil {
			t.Errorf("dial redis: %v", err)
			conn.Close()
			return
		}
		done := make(chan struct{})
		defer close(done)
		p.mu.Lock()
		p.conns = append(p.conns, proxiedConn{conn: conn, done: done})
		p.mu.Unlock()
		go func() {
			io.Copy(conn, server)
			conn.Close()
		}()
		io.Copy(server, conn)
		server.Close()
	})
	t.Cleanup(func() { p.closeAll(func(conn *tls.Conn) { conn.Close() }) })
	return p
}

func (p *tlsProxy) closeAll(closeConn func(*tls.Conn)) int {
	p.mu.Lock()
	conns := p.conns
	p.conns = nil
	p.mu.Unlock()
	for _, c := range conns {
		closeConn(c.conn)
	}
	for _, c := range conns {
		<-c.done
	}
	return len(conns)
}

func fillPool(t *testing.T, client *redis.Client) {
	t.Helper()
	conns := make([]*redis.Conn, testPoolSize)
	for i := range conns {
		conns[i] = client.Conn()
		if err := conns[i].Ping(t.Context()).Err(); err != nil {
			t.Fatalf("ping through the proxy: %v", err)
		}
	}
	for _, conn := range conns {
		if err := conn.Close(); err != nil {
			t.Fatalf("return connection: %v", err)
		}
	}
	if idle := client.PoolStats().IdleConns; idle != testPoolSize {
		t.Fatalf("%d idle connections, want %d", idle, testPoolSize)
	}
}

func newStoreWithClosedConns(t *testing.T, closeConn func(*tls.Conn)) (store, direct *RedisStore, counter *attemptCounter) {
	t.Helper()
	direct = newTestRedisStore(t)
	opts := testRedisOptions(t)
	proxy := newTLSProxy(t, opts.Addr)
	opts.Addr = proxy.addr
	opts.TLSConfig = &tls.Config{RootCAs: proxy.roots, ServerName: "127.0.0.1"}
	store, counter = newCountedStore(t, opts, direct.prefix)
	fillPool(t, store.client)
	if closed := proxy.closeAll(closeConn); closed != testPoolSize {
		t.Fatalf("proxy closed %d connections, want %d", closed, testPoolSize)
	}
	return store, direct, counter
}

func TestTakeSkipsClosedConnections(t *testing.T) {
	t.Parallel()
	closers := map[string]func(*tls.Conn){
		"closed":  func(conn *tls.Conn) { conn.Close() },
		"cut off": func(conn *tls.Conn) { conn.NetConn().Close() },
		"reset": func(conn *tls.Conn) {
			conn.NetConn().(*net.TCPConn).SetLinger(0)
			conn.NetConn().Close()
		},
	}

	for name, closeConn := range closers {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store, direct, counter := newStoreWithClosedConns(t, closeConn)
			key := enforced("a", 5, time.Minute)

			wantAllowed(t, take(t, store, key)[0], 4)

			wantAttempts(t, counter, testPoolSize+1)
			wantAllowed(t, take(t, direct, key)[0], 3)
		})
	}
}

func TestLeaseCallsSkipClosedConnections(t *testing.T) {
	t.Parallel()
	open, closing := Lease{Key: "a", ID: "open"}, Lease{Key: "a", ID: "closing"}
	calls := map[string]struct {
		call func(ctx context.Context, s Store) error
		left int64
	}{
		"hold": {left: 2, call: func(ctx context.Context, s Store) error {
			room, err := s.Hold(ctx, open, 2, true, time.Minute)
			if err == nil && !room {
				return errors.New("no room")
			}
			return err
		}},
		"renew":   {left: 2, call: func(ctx context.Context, s Store) error { return s.Renew(ctx, []Lease{open}, time.Minute) }},
		"release": {left: 0, call: func(ctx context.Context, s Store) error { return s.Release(ctx, closing) }},
	}

	for name, tt := range calls {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store, direct, counter := newStoreWithClosedConns(t, func(conn *tls.Conn) { conn.Close() })
			hold(t, direct, closing, 1, time.Minute)

			if err := tt.call(t.Context(), store); err != nil {
				t.Fatalf("%s error = %v", name, err)
			}

			wantAttempts(t, counter, testPoolSize+1)
			if left := direct.client.ZCard(t.Context(), direct.prefix+"a").Val(); left != tt.left {
				t.Fatalf("%d leases in redis, want %d", left, tt.left)
			}
		})
	}
}

func TestLeaseKeysExpire(t *testing.T) {
	t.Parallel()
	s := newTestRedisStore(t)
	wantTTL := func(key string, ttl time.Duration) {
		t.Helper()
		if got := s.client.PTTL(t.Context(), s.prefix+key).Val(); got <= 0 || got > ttl {
			t.Fatalf("%s expires in %v, want in (0, %v]", key, got, ttl)
		}
	}

	hold(t, s, Lease{Key: "held", ID: "1"}, 1, time.Minute)
	wantTTL("held", time.Minute)
	if err := s.Renew(t.Context(), []Lease{{Key: "held", ID: "1"}, {Key: "restored", ID: "2"}}, time.Hour); err != nil {
		t.Fatalf("Renew() error = %v", err)
	}
	wantTTL("held", time.Hour)
	wantTTL("restored", time.Hour)
}

func TestTakeGivesUpWhenEveryConnectionCloses(t *testing.T) {
	t.Parallel()
	for name, linger := range map[string]int{"closed during setup": -1, "reset during setup": 0} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			addr := serve(t, func(conn net.Conn) {
				conn.Read(make([]byte, 4096))
				conn.(*net.TCPConn).SetLinger(linger)
				conn.Close()
			})
			store, counter := newCountedStore(t, &redis.Options{Addr: addr}, KeyPrefix)

			if _, err := store.Take(t.Context(), []Take{enforced("a", 1, time.Minute)}); err == nil {
				t.Fatal("Take() succeeded without a redis")
			}
			wantAttempts(t, counter, testPoolSize+1)
		})
	}
}

func TestConnectionClosed(t *testing.T) {
	t.Parallel()
	reset := os.NewSyscallError("read", syscall.ECONNRESET)
	timeout := os.NewSyscallError("read", syscall.ETIMEDOUT)
	tests := map[string]struct {
		err  error
		want bool
	}{
		"eof":                    {io.EOF, true},
		"cut off":                {io.ErrUnexpectedEOF, true},
		"closed by us":           {net.ErrClosed, true},
		"reset":                  {&net.OpError{Op: "read", Err: reset}, true},
		"reset during setup":     {reset, true},
		"timeout":                {&net.OpError{Op: "read", Err: os.ErrDeadlineExceeded}, false},
		"timeout during setup":   {timeout, false},
		"failed dial":            {&net.OpError{Op: "dial", Err: reset}, false},
		"handshake closed early": {&net.OpError{Op: "dial", Err: io.EOF}, false},
		"deadline":               {context.DeadlineExceeded, false},
		"other":                  {errors.New("ERR unknown command"), false},
	}
	for name, tt := range tests {
		if got := connectionClosed(fmt.Errorf("wrapped: %w", tt.err)); got != tt.want {
			t.Errorf("%s: connectionClosed() = %v, want %v", name, got, tt.want)
		}
	}
}

func TestTakeRunsOnceAfterOtherFailures(t *testing.T) {
	t.Parallel()
	closing := func(conn net.Conn) { conn.Close() }
	silent := func(conn net.Conn) { io.Copy(io.Discard, conn) }
	tests := map[string]struct {
		opts    func(t *testing.T) *redis.Options
		timeout time.Duration
	}{
		"refused dial": {
			opts: func(*testing.T) *redis.Options { return &redis.Options{Addr: "127.0.0.1:1"} },
		},
		"failed tls handshake": {
			opts: func(t *testing.T) *redis.Options {
				return &redis.Options{Addr: serve(t, closing), TLSConfig: &tls.Config{ServerName: "127.0.0.1"}}
			},
		},
		"read timeout": {
			opts: func(t *testing.T) *redis.Options {
				return &redis.Options{Addr: serve(t, silent), ReadTimeout: 50 * time.Millisecond}
			},
		},
		"context deadline": {
			opts:    func(t *testing.T) *redis.Options { return &redis.Options{Addr: serve(t, silent)} },
			timeout: 50 * time.Millisecond,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store, counter := newCountedStore(t, tt.opts(t), KeyPrefix)
			ctx := t.Context()
			if tt.timeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tt.timeout)
				defer cancel()
			}

			if _, err := store.Take(ctx, []Take{enforced("a", 1, time.Minute)}); err == nil {
				t.Fatal("Take() succeeded without a redis")
			}
			wantAttempts(t, counter, 1)
		})
	}

	t.Run("error reply", func(t *testing.T) {
		t.Parallel()
		direct := newTestRedisStore(t)
		if err := direct.client.LPush(t.Context(), direct.prefix+"a", "x").Err(); err != nil {
			t.Fatalf("write a list: %v", err)
		}
		store, counter := newCountedStore(t, testRedisOptions(t), direct.prefix)

		_, err := store.Take(t.Context(), []Take{enforced("a", 1, time.Minute)})
		if !redis.HasErrorPrefix(err, "WRONGTYPE") {
			t.Fatalf("Take() error = %v, want WRONGTYPE", err)
		}
		wantAttempts(t, counter, 1)
	})
}
