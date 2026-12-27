package ratelimiter

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

const testPoolSize = 5

type attemptCounter struct{ attempts atomic.Int64 }

func (c *attemptCounter) DialHook(next redis.DialHook) redis.DialHook { return next }

func (c *attemptCounter) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == "evalsha" {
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
		t.Errorf("script run %d times, want %d", got, want)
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

type tlsProxy struct {
	addr  string
	roots *x509.CertPool

	mu    sync.Mutex
	conns []*tls.Conn
	open  sync.WaitGroup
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
		p.mu.Lock()
		p.conns = append(p.conns, conn)
		p.open.Add(1)
		p.mu.Unlock()
		defer p.open.Done()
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
	for _, conn := range conns {
		closeConn(conn)
	}
	p.open.Wait()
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
			direct := newTestRedisStore(t)
			opts := testRedisOptions(t)
			proxy := newTLSProxy(t, opts.Addr)
			opts.Addr = proxy.addr
			opts.TLSConfig = &tls.Config{RootCAs: proxy.roots, ServerName: "127.0.0.1"}
			store, counter := newCountedStore(t, opts, direct.prefix)
			fillPool(t, store.client)
			if closed := proxy.closeAll(closeConn); closed != testPoolSize {
				t.Fatalf("proxy closed %d connections, want %d", closed, testPoolSize)
			}
			key := enforced("a", 5, time.Minute)

			wantAllowed(t, take(t, store, key)[0], 4)

			wantAttempts(t, counter, testPoolSize+1)
			wantAllowed(t, take(t, direct, key)[0], 3)
		})
	}
}

func TestTakeGivesUpWhenEveryConnectionCloses(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		linger int
		closed func(error) bool
	}{
		"closed during setup": {linger: -1, closed: func(err error) bool { return errors.Is(err, io.EOF) }},
		"reset during setup": {linger: 0, closed: func(err error) bool {
			var sysErr *os.SyscallError
			return errors.As(err, &sysErr)
		}},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			addr := serve(t, func(conn net.Conn) {
				conn.Read(make([]byte, 4096))
				conn.(*net.TCPConn).SetLinger(tt.linger)
				conn.Close()
			})
			store, counter := newCountedStore(t, &redis.Options{Addr: addr}, KeyPrefix)

			if _, err := store.Take(t.Context(), []Take{enforced("a", 1, time.Minute)}); !tt.closed(err) {
				t.Fatalf("Take() error = %v, want a closed connection", err)
			}
			wantAttempts(t, counter, testPoolSize+1)
		})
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
