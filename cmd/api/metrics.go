package main

import (
	"context"
	"errors"
	"net"
	"net/http"

	"github.com/Fuwad13/quezen/internal/metrics"
	"go.uber.org/zap"
)

func startMetrics(ctx context.Context, addr string, logger *zap.SugaredLogger) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		logger.Errorw("metrics are off", "addr", addr, "error", err)
		return
	}

	mux := http.NewServeMux()
	mux.Handle("GET /metrics", metrics.Handler())
	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
	}
	context.AfterFunc(ctx, func() { _ = srv.Close() })
	go func() {
		if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			logger.Errorw("metrics server error", "error", err)
		}
	}()

	logger.Infow("metrics server is listening", "addr", ln.Addr().String())
}
