package main

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"net/http/pprof"
	"time"

	tgv1 "github.com/KYS3K/tensorgate/api/tensorgate/v1"
	"github.com/KYS3K/tensorgate/internal/admin"
	"github.com/KYS3K/tensorgate/internal/gateway"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
)

func newAPIServer(h http.Handler) *http.Server {
	// request contexts derive from baseCtx, so cancelling it on shutdown ends open SSE streams;
	// otherwise Shutdown would wait for every stream to finish on its own
	baseCtx, cancelBase := context.WithCancel(context.Background())

	api := &http.Server{
		Addr:              ":8080",
		Handler:           h,
		ReadHeaderTimeout: 2 * time.Second,
		IdleTimeout:       60 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return baseCtx },
	}
	api.RegisterOnShutdown(cancelBase)
	return api
}

// expose :9090 only to Prometheus (firewall, k8s policy, etc)
func newMetricsServer() *http.Server {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.Handler())
	return &http.Server{
		Addr:              ":9090",
		Handler:           mux,
		ReadHeaderTimeout: 2 * time.Second,
	}
}

// pprof is bound to loopback only: profiles leak internals and /profile burns CPU,
// so reach it from outside via an SSH tunnel (ssh -L 6060:localhost:6060 host)
func newPprofServer(addr string) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 2 * time.Second,
	}
}

// the admin API only reads, see internal/admin; like pprof it is meant for loopback
func newAdminServer(addr string, src admin.Source) *http.Server {
	if !isLoopback(addr) {
		log.Printf("warning: -admin-addr %q is not a loopback address, and the admin API has no authentication", addr)
	}
	return &http.Server{
		Addr:              addr,
		Handler:           admin.NewHandler(src),
		ReadHeaderTimeout: 2 * time.Second,
	}
}

// serve runs all servers until ctx is cancelled (then shuts them down) or one of them fails to start
func serve(ctx context.Context, servers []*http.Server, g *grpcEndpoint) error {
	errc := make(chan error, len(servers)+1)
	for _, srv := range servers {
		go func() {
			log.Printf("listening on %s", srv.Addr)
			errc <- srv.ListenAndServe()
		}()
	}
	if g != nil {
		go func() {
			log.Printf("listening on %s (gRPC)", g.addr)
			errc <- g.listenAndServe()
		}()
	}

	select {
	case err := <-errc:
		// a server failed to start, e.g. the port is taken
		return err
	case <-ctx.Done():
	}

	log.Print("shutting down")
	// gRPC first: its stop is instant, and it must not wait for the HTTP shutdown timeout below
	if g != nil {
		g.shutdown()
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// if API shuts down first metrics still can be collected
	for _, srv := range servers {
		if err := srv.Shutdown(shutdownCtx); err != nil {
			log.Printf("shutdown %s: %v", srv.Addr, err)
		}
	}
	// http servers report ErrServerClosed and the gRPC server nil: both mean a clean stop
	n := len(servers)
	if g != nil {
		n++
	}
	for range n {
		if err := <-errc; err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Print(err)
		}
	}
	return nil
}

// grpcEndpoint is the gRPC server and the address it listens on
type grpcEndpoint struct {
	addr string
	srv  *grpc.Server
}

// maxStreams is per connection: grpc-go has no limit by default, and admission control is HTTP only
func newGRPCEndpoint(addr string, h *gateway.CompletionsHandler, maxStreams uint) *grpcEndpoint {
	srv := grpc.NewServer(grpc.MaxConcurrentStreams(uint32(maxStreams)))
	tgv1.RegisterCompletionsServer(srv, gateway.NewGRPCCompletions(h))
	return &grpcEndpoint{addr: addr, srv: srv}
}

func (g *grpcEndpoint) listenAndServe() error {
	lis, err := net.Listen("tcp", g.addr)
	if err != nil {
		return err
	}
	// nil after Stop; ErrServerStopped when Stop came first, on a signal right at the start
	if err := g.srv.Serve(lis); !errors.Is(err, grpc.ErrServerStopped) {
		return err
	}
	return nil
}

// shutdown stops the server and cuts the open streams at once, like the HTTP API server does with its SSE
// streams (see newAPIServer): a stream can run for minutes, and waiting for each one to finish on its own
// would hold the whole shutdown. Cutting cancels the contexts of the handlers, so they return.
func (g *grpcEndpoint) shutdown() {
	g.srv.Stop()
}

// isLoopback: ":6061" listens on every interface, so only an explicit loopback host counts
func isLoopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
