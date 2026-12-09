// Command tensorgate-mcp is an MCP server for looking at a running Tensorgate gateway: the state of its
// replicas and its recently finished requests. It speaks MCP over stdio, so an agent starts it as a
// child process; there is no network listener and nothing to authenticate. It only reads: it
// talks to the gateway's admin API (tensorgate -admin-addr) with GET and has no other power over it.
//
//	tensorgate -upstreams http://localhost:9001,http://localhost:9002 -admin-addr 127.0.0.1:6061
//	tensorgate-mcp -admin-url http://127.0.0.1:6061
//
// stdout belongs to the protocol, so everything this program says about itself goes to stderr.
package main

import (
	"context"
	"flag"
	"log"
	"net/url"
	"os"
	"os/signal"
	"syscall"

	"github.com/KYS3K/tensorgate/internal/mcptools"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func main() {
	adminURL := flag.String("admin-url", "http://127.0.0.1:6061", "where the gateway serves its admin API (tensorgate -admin-addr)")
	flag.Parse()
	log.SetOutput(os.Stderr)

	if u, err := url.Parse(*adminURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		log.Fatalf("-admin-url must be an http(s) URL like http://127.0.0.1:6061, got %q", *adminURL)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Run returns when the agent closes stdin, which is how a stdio server is meant to end
	if err := mcptools.New(*adminURL, nil, "v0.1.0").Run(ctx, &mcp.StdioTransport{}); err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}
