// Command codex-mcp is a native Go MCP server and shared local daemon
// bridging MCP clients to OpenAI's persistent `codex app-server`.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/flipped0119/codex-mcp/internal/config"
	"github.com/flipped0119/codex-mcp/internal/daemon"
	"github.com/flipped0119/codex-mcp/internal/mcp"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	if len(args) > 0 {
		switch args[0] {
		case "--version", "-v", "version":
			fmt.Printf("%s %s\n", config.ServerName, config.ServerVersion)
			return 0
		case "daemon":
			return runDaemonCmd(args[1:])
		case "standalone":
			return runStandalone()
		case "-h", "--help", "help":
			printUsage()
			return 0
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	if !daemon.ShouldUseDaemonMode(args, os.Getenv) {
		if err := mcp.NewServer().ServeStdio(ctx, nil); err != nil {
			fmt.Fprintf(os.Stderr, "%s: %v\n", config.ServerName, err)
			return 1
		}
		return 0
	}

	socketPath := daemon.ResolveDaemonSocketPath(os.Getenv)
	if err := daemon.RunDaemonProxy(ctx, socketPath); err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", config.ServerName, err)
		return 1
	}
	return 0
}

func runDaemonCmd(args []string) int {
	fs := flag.NewFlagSet("daemon", flag.ContinueOnError)
	socketFlag := fs.String("socket", "", "Unix domain socket path (use 'auto' for profile default when combining with --http)")
	httpFlag := fs.String("http", "", "Streamable HTTP MCP listen address (e.g. 127.0.0.1:8765)")
	tokenFileFlag := fs.String("token-file", "", "Optional path to Bearer token file for HTTP MCP auth")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	socketPath := strings.TrimSpace(*socketFlag)
	httpAddr := strings.TrimSpace(*httpFlag)
	if httpAddr == "" {
		httpAddr = strings.TrimSpace(os.Getenv("CODEX_MCP_HTTP_ADDR"))
	}
	if socketPath == "auto" {
		socketPath = daemon.ResolveDaemonSocketPath(os.Getenv)
	} else if socketPath == "" && httpAddr == "" {
		socketPath = daemon.ResolveDaemonSocketPath(os.Getenv)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	if err := daemon.StartDaemon(ctx, daemon.Options{
		SocketPath: socketPath,
		HTTPAddr:   httpAddr,
		TokenFile:  strings.TrimSpace(*tokenFileFlag),
	}); err != nil {
		fmt.Fprintf(os.Stderr, "%s daemon: %v\n", config.ServerName, err)
		return 1
	}
	return 0
}

func runStandalone() int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	if err := mcp.NewServer().ServeStdio(ctx, nil); err != nil {
		fmt.Fprintf(os.Stderr, "%s standalone: %v\n", config.ServerName, err)
		return 1
	}
	return 0
}

func printUsage() {
	fmt.Printf(`%s %s — Native Go MCP server & shared daemon for OpenAI codex app-server

Usage:
  codex-mcp                                    Run stdio MCP proxy (auto-spawns shared daemon)
  codex-mcp --standalone | standalone          Run standalone in-process stdio MCP server
  codex-mcp daemon [--socket <path>]           Run shared local Unix-socket daemon
                   [--http <addr>]             Enable Streamable HTTP MCP transport (/mcp, /healthz)
                   [--token-file <path>]       Optional Bearer token file for HTTP auth
  codex-mcp --version | version                Print version
`, config.ServerName, config.ServerVersion)
}
