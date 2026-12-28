GO ?= go
BINARY := codex-mcp
INSTALL_DIR ?= $(HOME)/.local/bin

.PHONY: build install test test-race test-live vet clean

build:
	$(GO) build -trimpath -o $(BINARY) ./cmd/codex-mcp

install: build
	mkdir -p $(INSTALL_DIR)
	cp $(BINARY) $(INSTALL_DIR)/$(BINARY)
	chmod 755 $(INSTALL_DIR)/$(BINARY)

vet:
	$(GO) vet ./...

test:
	$(GO) test -count=1 -v ./...

test-race:
	$(GO) test -count=1 -race -v ./...

test-live:
	CODEX_MCP_LIVE_TEST=1 $(GO) test -count=1 -v -run TestLive ./...

clean:
	rm -f $(BINARY) coverage.out
