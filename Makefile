GO ?= go
GOFLAGS ?=

.PHONY: all build vet test race cross no-cgo tidy clean

all: build vet test

build:
	CGO_ENABLED=0 $(GO) build ./...

vet:
	CGO_ENABLED=0 $(GO) vet ./...

test:
	CGO_ENABLED=0 $(GO) test -count=1 ./...

race:
	CGO_ENABLED=1 $(GO) test -race -count=1 ./...

cross:
	CGO_ENABLED=0 GOOS=windows GOARCH=amd64 $(GO) build ./...
	CGO_ENABLED=0 GOOS=windows GOARCH=arm64 $(GO) build ./...
	CGO_ENABLED=0 GOOS=android GOARCH=arm64 $(GO) build ./...
	CGO_ENABLED=0 GOOS=linux   GOARCH=arm64 $(GO) build ./...

no-cgo:
	@bad="$$(CGO_ENABLED=0 $(GO) list -deps -f '{{if eq .ImportPath "C"}}{{.ImportPath}}{{end}}' ./...)"; \
	if [ -n "$$bad" ]; then echo "cgo package C found" >&2; exit 1; fi

tidy:
	$(GO) mod tidy

clean:
	rm -f agent-fleet agent-fleet.exe coverage.out
