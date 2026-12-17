VERSION ?= dev
LDFLAGS := -s -w -X github.com/AliyunContainerService/image-syncer/cmd.Version=$(VERSION)

.PHONY: cmd build test clean

cmd: $(wildcard ./pkg/**/*.go ./cmd/*.go ./*.go)
	CGO_ENABLED=0 go build -trimpath -ldflags="$(LDFLAGS)" -o image-syncer ./main.go

build: cmd

test:
	go vet ./...
	go test -race -v ./...

clean:
	rm -f image-syncer
