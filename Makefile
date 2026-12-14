.PHONY: build test race android

build:
	go build -o bin/ ./cmd/...

test:
	go test ./...

race:
	go test -race ./...

android:
	gomobile bind -target=android -o agent.aar ./sdk
