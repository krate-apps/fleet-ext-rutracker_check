.PHONY: build pack
build:
	mkdir -p bin
	go build -trimpath -o bin/rutracker_check-worker ./cmd/rutracker_check-worker

pack:
	bash scripts/pack.sh dist
