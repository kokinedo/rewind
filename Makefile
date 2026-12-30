# Convenience targets. Everything here is a plain go command; see README.md.
BIN := bin/rewind$(if $(filter Windows_NT,$(OS)),.exe,)

.PHONY: build test test-short sim chaos demo-record demo-serve db
build:
	go build -o $(BIN) ./cmd/rewind
db:
	docker compose up -d --wait
test:
	go vet ./... && go test -count=1 ./...
test-short:
	go test -count=1 -short ./...
sim: build
	$(BIN) sim --seeds 10000
chaos: build
	$(BIN) chaos --runs 400
demo-record: build
	$(BIN) record-demo --out demo
demo-serve:
	cd demo && python -m http.server 8765
