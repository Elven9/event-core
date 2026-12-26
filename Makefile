# Tools: buf, protoc-gen-go and golangci-lint must be on PATH.
.PHONY: generate generate-diff lint breaking test check

generate:
	buf generate

# Fails when the committed generated code differs from a fresh buf generate.
generate-diff: generate
	git diff --exit-code -- gen internal/gen
	@test -z "$$(git status --porcelain -- gen internal/gen)" || \
		{ echo "untracked generated files:"; git status --porcelain -- gen internal/gen; exit 1; }

lint:
	buf lint
	golangci-lint run ./...

# Compares against the local master branch. buf fails when the base has no
# .proto files at all, so the check is skipped until master has protos.
breaking:
	@if git ls-tree -r --name-only master -- proto | grep -q '\.proto$$'; then \
		buf breaking --against '.git#branch=master'; \
	else \
		echo "master has no .proto files yet; skipping buf breaking"; \
	fi

test:
	go test -race ./...

check:
	@test -z "$$(gofmt -l .)" || { echo "gofmt needed:"; gofmt -l .; exit 1; }
	go vet ./...
	$(MAKE) lint
	$(MAKE) generate-diff
	$(MAKE) test
