.PHONY: release help install build clean lint fmt generate manifests verify-generated vet test e2e

# Matches the k8s.io libraries in go.mod.
CONTROLLER_TOOLS_VERSION ?= v0.22.0
CONTROLLER_GEN = go run sigs.k8s.io/controller-tools/cmd/controller-gen@$(CONTROLLER_TOOLS_VERSION)

# Optional release-note appended to the tag subject (e.g. MESSAGE="bump k8s deps").
# The tag is always annotated (-m) so it works when tag.gpgsign is enabled, which
# forces signed/annotated tags and rejects a lightweight `git tag vX.Y.Z`.
MESSAGE ?=
TAG_MSG := $(if $(MESSAGE),operator v$(VERSION): $(MESSAGE),operator v$(VERSION))

help:
	@echo "Available targets:"
	@echo "  release VERSION=x.y.z [MESSAGE=\"...\"] - Release operator: commit, tag v*, and push"
	@echo "  install                                 - Download the Go modules and fetch controller-gen"
	@echo "  build                                   - Build every package (go build ./...)"
	@echo "  clean                                   - Remove Go build artifacts (go clean ./...)"
	@echo "  lint                                    - Run what CI checks: go.mod tidy, vet, generated files"
	@echo "  fmt                                     - Format the Go sources with gofmt (CI does not check formatting)"
	@echo "  generate                                - Regenerate deepcopy code for the API types"
	@echo "  manifests                               - Regenerate the CRDs in config/crd/bases"
	@echo "  verify-generated                        - Fail if generated files are out of date"
	@echo "  vet                                     - Run go vet"
	@echo "  test                                    - Run all tests"
	@echo "  e2e E2E_SYNAPSE_IMAGE=<image>           - Run a SynapseProxy end to end on a k3s cluster in a container"
	@echo "  help                                    - Show this help message"

release:
	@if [ -z "$(VERSION)" ]; then \
		echo "Error: VERSION is required. Usage: make release VERSION=x.y.z [MESSAGE=\"...\"]"; \
		exit 1; \
	fi
	@if [ "$$(git branch --show-current)" != "main" ]; then \
		echo "Error: release from main. This target pushes main and the tag; from another branch the tag would point at a commit no branch has."; \
		exit 1; \
	fi
	@echo "Releasing operator version $(VERSION)..."
	@git commit --allow-empty -m "chore: release operator $(VERSION)"
	@git tag -m "$(TAG_MSG)" v$(VERSION)
	@git push origin main
	@git push origin tag v$(VERSION)
	@echo "Operator version $(VERSION) released successfully!"

generate:
	$(CONTROLLER_GEN) object paths=./api/...

manifests:
	$(CONTROLLER_GEN) crd paths=./api/... output:crd:artifacts:config=config/crd/bases

# `git status`, not `git diff`: a generated file nobody committed is stale too.
GENERATED = config/crd/bases ':(glob)api/**/zz_generated.*.go'

verify-generated: generate manifests
	@if [ -n "$$(git status --porcelain -- $(GENERATED))" ]; then \
		git status --short -- $(GENERATED); \
		echo "Generated files are out of date: run 'make generate manifests' and commit the result."; \
		exit 1; \
	fi

install:
	go mod download
	$(CONTROLLER_GEN) --version

build:
	go build ./...

clean:
	go clean ./...

# The same steps, in the same order, as the lint job in .github/workflows/build.yaml.
lint:
	go mod tidy
	git diff --exit-code -- go.mod go.sum
	$(MAKE) vet
	$(MAKE) verify-generated

# CI does not check formatting; this only rewrites the files.
fmt:
	gofmt -w .

# With the e2e tag as well, so that the end-to-end test is at least compiled.
vet:
	go vet -tags e2e ./...

test:
	go test ./...

# Needs docker, kubectl and a Synapse image the local Docker has or can pull.
e2e:
	test/e2e/run.sh
