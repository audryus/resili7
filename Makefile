
# Run all tests in the repository once to ensure correctness.
# Using -count=1 to bypass test caching and get fresh results.
test:
	go test -count=1 -v ./... 
	
# Analyzes memory allocation and heap escapes.
# This is crucial to verify our "near-zero-allocation" goal in the hot-path.
# We use double -m flags for detailed escape analysis output.
check-escape:
	go build -gcflags="-m -m" ./... 2>&1 | grep -v "skip"

# Executes CPU profiling during the Full Stack Benchmark.
# This identifies bottlenecks, contention, and areas for optimization.
# Outputs a 'cpu.pprof' file for further analysis.
profile:
	go test -bench=BenchmarkHttpFullStack -cpuprofile http_cpu.pprof ./
	go test -bench=BenchmarkGrpcFullStack -cpuprofile grpc_cpu.pprof ./
	go test -bench=BenchmarkWsFullStack -cpuprofile ws_cpu.pprof ./
	@echo "Profile generated in cpu.pprof. Use 'make profile-web' for visual analysis."

# Launches the pprof web interface.
# Usage: make profile-web PROFILE=http_cpu.pprof (defaults to cpu.pprof).
# Requires Graphviz to be installed for visual graph generation.
PROFILE ?= cpu.pprof
profile-web:
	go tool pprof -http=:8080 $(PROFILE)

# Pinned govulncheck version so local scans reproduce CI exactly.
# Override with: make vuln GOVULNCHECK_VERSION=vX.Y.Z
GOVULNCHECK_VERSION ?= v1.8.0

# Runs the same vulnerability scan as CI against all packages.
vuln:
	go run golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION) ./...

# Cleans test caches and removes profiling artifacts.
clean:
	go clean -testcache
	rm -f cpu.pprof http_cpu.pprof grpc_cpu.pprof ws_cpu.pprof

update:
	@git fetch origin trunk
	@git checkout trunk
	@git pull --ff-only origin trunk

# Updates .lazyver.yaml from history and installs the lazyver git hooks.
version:
	@lazyver semver -o

# Runs the same version check as CI on PRs.
release-check:
	@sh .github/scripts/check-version.sh

# Creates a release tag from trunk.
# Checks out trunk first, validates, tags and pushes.
# Usage: make release VERSION=v1.0.0
release: update test
ifndef VERSION
	$(error VERSION is required. Usage: make release VERSION=v1.0.0)
endif
	@if ! echo "$(VERSION)" | grep -Eq '^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$$'; then \
		echo "Invalid version: '$(VERSION)'. Expected format vX.Y.Z"; exit 1; fi
	@if git rev-parse "$(VERSION)" >/dev/null 2>&1; then \
		echo "Tag $(VERSION) already exists."; exit 1; fi
	@git tag -a "$(VERSION)" -m "Release $(VERSION) (commit $$(git rev-parse --short HEAD))"
	@git push origin "$(VERSION)"
	@echo "Released $(VERSION)"
