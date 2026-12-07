package test

import (
	"bufio"
	"fmt"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
)

const (
	modulePath          = "github.com/UrielJaloto/signal-radar"
	repositoryRoot      = "../.."
	internalPrefix      = "internal/"
	contractPrefix      = "internal/contract/"
	sharedService       = "lifecycle"
	layerDomain         = "domain"
	layerServices       = "services"
	layerPresentation   = "presentation"
	layerInfrastructure = "infrastructure"
	layerContract       = "contract"
	layerCommand        = "cmd"
)

var generatedHeader = regexp.MustCompile(`^// Code generated .* DO NOT EDIT\.$`)

var allowedLayerDependencies = map[string][]string{
	layerDomain:         {},
	layerServices:       {layerDomain},
	layerPresentation:   {layerServices, layerDomain},
	layerInfrastructure: {layerServices, layerDomain},
}

var domainOrder = map[string][]string{
	"page":   {},
	"tenant": {},
	"apikey": {"tenant"},
	"actor":  {"tenant", "apikey"},
	"audit":  {"tenant"},
	"signal": {},
	"target": {},
	"watch":  {"tenant", "signal"},
	"match":  {"watch", "signal"},
	"trend":  {"watch"},
	"alert":  {"tenant", "watch", "signal"},
}

var servicesOrder = map[string][]string{
	"authentication": {"signin", "membership", "access"},
}

var presentationOrder = map[string][]string{
	"web": {"rest"},
}

var infrastructureRows = map[string]int{
	"config": 1, "clock": 1, "identifier": 1, "secret": 1, "resilience": 1, "tracing": 1, "mtls": 1, "httpclient": 1,
	"postgres": 2, "kafka": 2, "redis": 2, "grpcclient": 2, "oidc": 2, "objectstore": 2, "source": 2,
	"classifier": 2, "webhookhttp": 2, "httpserver": 2, "state": 2,
	"logging": 3, "metrics": 3, "schedule": 3,
}

var executableServices = map[string][]string{
	"radar-api":       {"membership", "access", "catalog", "rulebook", "insight", "idempotency", "live", "signin", "outbox", "authentication", "discovery"},
	"radar-ingest":    {"ingestion", "discovery"},
	"radar-match":     {"matching", "trending", "discovery"},
	"radar-enrich":    {"enrichment", "deadletter"},
	"radar-index":     {"indexing"},
	"radar-alert":     {"alerting", "deliverylog"},
	"radar-archive":   {"archiving"},
	"radar-provision": {"provisioning"},
}

var contractConsumers = []string{
	"presentation/consumer",
	"infrastructure/grpcclient",
	"infrastructure/kafka",
	"presentation/grpcapi",
	layerCommand,
}

var allowedDomainStandardPackages = []string{
	"errors", "fmt", "strings", "unicode", "unicode/utf8", "time", "net/netip", "net/url", "crypto/sha256",
	"encoding/hex", "encoding/base64", "slices", "sort", "strconv", "math", "regexp", "bytes",
}

var thirdPartyLocations = map[string][]string{
	"github.com/jackc/pgx":         {"infrastructure/postgres"},
	"github.com/twmb/franz-go":     {"infrastructure/kafka", "presentation/consumer"},
	"github.com/redis/go-redis":    {"infrastructure/redis"},
	"github.com/aws/aws-sdk-go-v2": {"infrastructure/objectstore"},
	"github.com/minio/madmin-go":   {"infrastructure/objectstore"},
	"golang.org/x/net/html":        {"infrastructure/source"},
	"github.com/coreos/go-oidc":    {"infrastructure/oidc"},
	"golang.org/x/oauth2":          {"infrastructure/oidc"},
	"github.com/prometheus":        {"infrastructure/metrics"},
	"go.opentelemetry.io":          {"infrastructure/tracing"},
	"google.golang.org/grpc":       {"contract", "presentation/grpcapi", "infrastructure/grpcclient", "infrastructure/tracing", layerCommand},
	"google.golang.org/protobuf":   {"contract", "presentation/consumer", "infrastructure/grpcclient", "infrastructure/kafka", "presentation/grpcapi"},
	"github.com/coder/websocket":   {"presentation/web", "infrastructure/source"},
}

type importEdge struct {
	from string
	to   string
}

type sourceFile struct {
	path        string
	packagePath string
	firstLine   string
	imports     []string
}

func TestArchitecture_LayerEdges_AreAllowed(t *testing.T) {
	assertNoViolation(t, collectViolations(buildModuleEdges(loadSourceFiles(t)), checkLayerEdge))
}

func TestArchitecture_InfrastructureRows_AreRespected(t *testing.T) {
	assertNoViolation(t, collectViolations(buildModuleEdges(loadSourceFiles(t)), checkInfrastructureRow))
}

func TestArchitecture_DomainOrder_IsRespected(t *testing.T) {
	assertNoViolation(t, collectViolations(buildModuleEdges(loadSourceFiles(t)), checkDomainOrder))
}

func TestArchitecture_ServicesOrder_IsRespected(t *testing.T) {
	assertNoViolation(t, collectViolations(buildModuleEdges(loadSourceFiles(t)), checkServicesOrder))
}

func TestArchitecture_ExecutableServices_AreIsolated(t *testing.T) {
	assertNoViolation(t, collectViolations(buildModuleEdges(loadSourceFiles(t)), checkExecutable))
}

func TestArchitecture_ThirdPartyImports_StayInAdapters(t *testing.T) {
	assertNoViolation(t, collectViolations(buildExternalEdges(loadSourceFiles(t)), checkExternalImport))
}

func TestArchitecture_ImportGraph_HasNoCycle(t *testing.T) {
	cycle := findCycle(buildGraph(buildModuleEdges(loadSourceFiles(t))))
	if len(cycle) > 0 {
		t.Errorf("import cycle: %s", strings.Join(cycle, " -> "))
	}
}

func TestArchitecture_ContractImports_StayInAdapters(t *testing.T) {
	assertNoViolation(t, collectViolations(buildModuleEdges(loadSourceFiles(t)), checkContractImport))
}

func TestArchitecture_GeneratedCode_StaysInContract(t *testing.T) {
	var violations []string
	for _, file := range loadSourceFiles(t) {
		if err := checkGeneratedPlacement(file.path, file.firstLine); err != nil {
			violations = append(violations, err.Error())
		}
	}
	assertNoViolation(t, violations)
}

func TestCheckLayerEdge_Violations(t *testing.T) {
	cases := []struct {
		name     string
		edge     importEdge
		expected string
	}{
		{"domain to services", importEdge{"domain/watch", "services/catalog"}, "domain/watch imports services/catalog: layer domain may not depend on services"},
		{"presentation to infrastructure", importEdge{"presentation/rest", "infrastructure/postgres"}, "presentation/rest imports infrastructure/postgres: layer presentation may not depend on infrastructure"},
		{"infrastructure to presentation", importEdge{"infrastructure/grpcclient", "presentation/grpcapi"}, "infrastructure/grpcclient imports presentation/grpcapi: layer infrastructure may not depend on presentation"},
		{"services to unlisted services", importEdge{"services/catalog", "services/live"}, "services/catalog imports services/live: layer services may not depend on services"},
		{"services to domain", importEdge{"services/catalog", "domain/watch"}, ""},
		{"presentation web to rest", importEdge{"presentation/web", "presentation/rest"}, ""},
		{"same context subpackage", importEdge{"infrastructure/postgres/migration", "infrastructure/postgres"}, ""},
		{"command to anything", importEdge{"cmd/radar-api", "infrastructure/postgres"}, ""},
		{"contract edge left to its own check", importEdge{"infrastructure/kafka", "contract/radar/events/v1"}, ""},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			assertMessage(t, checkLayerEdge(testCase.edge), testCase.expected)
		})
	}
}

func TestCheckInfrastructureRow_Cases(t *testing.T) {
	cases := []struct {
		name     string
		edge     importEdge
		expected string
	}{
		{"second row to first row", importEdge{"infrastructure/postgres", "infrastructure/config"}, ""},
		{"third row to second row", importEdge{"infrastructure/logging", "infrastructure/kafka"}, ""},
		{"first row to first row", importEdge{"infrastructure/clock", "infrastructure/config"}, "infrastructure/clock imports infrastructure/config: row 1 may not depend on row 1"},
		{"second row to second row", importEdge{"infrastructure/kafka", "infrastructure/redis"}, "infrastructure/kafka imports infrastructure/redis: row 2 may not depend on row 2"},
		{"third row to third row", importEdge{"infrastructure/metrics", "infrastructure/logging"}, "infrastructure/metrics imports infrastructure/logging: row 3 may not depend on row 3"},
		{"unknown package", importEdge{"infrastructure/cache", "infrastructure/config"}, "infrastructure/cache imports infrastructure/config: infrastructure/cache is not in the DSM"},
		{"outside infrastructure", importEdge{"services/catalog", "domain/watch"}, ""},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			assertMessage(t, checkInfrastructureRow(testCase.edge), testCase.expected)
		})
	}
}

func TestCheckDomainOrder_Violations(t *testing.T) {
	cases := []struct {
		name     string
		edge     importEdge
		expected string
	}{
		{"tenant to watch", importEdge{"domain/tenant", "domain/watch"}, "domain/tenant imports domain/watch: context tenant may not use watch"},
		{"match to watch", importEdge{"domain/match", "domain/watch"}, ""},
		{"unknown context", importEdge{"domain/billing", "domain/tenant"}, "domain/billing imports domain/tenant: context billing may not use tenant"},
		{"outside domain", importEdge{"services/catalog", "domain/watch"}, ""},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			assertMessage(t, checkDomainOrder(testCase.edge), testCase.expected)
		})
	}
}

func TestCheckServicesOrder_Cases(t *testing.T) {
	cases := []struct {
		name     string
		edge     importEdge
		expected string
	}{
		{"authentication to signin", importEdge{"services/authentication", "services/signin"}, ""},
		{"signin to authentication", importEdge{"services/signin", "services/authentication"}, "services/signin imports services/authentication: context signin may not use authentication"},
		{"outside services", importEdge{"domain/match", "domain/watch"}, ""},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			assertMessage(t, checkServicesOrder(testCase.edge), testCase.expected)
		})
	}
}

func TestCheckExecutable_Violations(t *testing.T) {
	cases := []struct {
		name     string
		edge     importEdge
		expected string
	}{
		{"service of another executable", importEdge{"cmd/radar-match", "services/enrichment"}, "cmd/radar-match imports services/enrichment: not listed for this executable"},
		{"own service", importEdge{"cmd/radar-match", "services/trending"}, ""},
		{"shared lifecycle", importEdge{"cmd/radar-index", "services/lifecycle"}, ""},
		{"unknown executable", importEdge{"cmd/radar-debug", "services/lifecycle"}, "cmd/radar-debug imports services/lifecycle: not listed for this executable"},
		{"adapter import", importEdge{"cmd/radar-api", "infrastructure/postgres"}, ""},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			assertMessage(t, checkExecutable(testCase.edge), testCase.expected)
		})
	}
}

func TestCheckGeneratedPlacement_Violations(t *testing.T) {
	const header = "// Code generated by protoc-gen-go. DO NOT EDIT."
	cases := []struct {
		name      string
		path      string
		firstLine string
		expected  string
	}{
		{"generated outside contract", "internal/infrastructure/grpcclient/x.pb.go", header, "internal/infrastructure/grpcclient/x.pb.go: generated code outside internal/contract"},
		{"generated inside contract", "internal/contract/radar/query/v1/query.pb.go", header, ""},
		{"handwritten inside contract", "internal/contract/radar/x.go", "package radar", "internal/contract/radar/x.go: handwritten code inside internal/contract"},
		{"handwritten outside contract", "internal/domain/watch/watch.go", "package watch", ""},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			assertMessage(t, checkGeneratedPlacement(testCase.path, testCase.firstLine), testCase.expected)
		})
	}
}

func TestCheckContractImport_Violations(t *testing.T) {
	cases := []struct {
		name     string
		edge     importEdge
		expected string
	}{
		{"service imports contract", importEdge{"services/insight", "contract/radar/query/v1"}, "services/insight imports contract/radar/query/v1: only protocol adapters and cmd may import contract"},
		{"grpc server imports contract", importEdge{"presentation/grpcapi", "contract/radar/query/v1"}, ""},
		{"kafka adapter imports contract", importEdge{"infrastructure/kafka", "contract/radar/events/v1"}, ""},
		{"contract imports a service", importEdge{"contract/radar/query/v1", "services/insight"}, "contract/radar/query/v1 imports services/insight: contract may import only contract"},
		{"postgres imports contract", importEdge{"infrastructure/postgres", "contract/radar/events/v1"}, "infrastructure/postgres imports contract/radar/events/v1: only protocol adapters and cmd may import contract"},
		{"contract imports contract", importEdge{"contract/radar/query/v1", "contract/radar/events/v1"}, ""},
		{"command imports contract", importEdge{"cmd/radar-index", "contract/radar/query/v1"}, ""},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			assertMessage(t, checkContractImport(testCase.edge), testCase.expected)
		})
	}
}

func TestCheckExternalImport_Cases(t *testing.T) {
	cases := []struct {
		name     string
		edge     importEdge
		expected string
	}{
		{"domain allowed standard package", importEdge{"domain/watch", "strings"}, ""},
		{"domain forbidden standard package", importEdge{"domain/watch", "os"}, "domain/watch imports os: domain may import only the allowed standard library packages"},
		{"domain third party", importEdge{"domain/watch", "github.com/jackc/pgx/v5"}, "domain/watch imports github.com/jackc/pgx/v5: domain may import only the allowed standard library packages"},
		{"driver in its adapter", importEdge{"infrastructure/postgres", "github.com/jackc/pgx/v5/pgxpool"}, ""},
		{"driver outside its adapter", importEdge{"services/catalog", "github.com/jackc/pgx/v5"}, "services/catalog imports github.com/jackc/pgx/v5: allowed only in infrastructure/postgres"},
		{"grpc in command", importEdge{"cmd/radar-index", "google.golang.org/grpc"}, ""},
		{"protobuf in contract", importEdge{"contract/radar/query/v1", "google.golang.org/protobuf/proto"}, ""},
		{"similar prefix is another module", importEdge{"services/catalog", "github.com/jackc/pgxlisten"}, ""},
		{"standard library outside domain", importEdge{"infrastructure/config", "os"}, ""},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			assertMessage(t, checkExternalImport(testCase.edge), testCase.expected)
		})
	}
}

func TestFindCycle_Cases(t *testing.T) {
	cases := []struct {
		name     string
		graph    map[string][]string
		expected []string
	}{
		{"two node cycle", map[string][]string{"a": {"b"}, "b": {"a"}}, []string{"a", "b", "a"}},
		{"no cycle", map[string][]string{"a": {"b"}}, []string{}},
		{"cycle after a visited branch", map[string][]string{"a": {"b", "c"}, "b": {}, "c": {"d"}, "d": {"c"}}, []string{"c", "d", "c"}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			cycle := findCycle(testCase.graph)
			if !slices.Equal(cycle, testCase.expected) {
				t.Errorf("findCycle() = %v, expected %v", cycle, testCase.expected)
			}
		})
	}
}

func checkLayerEdge(edge importEdge) error {
	fromLayer, toLayer := layerOf(edge.from), layerOf(edge.to)
	if fromLayer == layerCommand || isContractEdge(edge) || isAllowedWithinLayer(edge) {
		return nil
	}
	if fromLayer != toLayer && slices.Contains(allowedLayerDependencies[fromLayer], toLayer) {
		return nil
	}
	return fmt.Errorf("%s imports %s: layer %s may not depend on %s", edge.from, edge.to, fromLayer, toLayer)
}

func checkInfrastructureRow(edge importEdge) error {
	if layerOf(edge.from) != layerInfrastructure || layerOf(edge.to) != layerInfrastructure || isSameContext(edge) {
		return nil
	}
	fromRow, isKnown := infrastructureRows[contextOf(edge.from)]
	if !isKnown {
		return fmt.Errorf("%s imports %s: %s is not in the DSM", edge.from, edge.to, edge.from)
	}
	toRow := infrastructureRows[contextOf(edge.to)]
	if canUseInfrastructureRow(fromRow, toRow) {
		return nil
	}
	return fmt.Errorf("%s imports %s: row %d may not depend on row %d", edge.from, edge.to, fromRow, toRow)
}

func checkDomainOrder(edge importEdge) error {
	return checkContextOrder(edge, layerDomain, domainOrder)
}

func checkServicesOrder(edge importEdge) error {
	return checkContextOrder(edge, layerServices, servicesOrder)
}

func checkExecutable(edge importEdge) error {
	if layerOf(edge.from) != layerCommand || layerOf(edge.to) != layerServices {
		return nil
	}
	services, isKnown := executableServices[contextOf(edge.from)]
	service := contextOf(edge.to)
	if isKnown && (service == sharedService || slices.Contains(services, service)) {
		return nil
	}
	return fmt.Errorf("%s imports %s: not listed for this executable", edge.from, edge.to)
}

func checkContractImport(edge importEdge) error {
	fromContract, toContract := layerOf(edge.from) == layerContract, layerOf(edge.to) == layerContract
	if fromContract && !toContract {
		return fmt.Errorf("%s imports %s: contract may import only contract", edge.from, edge.to)
	}
	if toContract && !fromContract && !isLocatedIn(edge.from, contractConsumers) {
		return fmt.Errorf("%s imports %s: only protocol adapters and cmd may import contract", edge.from, edge.to)
	}
	return nil
}

func checkExternalImport(edge importEdge) error {
	if layerOf(edge.from) == layerDomain {
		return checkDomainImport(edge)
	}
	for library, locations := range thirdPartyLocations {
		if isUnderPath(edge.to, library) && !isLocatedIn(edge.from, locations) {
			return fmt.Errorf("%s imports %s: allowed only in %s", edge.from, edge.to, strings.Join(locations, ", "))
		}
	}
	return nil
}

func checkGeneratedPlacement(path string, firstLine string) error {
	isGenerated := generatedHeader.MatchString(firstLine)
	isInContract := strings.HasPrefix(path, contractPrefix)
	if isGenerated && !isInContract {
		return fmt.Errorf("%s: generated code outside internal/contract", path)
	}
	if isInContract && !isGenerated {
		return fmt.Errorf("%s: handwritten code inside internal/contract", path)
	}
	return nil
}

func findCycle(graph map[string][]string) []string {
	search := cycleSearch{graph: graph, states: map[string]visitState{}}
	for _, node := range sortedKeys(graph) {
		if cycle := search.visit(node); cycle != nil {
			return cycle
		}
	}
	return []string{}
}

func checkContextOrder(edge importEdge, layer string, order map[string][]string) error {
	if layerOf(edge.from) != layer || layerOf(edge.to) != layer || canUseContext(edge, order) {
		return nil
	}
	return fmt.Errorf("%s imports %s: context %s may not use %s", edge.from, edge.to, contextOf(edge.from), contextOf(edge.to))
}

func checkDomainImport(edge importEdge) error {
	if slices.Contains(allowedDomainStandardPackages, edge.to) {
		return nil
	}
	return fmt.Errorf("%s imports %s: domain may import only the allowed standard library packages", edge.from, edge.to)
}

func isAllowedWithinLayer(edge importEdge) bool {
	if layerOf(edge.from) != layerOf(edge.to) {
		return false
	}
	switch layerOf(edge.from) {
	case layerDomain:
		return canUseContext(edge, domainOrder)
	case layerServices:
		return canUseContext(edge, servicesOrder)
	case layerPresentation:
		return canUseContext(edge, presentationOrder)
	case layerInfrastructure:
		return isSameContext(edge) || canUseInfrastructureRow(infrastructureRows[contextOf(edge.from)], infrastructureRows[contextOf(edge.to)])
	}
	return false
}

func canUseContext(edge importEdge, order map[string][]string) bool {
	return isSameContext(edge) || slices.Contains(order[contextOf(edge.from)], contextOf(edge.to))
}

func canUseInfrastructureRow(fromRow int, toRow int) bool {
	const firstRow, secondRow, thirdRow = 1, 2, 3
	isSecondOnFirst := fromRow == secondRow && toRow == firstRow
	isThirdOnUpper := fromRow == thirdRow && toRow >= firstRow && toRow < thirdRow
	return isSecondOnFirst || isThirdOnUpper
}

func isContractEdge(edge importEdge) bool {
	return layerOf(edge.from) == layerContract || layerOf(edge.to) == layerContract
}

func isSameContext(edge importEdge) bool {
	return layerOf(edge.from) == layerOf(edge.to) && contextOf(edge.from) == contextOf(edge.to)
}

func isLocatedIn(packagePath string, locations []string) bool {
	return slices.ContainsFunc(locations, func(location string) bool {
		return isUnderPath(packagePath, location)
	})
}

func isUnderPath(path string, parent string) bool {
	return path == parent || strings.HasPrefix(path, parent+"/")
}

func layerOf(packagePath string) string {
	layer, _, _ := strings.Cut(packagePath, "/")
	return layer
}

func contextOf(packagePath string) string {
	segments := strings.Split(packagePath, "/")
	if len(segments) < 2 {
		return ""
	}
	return segments[1]
}

type visitState int

const (
	visiting visitState = iota + 1
	visited
)

type cycleSearch struct {
	graph  map[string][]string
	states map[string]visitState
	path   []string
}

func (search *cycleSearch) visit(node string) []string {
	switch search.states[node] {
	case visiting:
		return append(slices.Clone(search.path[slices.Index(search.path, node):]), node)
	case visited:
		return nil
	}
	search.states[node] = visiting
	search.path = append(search.path, node)
	for _, next := range search.graph[node] {
		if cycle := search.visit(next); cycle != nil {
			return cycle
		}
	}
	search.path = search.path[:len(search.path)-1]
	search.states[node] = visited
	return nil
}

func loadSourceFiles(t *testing.T) []sourceFile {
	t.Helper()
	var files []sourceFile
	for _, directory := range []string{"internal", layerCommand} {
		root := filepath.Join(repositoryRoot, directory)
		err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil || !isProductSource(path, entry) {
				return walkErr
			}
			file, err := parseSourceFile(path)
			files = append(files, file)
			return err
		})
		if err != nil {
			t.Fatalf("walking %s: %v", root, err)
		}
	}
	return files
}

func isProductSource(path string, entry fs.DirEntry) bool {
	return !entry.IsDir() && strings.HasSuffix(path, ".go") && !strings.HasSuffix(path, "_test.go")
}

func parseSourceFile(path string) (sourceFile, error) {
	parsed, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
	if err != nil {
		return sourceFile{}, fmt.Errorf("parsing %s: %w", path, err)
	}
	firstLine, err := readFirstLine(path)
	if err != nil {
		return sourceFile{}, err
	}
	relativePath, err := filepath.Rel(repositoryRoot, path)
	if err != nil {
		return sourceFile{}, fmt.Errorf("resolving %s: %w", path, err)
	}
	relativePath = filepath.ToSlash(relativePath)
	file := sourceFile{path: relativePath, packagePath: toPackagePath(filepath.ToSlash(filepath.Dir(relativePath))), firstLine: firstLine}
	for _, declaration := range parsed.Imports {
		importPath, err := strconv.Unquote(declaration.Path.Value)
		if err != nil {
			return sourceFile{}, fmt.Errorf("reading import of %s: %w", path, err)
		}
		file.imports = append(file.imports, importPath)
	}
	return file, nil
}

func readFirstLine(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("opening %s: %w", path, err)
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	scanner.Scan()
	if err := scanner.Err(); err != nil {
		return "", fmt.Errorf("reading %s: %w", path, err)
	}
	return scanner.Text(), nil
}

func toPackagePath(directory string) string {
	return strings.TrimPrefix(directory, internalPrefix)
}

func buildModuleEdges(files []sourceFile) []importEdge {
	return collectEdges(files, func(importPath string) (string, bool) {
		relativePath, isModule := strings.CutPrefix(importPath, modulePath+"/")
		return toPackagePath(relativePath), isModule
	})
}

func buildExternalEdges(files []sourceFile) []importEdge {
	return collectEdges(files, func(importPath string) (string, bool) {
		return importPath, !isUnderPath(importPath, modulePath)
	})
}

func collectEdges(files []sourceFile, selectTarget func(importPath string) (string, bool)) []importEdge {
	unique := map[importEdge]bool{}
	for _, file := range files {
		for _, importPath := range file.imports {
			if target, isSelected := selectTarget(importPath); isSelected {
				unique[importEdge{from: file.packagePath, to: target}] = true
			}
		}
	}
	edges := make([]importEdge, 0, len(unique))
	for edge := range unique {
		edges = append(edges, edge)
	}
	sort.Slice(edges, func(left, right int) bool {
		return edges[left].from+" "+edges[left].to < edges[right].from+" "+edges[right].to
	})
	return edges
}

func buildGraph(edges []importEdge) map[string][]string {
	graph := map[string][]string{}
	for _, edge := range edges {
		graph[edge.from] = append(graph[edge.from], edge.to)
	}
	return graph
}

func sortedKeys(graph map[string][]string) []string {
	keys := make([]string, 0, len(graph))
	for key := range graph {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func collectViolations(edges []importEdge, check func(importEdge) error) []string {
	var violations []string
	for _, edge := range edges {
		if err := check(edge); err != nil {
			violations = append(violations, err.Error())
		}
	}
	return violations
}

func assertNoViolation(t *testing.T, violations []string) {
	t.Helper()
	for _, violation := range violations {
		t.Error(violation)
	}
}

func assertMessage(t *testing.T, err error, expected string) {
	t.Helper()
	actual := ""
	if err != nil {
		actual = err.Error()
	}
	if actual != expected {
		t.Errorf("message = %q, expected %q", actual, expected)
	}
}
