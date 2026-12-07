package rest

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"unicode"
)

type openAPIOperation struct {
	OperationID string `json:"operationId"`
}

type openAPISchema struct {
	Type                 string                     `json:"type"`
	AdditionalProperties any                        `json:"additionalProperties"`
	Properties           map[string]json.RawMessage `json:"properties"`
	Required             []string                   `json:"required"`
}

type openAPIDocument struct {
	OpenAPI    string                                 `json:"openapi"`
	Paths      map[string]map[string]openAPIOperation `json:"paths"`
	Components struct {
		Schemas         map[string]openAPISchema   `json:"schemas"`
		SecuritySchemes map[string]json.RawMessage `json:"securitySchemes"`
	} `json:"components"`
}

func readContract(t *testing.T) openAPIDocument {
	t.Helper()
	content, err := os.ReadFile(filepath.Join("..", "..", "..", "docs", "openapi.json"))
	if err != nil {
		t.Fatalf("reading contract: %v", err)
	}
	var document openAPIDocument
	if err := json.Unmarshal(content, &document); err != nil {
		t.Fatalf("decoding contract: %v", err)
	}
	return document
}

func lowerCamel(name string) string {
	runes := []rune(name)
	runes[0] = unicode.ToLower(runes[0])
	return string(runes)
}

func registeredOperations(t *testing.T) map[string]string {
	t.Helper()
	rig := newTestRig()
	rig.router.dependencies.Handlers = HandlerSet{
		Watches: NewWatchHandler(&fakeCatalog{}), Signals: NewSignalHandler(&fakeInsight{}), Rules: NewRuleHandler(&fakeRuleBook{}),
		Keys: NewKeyHandler(&fakeKeys{}), Members: NewMemberHandler(&fakeMembers{}), Audit: NewAuditHandler(&fakeKeys{}),
		Exports: NewExportHandler(&fakeInsight{}), Targets: NewTargetHandler(&fakeTargets{}),
	}
	operations := map[string]string{livePattern: "subscribe"}
	handlers := rig.router.dependencies.Handlers
	for _, routes := range [][]resourceRoute{
		listWatchRoutes(handlers.Watches), listSignalRoutes(handlers.Signals), listExportRoutes(handlers.Exports), listRuleRoutes(handlers.Rules),
		listAccessRoutes(handlers.Keys, handlers.Audit), listMemberRoutes(handlers.Members), listTargetRoutes(handlers.Targets),
	} {
		for _, route := range routes {
			operations[route.pattern] = ""
		}
	}
	names := map[string]string{
		"POST /v1/watches": "CreateWatch", "GET /v1/watches": "ListWatches", "GET /v1/watches/{id}": "FindWatch", "PATCH /v1/watches/{id}": "UpdateWatch",
		"DELETE /v1/watches/{id}": "DeleteWatch", "GET /v1/watches/{id}/trend": "ReadTrend", "GET /v1/signals": "SearchSignals",
		"GET /v1/signals/summary": "SummarizeSignals", "POST /v1/alert-rules": "CreateRule", "GET /v1/alert-rules": "ListRules",
		"GET /v1/alert-rules/{id}": "FindRule", "PATCH /v1/alert-rules/{id}": "UpdateRule", "DELETE /v1/alert-rules/{id}": "DeleteRule",
		"GET /v1/alert-rules/{id}/deliveries": "ListDeliveries", "POST /v1/api-keys": "IssueKey", "GET /v1/api-keys": "ListKeys",
		"DELETE /v1/api-keys/{id}": "RevokeKey", "POST /v1/members": "InviteMember", "GET /v1/members": "ListMembers",
		"PATCH /v1/members/{email}": "ChangeMemberRole", "DELETE /v1/members/{email}": "RemoveMember", "GET /v1/audit": "ListAudit",
		"PATCH /v1/signals/{fingerprint}": "ChangeStatus", "GET /v1/watches/{id}/export": "ExportSignals",
		"GET /v1/targets": "ListTargets", "POST /v1/targets": "CreateTarget", "PATCH /v1/targets/{format}/{reference}": "ChangeTargetState",
	}
	for pattern := range operations {
		if pattern == livePattern {
			continue
		}
		name, isNamed := names[pattern]
		if !isNamed {
			t.Fatalf("route %s has no handler name in the test table", pattern)
		}
		operations[pattern] = lowerCamel(name)
	}
	return operations
}

func TestNewRouter_EveryRouteDocumented(t *testing.T) {
	document := readContract(t)
	registered := registeredOperations(t)
	documented := map[string]string{}
	for path, methods := range document.Paths {
		for method, operation := range methods {
			documented[strings.ToUpper(method)+" "+path] = operation.OperationID
		}
	}
	for pattern, operationID := range registered {
		if documented[pattern] != operationID {
			t.Fatalf("%s: documented operation %q, want %q", pattern, documented[pattern], operationID)
		}
	}
	for pattern := range documented {
		if _, isRegistered := registered[pattern]; !isRegistered {
			t.Fatalf("%s is documented but not registered", pattern)
		}
	}
	if document.OpenAPI != "3.1.0" || document.Components.SecuritySchemes["bearer"] == nil || document.Components.SecuritySchemes["apiKey"] == nil {
		t.Fatalf("contract header: %s, schemes %v", document.OpenAPI, document.Components.SecuritySchemes)
	}
}

func TestContract_SchemasAreClosed(t *testing.T) {
	for name, schema := range readContract(t).Components.Schemas {
		if schema.Type != "object" || schema.AdditionalProperties != false || schema.Required == nil {
			t.Fatalf("%s: type %q, additionalProperties %v, required %v", name, schema.Type, schema.AdditionalProperties, schema.Required)
		}
		for _, field := range schema.Required {
			if _, isDeclared := schema.Properties[field]; !isDeclared {
				t.Fatalf("%s requires undeclared %s", name, field)
			}
		}
	}
}

func TestNewRouter_RegistersResources(t *testing.T) {
	rig := newTestRig()
	rig.authenticator.keys = nil
	rig.router.dependencies.Handlers = HandlerSet{
		Watches: NewWatchHandler(&fakeCatalog{}), Signals: NewSignalHandler(&fakeInsight{}), Rules: NewRuleHandler(&fakeRuleBook{}),
		Keys: NewKeyHandler(&fakeKeys{}), Members: NewMemberHandler(&fakeMembers{}), Audit: NewAuditHandler(&fakeKeys{}),
		Exports: NewExportHandler(&fakeInsight{}), Targets: NewTargetHandler(&fakeTargets{}),
	}
	handler := rig.newHandler()
	for _, target := range []string{"/v1/watches", "/v1/audit", "/v1/members", "/v1/targets"} {
		if response := serve(handler, resourceRequest(t, http.MethodGet, target, "")); response.Code != http.StatusUnauthorized {
			t.Fatalf("%s = %d", target, response.Code)
		}
	}
	if response := serve(handler, resourceRequest(t, http.MethodGet, "/v1/unknown", "")); response.Code != http.StatusNotFound {
		t.Fatalf("unknown route = %d", response.Code)
	}
	if !slices.Contains([]string{"subscribe"}, registeredOperations(t)[livePattern]) {
		t.Fatal("live route missing")
	}
}
