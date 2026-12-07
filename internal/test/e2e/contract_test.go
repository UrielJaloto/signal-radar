//go:build integration

package e2e

import (
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/clock"
)

type openAPIDocument struct {
	root  map[string]any
	paths map[string]any
}

func loadOpenAPI(t *testing.T) openAPIDocument {
	t.Helper()
	content, err := os.ReadFile(filepath.Join(suite.root, "docs", "openapi.json"))
	if err != nil {
		t.Fatalf("openapi: %v", err)
	}
	var root map[string]any
	if err := json.Unmarshal(content, &root); err != nil {
		t.Fatalf("openapi: %v", err)
	}
	return openAPIDocument{root: root, paths: root["paths"].(map[string]any)}
}

func (d openAPIDocument) resolve(schema map[string]any) map[string]any {
	reference, isReference := schema["$ref"].(string)
	if !isReference {
		return schema
	}
	var node any = d.root
	for _, segment := range strings.Split(strings.TrimPrefix(reference, "#/"), "/") {
		node = node.(map[string]any)[segment]
	}
	return d.resolve(node.(map[string]any))
}

func (d openAPIDocument) responseSchema(path, method string, status int) (map[string]any, bool) {
	operations, _ := d.paths[path].(map[string]any)
	operation, _ := operations[strings.ToLower(method)].(map[string]any)
	responses, _ := operation["responses"].(map[string]any)
	response, _ := responses[fmt.Sprint(status)].(map[string]any)
	if response == nil {
		return nil, false
	}
	contents, _ := response["content"].(map[string]any)
	for _, media := range []string{"application/json", "application/problem+json"} {
		content, _ := contents[media].(map[string]any)
		if schema, hasSchema := content["schema"].(map[string]any); hasSchema {
			return d.inline(schema), true
		}
	}
	return nil, true
}

func (d openAPIDocument) inline(schema map[string]any) map[string]any {
	resolved := d.resolve(schema)
	copied := map[string]any{}
	for key, value := range resolved {
		copied[key] = value
	}
	if properties, isObject := resolved["properties"].(map[string]any); isObject {
		inlined := map[string]any{}
		for name, property := range properties {
			inlined[name] = d.inline(property.(map[string]any))
		}
		copied["properties"] = inlined
	}
	if items, isArray := resolved["items"].(map[string]any); isArray {
		copied["items"] = d.inline(items)
	}
	return copied
}

func validateAgainstSchema(schema map[string]any, value any) error {
	if err := checkType(schema, value); err != nil {
		return err
	}
	if allowed, hasEnum := schema["enum"].([]any); hasEnum && !slices.Contains(allowed, value) {
		return fmt.Errorf("%v is not one of %v", value, allowed)
	}
	if text, isText := value.(string); isText && schema["format"] == "date-time" {
		if _, err := time.Parse(time.RFC3339, text); err != nil {
			return fmt.Errorf("%q is not a date-time", value)
		}
	}
	switch typed := value.(type) {
	case map[string]any:
		return validateObject(schema, typed)
	case []any:
		return validateItems(schema, typed)
	}
	return nil
}

func checkType(schema map[string]any, value any) error {
	expected := asStrings(schema["type"])
	if text, isText := schema["type"].(string); isText {
		expected = []string{text}
	}
	if len(expected) == 0 || slices.ContainsFunc(expected, func(kind string) bool { return isOfType(kind, value) }) {
		return nil
	}
	return fmt.Errorf("%v is not of type %s", value, strings.Join(expected, " or "))
}

func isOfType(kind string, value any) bool {
	return map[string]bool{
		"null":    value == nil,
		"object":  isKind[map[string]any](value),
		"array":   isKind[[]any](value),
		"string":  isKind[string](value),
		"boolean": isKind[bool](value),
		"integer": isKind[float64](value) && value.(float64) == math.Trunc(value.(float64)),
	}[kind]
}

func isKind[T any](value any) bool {
	_, matches := value.(T)
	return matches
}

func validateObject(schema map[string]any, object map[string]any) error {
	properties, _ := schema["properties"].(map[string]any)
	for _, name := range asStrings(schema["required"]) {
		if _, isPresent := object[name]; !isPresent {
			return fmt.Errorf("required property %q missing", name)
		}
	}
	for name, value := range object {
		property, isDeclared := properties[name].(map[string]any)
		if !isDeclared {
			if schema["additionalProperties"] == false {
				return fmt.Errorf("property %q is not in the schema", name)
			}
			continue
		}
		if err := validateAgainstSchema(property, value); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	return nil
}

func validateItems(schema map[string]any, items []any) error {
	itemSchema, hasItems := schema["items"].(map[string]any)
	if !hasItems {
		return nil
	}
	for index, item := range items {
		if err := validateAgainstSchema(itemSchema, item); err != nil {
			return fmt.Errorf("[%d]: %w", index, err)
		}
	}
	return nil
}

func asStrings(value any) []string {
	var names []string
	for _, item := range asSlice(value) {
		names = append(names, item.(string))
	}
	return names
}

func asSlice(value any) []any {
	items, _ := value.([]any)
	return items
}

func TestValidateAgainstSchema_RejectsEveryKeyword(t *testing.T) {
	schema := map[string]any{
		"type": "object", "additionalProperties": false, "required": []any{"id"},
		"properties": map[string]any{
			"id":    map[string]any{"type": "string"},
			"kind":  map[string]any{"type": "string", "enum": []any{"match", "spike"}},
			"at":    map[string]any{"type": "string", "format": "date-time"},
			"count": map[string]any{"type": "integer"},
			"tags":  map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
			"seen":  map[string]any{"type": []any{"string", "null"}, "format": "date-time"},
		},
	}
	cases := map[string]any{
		"wrong type": "text", "missing required": map[string]any{}, "unknown property": map[string]any{"id": "a", "extra": true},
		"outside enum": map[string]any{"id": "a", "kind": "other"}, "bad date-time": map[string]any{"id": "a", "at": "yesterday"},
		"fraction": map[string]any{"id": "a", "count": 1.5}, "bad item": map[string]any{"id": "a", "tags": []any{1.0}},
		"not nullable": map[string]any{"id": nil}, "outside type list": map[string]any{"id": "a", "seen": 3.0},
	}
	for name, value := range cases {
		if validateAgainstSchema(schema, value) == nil {
			t.Errorf("%s accepted", name)
		}
	}
	for _, seen := range []any{nil, "2026-01-02T03:04:05Z"} {
		valid := map[string]any{"id": "a", "kind": "match", "at": "2026-01-02T03:04:05Z", "count": 2.0, "tags": []any{"x"}, "seen": seen}
		if err := validateAgainstSchema(schema, valid); err != nil {
			t.Errorf("valid object with seen %v rejected: %v", seen, err)
		}
	}
}

type contractCall struct {
	path   string
	method string
	target string
	body   any
	key    bool
}

type contractRun struct {
	t        *testing.T
	document openAPIDocument
	tenant   *Tenant
	called   map[string]bool
}

func (r *contractRun) call(operation contractCall) []byte {
	r.t.Helper()
	var status int
	var body []byte
	if operation.key {
		status, body = r.tenant.Call(r.t, operation.method, operation.target, operation.body)
	} else {
		status, body = r.tenant.SessionCall(r.t, operation.method, operation.target, operation.body, r.tenant.CSRF)
	}
	r.called[operation.method+" "+operation.path] = true
	schema, isDocumented := r.document.responseSchema(operation.path, operation.method, status)
	if !isDocumented || status >= http.StatusBadRequest {
		r.t.Fatalf("%s %s: status %d %s is not a documented success", operation.method, operation.target, status, body)
	}
	if schema == nil {
		return body
	}
	var value any
	if err := json.Unmarshal(body, &value); err != nil {
		r.t.Fatalf("%s %s: %v", operation.method, operation.target, err)
	}
	if err := validateAgainstSchema(schema, value); err != nil {
		r.t.Errorf("%s %s violates its schema: %v (%s)", operation.method, operation.target, err, body)
	}
	return body
}

func readID(t *testing.T, body []byte) string {
	t.Helper()
	var created struct {
		ID string `json:"id"`
	}
	decodeInto(t, body, &created)
	return created.ID
}

func TestE2E_Contract(t *testing.T) {
	limits := map[string]map[string]string{"radar-api": {"RADAR_RATE_LIMIT_RPS": "1000", "RADAR_RATE_LIMIT_BURST": "1000"}}
	stack := newStack(t, StackOptions{Sources: "bluesky", Settings: limits})
	run := &contractRun{t: t, document: loadOpenAPI(t), tenant: stack.NewTenant(t), called: map[string]bool{}}
	run.callWatchesAndSignals(stack)
	run.callAccess()
	run.callTriage(stack)
	run.callTargets(stack)
	dialLive(t, run.tenant, &net.Dialer{})
	run.called["GET /v1/live"] = true
	for path, operations := range run.document.paths {
		for method := range operations.(map[string]any) {
			if operation := strings.ToUpper(method) + " " + path; !run.called[operation] {
				t.Errorf("operation %s was never called", operation)
			}
		}
	}
	t.Run("grpc refuses a client without certificate", func(t *testing.T) {
		for _, address := range []string{"127.0.0.1:19201", "127.0.0.1:19202", "127.0.0.1:19203"} {
			assertCertificateRequired(t, address)
		}
	})
}

func (r *contractRun) callWatchesAndSignals(stack *Stack) {
	term := uniqueTerm(stack, "contract")
	watchID := readID(r.t, r.call(contractCall{path: "/v1/watches", method: http.MethodPost, target: "/v1/watches", body: map[string]any{"name": "contract", "query": term}, key: true}))
	ruleID := readID(r.t, r.call(contractCall{path: "/v1/alert-rules", method: http.MethodPost, target: "/v1/alert-rules", body: map[string]any{"watch_id": watchID, "kind": "match", "destination": stack.HookURL("contract"), "filters": map[string]any{}}, key: true}))
	for _, operation := range []contractCall{
		{path: "/v1/watches", method: http.MethodGet, target: "/v1/watches"},
		{path: "/v1/watches/{id}", method: http.MethodGet, target: "/v1/watches/" + watchID},
		{path: "/v1/watches/{id}", method: http.MethodPatch, target: "/v1/watches/" + watchID, body: map[string]any{"name": "contract renamed"}},
		{path: "/v1/watches/{id}/trend", method: http.MethodGet, target: "/v1/watches/" + watchID + "/trend?window=24h"},
		{path: "/v1/signals", method: http.MethodGet, target: "/v1/signals?q=" + term},
		{path: "/v1/signals/summary", method: http.MethodGet, target: "/v1/signals/summary?watch_id=" + watchID},
		{path: "/v1/alert-rules", method: http.MethodGet, target: "/v1/alert-rules"},
		{path: "/v1/alert-rules/{id}", method: http.MethodGet, target: "/v1/alert-rules/" + ruleID},
		{path: "/v1/alert-rules/{id}", method: http.MethodPatch, target: "/v1/alert-rules/" + ruleID, body: map[string]any{"is_enabled": false}},
		{path: "/v1/alert-rules/{id}/deliveries", method: http.MethodGet, target: "/v1/alert-rules/" + ruleID + "/deliveries"},
		{path: "/v1/alert-rules/{id}", method: http.MethodDelete, target: "/v1/alert-rules/" + ruleID},
		{path: "/v1/watches/{id}", method: http.MethodDelete, target: "/v1/watches/" + watchID},
	} {
		operation.key = true
		r.call(operation)
	}
}

func (r *contractRun) callTriage(stack *Stack) {
	term := uniqueTerm(stack, "triage")
	watchID := readID(r.t, r.call(contractCall{path: "/v1/watches", method: http.MethodPost, target: "/v1/watches", body: map[string]any{"name": "triage", "query": term}, key: true}))
	pause(testContext(r.t), matchPropagation)
	stack.Jetstream.PushPost("triageauthor", "triage "+term)
	signal := r.tenant.AwaitSignals(r.t, url.Values{"q": {term}}, 1, pipelineBound)[0]
	for _, operation := range []contractCall{
		{path: "/v1/watches/{id}/export", method: http.MethodGet, target: "/v1/watches/" + watchID + "/export?format=jsonl"},
		{path: "/v1/signals/{fingerprint}", method: http.MethodPatch, target: "/v1/signals/" + url.PathEscape(signal.ID), body: map[string]any{"status": "done"}},
	} {
		operation.key = true
		r.call(operation)
	}
}

func (r *contractRun) callTargets(stack *Stack) {
	reference := uniqueTerm(stack, "board")
	for _, operation := range []contractCall{
		{path: "/v1/targets", method: http.MethodPost, target: "/v1/targets", body: map[string]any{"format": "greenhouse", "reference": reference}},
		{path: "/v1/targets", method: http.MethodGet, target: "/v1/targets?format=greenhouse"},
		{path: "/v1/targets/{format}/{reference}", method: http.MethodPatch, target: "/v1/targets/greenhouse/" + reference, body: map[string]any{"state": "active"}},
	} {
		r.call(operation)
	}
}

func (r *contractRun) callAccess() {
	keyID := readID(r.t, r.call(contractCall{path: "/v1/api-keys", method: http.MethodPost, target: "/v1/api-keys", body: map[string]any{"name": "contract", "scopes": []string{"watches:read"}}}))
	member := "invited-" + r.tenant.Email
	for _, operation := range []contractCall{
		{path: "/v1/api-keys", method: http.MethodGet, target: "/v1/api-keys"},
		{path: "/v1/api-keys/{id}", method: http.MethodDelete, target: "/v1/api-keys/" + keyID},
		{path: "/v1/members", method: http.MethodPost, target: "/v1/members", body: map[string]any{"email": member, "role": "viewer"}},
		{path: "/v1/members", method: http.MethodGet, target: "/v1/members"},
		{path: "/v1/members/{email}", method: http.MethodPatch, target: "/v1/members/" + url.PathEscape(member), body: map[string]any{"role": "editor"}},
		{path: "/v1/members/{email}", method: http.MethodDelete, target: "/v1/members/" + url.PathEscape(member)},
		{path: "/v1/audit", method: http.MethodGet, target: "/v1/audit"},
	} {
		r.call(operation)
	}
}

func assertCertificateRequired(t *testing.T, address string) {
	t.Helper()
	config := suite.certificates.clientConfig()
	config.Certificates, config.ServerName, config.NextProtos = nil, "localhost", []string{"h2"}
	connection, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", address, config)
	if err != nil {
		return
	}
	defer connection.Close()
	_ = connection.SetDeadline(clock.NewClock().Now().Add(5 * time.Second))
	_, _ = connection.Write([]byte("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"))
	if _, err := connection.Read(make([]byte, 64)); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Errorf("%s accepted a client without certificate: %v", address, err)
	}
}
