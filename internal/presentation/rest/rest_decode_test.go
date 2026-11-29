package rest

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func jsonRequest(body, contentType string) *http.Request {
	request := httptest.NewRequest(http.MethodPost, "/v1/watches", strings.NewReader(body))
	request.Header.Set("Content-Type", contentType)
	return request
}

func TestDecodeJSON_Cases(t *testing.T) {
	type target struct {
		Name string `json:"name"`
	}
	cases := []struct {
		name   string
		body   string
		kind   string
		status int
	}{
		{"wrong content type", `{"name":"a"}`, "text/plain", http.StatusUnsupportedMediaType},
		{"65 KiB", `{"name":"` + strings.Repeat("a", 65<<10) + `"}`, "application/json", http.StatusRequestEntityTooLarge},
		{"unknown field", `{"other":1}`, "application/json", http.StatusBadRequest},
		{"two objects", `{"name":"a"}{"name":"b"}`, "application/json", http.StatusBadRequest},
		{"no content type", `{"name":"a"}`, "", http.StatusUnsupportedMediaType},
	}
	for _, testCase := range cases {
		var decoded target
		err := decodeJSON(jsonRequest(testCase.body, testCase.kind), &decoded)
		if problem := resolveProblem(err); err == nil || problem.Status != testCase.status {
			t.Fatalf("%s: error = %v, status = %d", testCase.name, err, problem.Status)
		}
	}
	var decoded target
	if err := decodeJSON(jsonRequest(`{"name":"a"}`, "application/json; charset=utf-8"), &decoded); err != nil || decoded.Name != "a" {
		t.Fatalf("valid: error = %v, decoded = %+v", err, decoded)
	}
}

func TestParsePage_Cases(t *testing.T) {
	cursor, limit, err := parsePage(httptest.NewRequest(http.MethodGet, "/v1/watches?cursor=abc&limit=10", nil))
	if err != nil || cursor != "abc" || limit != 10 {
		t.Fatalf("cursor = %q, limit = %d, error = %v", cursor, limit, err)
	}
	if _, limit, err := parsePage(httptest.NewRequest(http.MethodGet, "/v1/watches", nil)); err != nil || limit != 0 {
		t.Fatalf("omitted limit = %d, error = %v", limit, err)
	}
	if _, _, err := parsePage(httptest.NewRequest(http.MethodGet, "/v1/watches?limit=many", nil)); !errors.Is(err, errInvalidParameter) {
		t.Fatalf("error = %v", err)
	}
}
