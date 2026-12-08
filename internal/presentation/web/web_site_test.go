package web

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestNewSite_RoutesPagesLoginAndAssets(t *testing.T) {
	rig := newWebRig()
	assets := loadStaticFiles()
	site := NewSite(rig.pages, rig.login, assets)
	cases := []struct {
		method   string
		target   string
		status   int
		location string
	}{
		{http.MethodGet, "/watches", http.StatusSeeOther, "/auth/login"},
		{http.MethodGet, "/auth/login", http.StatusFound, ""},
		{http.MethodPost, "/auth/logout", http.StatusSeeOther, "/auth/login"},
		{http.MethodGet, "/auth/callback", http.StatusSeeOther, "/auth/login"},
		{http.MethodGet, assets.ResolvePath("app.css"), http.StatusOK, ""},
	}
	for _, testCase := range cases {
		recorder := httptest.NewRecorder()
		site.ServeHTTP(recorder, httptest.NewRequest(testCase.method, testCase.target, nil))
		if recorder.Code != testCase.status || !strings.HasPrefix(recorder.Header().Get("Location"), testCase.location) {
			t.Fatalf("%s %s = %d %q", testCase.method, testCase.target, recorder.Code, recorder.Header().Get("Location"))
		}
	}
}
