package web

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io/fs"
	"net/http"
	"path"
	"strings"
)

const (
	staticPrefix  = "/static/"
	hashLength    = 12
	immutableAge  = "public, max-age=31536000, immutable"
	staticFolder  = "static"
	unknownAssets = "missing"
)

var contentTypes = map[string]string{
	".css": "text/css; charset=utf-8",
	".js":  "text/javascript; charset=utf-8",
}

type StaticFiles struct {
	paths map[string]string
	files map[string][]byte
}

func NewStaticFiles() (*StaticFiles, error) {
	static := &StaticFiles{paths: map[string]string{}, files: map[string][]byte{}}
	entries, errs := fs.ReadDir(embedded, staticFolder)
	for _, entry := range entries {
		content, err := fs.ReadFile(embedded, path.Join(staticFolder, entry.Name()))
		hashed := buildHashedName(entry.Name(), content)
		static.paths[entry.Name()], static.files[hashed], errs = hashed, content, errors.Join(errs, err)
	}
	return static, errs
}

func (s *StaticFiles) ResolvePath(name string) string {
	hashed, isKnown := s.paths[name]
	if !isKnown {
		return staticPrefix + unknownAssets
	}
	return staticPrefix + hashed
}

func (s *StaticFiles) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	name := strings.TrimPrefix(request.URL.Path, staticPrefix)
	content, isKnown := s.files[name]
	if !isKnown {
		http.NotFound(writer, request)
		return
	}
	writer.Header().Set("Content-Type", contentTypes[path.Ext(name)])
	writer.Header().Set("Cache-Control", immutableAge)
	writer.Header().Set("X-Content-Type-Options", "nosniff")
	_, _ = writer.Write(content)
}

func buildHashedName(name string, content []byte) string {
	sum := sha256.Sum256(content)
	extension := path.Ext(name)
	return strings.TrimSuffix(name, extension) + "." + hex.EncodeToString(sum[:])[:hashLength] + extension
}
