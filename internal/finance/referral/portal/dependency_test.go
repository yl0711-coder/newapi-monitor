package portal

import (
	"go/parser"
	gotoken "go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// Keep the external boundary free of accidental store/upstream dependencies.
// Runtime composition belongs in the parent package, not in this DTO/client.
func TestPortalDependencyBoundary(t *testing.T) {
	if _, e := os.Stat("api.go"); os.IsNotExist(e) {
		t.Skip("source-only architecture check; executed in native source tree")
	}
	for _, dir := range []string{".", "../../../../cmd/financeportal"} {
		entries, e := os.ReadDir(dir)
		if e != nil {
			t.Fatal(e)
		}
		for _, entry := range entries {
			name := entry.Name()
			if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
				continue
			}
			f, e := parser.ParseFile(gotoken.NewFileSet(), filepath.Join(dir, name), nil, parser.ImportsOnly)
			if e != nil {
				t.Fatal(e)
			}
			for _, im := range f.Imports {
				path, e := strconv.Unquote(im.Path.Value)
				if e != nil {
					t.Fatal(e)
				}
				if strings.Contains(strings.Split(path, "/")[0], ".") && path != "golang.org/x/sys/unix" && path != "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/portal" {
					t.Fatal("portal imported internal/third-party data access", name, path)
				}
			}
		}
	}
}
