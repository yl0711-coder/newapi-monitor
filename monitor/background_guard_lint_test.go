package monitor

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A panic in any goroutine ends the whole process, so every goroutine the
// monitor binary starts must go through goSupervised/goGuarded/runGuarded, or
// carry a "background-guard:" comment on the line above (or the same line)
// that says why it cannot panic or how it recovers itself.
func TestEveryBackgroundGoroutineIsGuarded(t *testing.T) {
	dirs := []string{".", "../internal/monthlydraft"}
	var unguarded []string
	for _, dir := range dirs {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			name := entry.Name()
			if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") || name == "background_guard.go" {
				continue
			}
			path := filepath.Join(dir, name)
			fset := token.NewFileSet()
			file, err := parser.ParseFile(fset, path, nil, parser.ParseComments)
			if err != nil {
				t.Fatal(err)
			}
			annotated := map[int]bool{}
			for _, group := range file.Comments {
				for _, comment := range group.List {
					if strings.Contains(comment.Text, "background-guard:") {
						line := fset.Position(comment.Slash).Line
						annotated[line], annotated[line+1] = true, true
					}
				}
			}
			ast.Inspect(file, func(node ast.Node) bool {
				stmt, ok := node.(*ast.GoStmt)
				if !ok {
					return true
				}
				if pos := fset.Position(stmt.Go); !annotated[pos.Line] && !recoversFirst(stmt) {
					unguarded = append(unguarded, pos.String())
				}
				return true
			})
		}
	}
	if len(unguarded) > 0 {
		t.Fatalf("goroutines without panic protection (use goSupervised/goGuarded, or annotate with background-guard:):\n%s", strings.Join(unguarded, "\n"))
	}
}

// recoversFirst accepts `go func() { defer recoverBackground(...) ... }()` and
// goroutines whose deferred calls include one to recoverBackground.
func recoversFirst(stmt *ast.GoStmt) bool {
	lit, ok := stmt.Call.Fun.(*ast.FuncLit)
	if !ok {
		return false
	}
	for _, s := range lit.Body.List {
		deferred, ok := s.(*ast.DeferStmt)
		if !ok {
			continue
		}
		if ident, ok := deferred.Call.Fun.(*ast.Ident); ok && ident.Name == "recoverBackground" {
			return true
		}
	}
	return false
}
