package service

import (
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/dictyBase/fp-go-loom/loomcheck"
	"github.com/dictyBase/fp-go-loom/pipelinecheck"
	"github.com/stretchr/testify/require"
)

// isPhenotypeEntrypoint marks the handler and repository entry points of the
// create phenotype feature for the pipeline continuity rules.
func isPhenotypeEntrypoint(name string) bool {
	return name == "CreatePhenotype"
}

// copyRepoFiles copies files relative to the repository root into matching
// subdirectories of a temp dir, so the style gate checks only the new files.
func copyRepoFiles(t *testing.T, relPaths ...string) string {
	t.Helper()
	dst := t.TempDir()
	root := os.DirFS(filepath.Join("..", "..", ".."))
	for _, rel := range relPaths {
		body, err := fs.ReadFile(root, rel)
		require.NoError(t, err)
		target := filepath.Join(dst, filepath.FromSlash(rel))
		require.NoError(t, os.MkdirAll(filepath.Dir(target), 0o700))
		require.NoError(t, os.WriteFile(target, body, 0o600))
	}

	return dst
}

func TestCreatePhenotypeFpStyle(t *testing.T) {
	t.Parallel()
	dir := copyRepoFiles(
		t,
		"internal/repository/phenotype.go",
		"internal/repository/arangodb/phenotype_create.go",
		"internal/repository/arangodb/phenotype_create_statement.go",
		"internal/message/nats/group.go",
		"internal/app/service/create_phenotype.go",
	)
	cfg := pipelinecheck.Config{
		Roots:                     []string{dir},
		IsEntrypoint:              isPhenotypeEntrypoint,
		RequirePointFreeSeed:      true,
		RequirePointFreeBranching: true,
		RequireTrivialDelegate:    true,
	}
	pipelinecheck.Require(t, cfg)
	pipelinecheck.RequireBareIf(t, cfg)
	pipelinecheck.RequireNoIfErrInTryCatch(t, cfg)
	pipelinecheck.RequireNoNonRawTryCatchCallback(t, cfg)
	pipelinecheck.RequireNoRedundantFold(t, cfg)
	pipelinecheck.RequireNoImperativeLoop(t, cfg)
	pipelinecheck.RequireNoImperativeBranch(t, cfg)
	pipelinecheck.RequireNoDirectApply(t, cfg)
	pipelinecheck.RequireNoPopulatedStruct(t, cfg)
	pipelinecheck.RequireNoLocalPipeClosure(t, cfg)
	pipelinecheck.RequireNoFlap(t, cfg)
	pipelinecheck.RequireNoBoolExpr(t, cfg)
	pipelinecheck.RequireNoNewPipe(t, cfg)
	loomcheck.Require(t, loomcheck.Config{Roots: []string{dir}})
}
