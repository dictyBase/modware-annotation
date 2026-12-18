package arangodb

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	E "github.com/IBM/fp-go/v2/either"
	F "github.com/IBM/fp-go/v2/function"
	"github.com/dictyBase/go-genproto/dictybaseapis/annotation"
	"github.com/dictyBase/modware-annotation/internal/model"
	"github.com/dictyBase/modware-annotation/internal/repository"
	"github.com/stretchr/testify/require"
)

const (
	phenoEntry     = "DBS0235507"
	phenoTerm      = "DDPHENO_0001192"
	phenoLabel     = "decreased number of autophagosomes"
	phenoObsolete  = "DDPHENO_0001198"
	phenoPubmed    = "17659086"
	phenoPubmedNew = "20097741"
	phenoEnvTerm   = "DDENVIR_0000016"
	phenoEnvTerm2  = "DDENVIR_0000026"
	phenoAssayTerm = "DDASSAY_0000047"
	phenoAssay2    = "DDASSAY_0000030"
	phenoCurator   = "curator@dictybase.org"
)

// setUpCreatePhenotype loads dicty_annotation and dicty_phenotypes, and adds
// one environment term and one assay term.
func setUpCreatePhenotype(
	t *testing.T,
) (*require.Assertions, repository.TaggedAnnotationRepository) {
	t.Helper()
	assert, repo := setUp(t)
	t.Cleanup(func() { tearDown(repo) })
	dir, err := os.Getwd()
	assert.NoError(err)
	fh, err := os.Open(
		filepath.Join(filepath.Dir(dir), "testdata", "dicty_phenotypes.json"),
	)
	assert.NoError(err)
	defer func() { _ = fh.Close() }()
	_, err = repo.LoadOboJSON(fh)
	assert.NoError(err)
	addPhenotypeTerm(t, repo, "Dicty Environment", phenoEnvTerm, "on non-nutrient agar")
	addPhenotypeTerm(t, repo, "Dicty Environment", phenoEnvTerm2, "in shaken suspension")
	addPhenotypeTerm(
		t, repo, "Dictyostelium Assay", phenoAssayTerm,
		"high throughput bright field microscopy",
	)
	addPhenotypeTerm(
		t, repo, "Dictyostelium Assay", phenoAssay2,
		"western blot",
	)

	return assert, repo
}

// addPhenotypeTerm adds one cv document and one active cvterm document.
func addPhenotypeTerm(
	t *testing.T,
	repo repository.TaggedAnnotationRepository,
	namespace, id, label string,
) {
	t.Helper()
	ctx := context.Background()
	dbh := repo.Dbh().Handler()
	cvColl, err := dbh.Collection(ctx, "cv")
	require.NoError(t, err)
	meta, err := cvColl.CreateDocument(ctx, map[string]any{
		"metadata": map[string]any{"namespace": namespace},
	})
	require.NoError(t, err)
	termColl, err := dbh.Collection(ctx, "cvterm")
	require.NoError(t, err)
	_, err = termColl.CreateDocument(ctx, map[string]any{
		"graph_id":   meta.ID.String(),
		"id":         id,
		"label":      label,
		"deprecated": false,
	})
	require.NoError(t, err)
}

// phenotypeParams builds the minimal params of one phenotype.
func phenotypeParams(entryID, phenotype, pubmedID string) repository.CreatePhenotypeParams {
	return F.Pipe4(
		repository.CreatePhenotypeParams{},
		phenotypeParamsL.EntryID.Set(entryID),
		phenotypeParamsL.Phenotype.Set(phenotype),
		phenotypeParamsL.PubmedID.Set(pubmedID),
		phenotypeParamsL.CreatedBy.Set(phenoCurator),
	)
}

// fullPhenotypeParams builds the params of one phenotype with all members.
func fullPhenotypeParams(entryID, note string) repository.CreatePhenotypeParams {
	return F.Pipe3(
		phenotypeParams(entryID, phenoTerm, phenoPubmed),
		phenotypeParamsL.Environment.Set(phenoEnvTerm),
		phenotypeParamsL.Assay.Set(phenoAssayTerm),
		phenotypeParamsL.Note.Set(note),
	)
}

// createPhenotype runs one repository call and returns a Go pair.
func createPhenotype(
	ctx context.Context,
	repo repository.TaggedAnnotationRepository,
	params repository.CreatePhenotypeParams,
) (*model.AnnoGroup, error) {
	return E.UnwrapError(repo.CreatePhenotype(ctx, params)())
}

// groupRank returns the one rank of all members of grp.
func groupRank(t *testing.T, grp *model.AnnoGroup) int64 {
	t.Helper()
	require.NotEmpty(t, grp.AnnoDocs)
	rank := grp.AnnoDocs[0].Rank
	for _, doc := range grp.AnnoDocs {
		require.Equal(t, rank, doc.Rank)
	}

	return rank
}

// countEntryAnnotations counts the annotations of phenoEntry.
func countEntryAnnotations(
	t *testing.T,
	repo repository.TaggedAnnotationRepository,
) int64 {
	t.Helper()
	count, err := repo.Dbh().CountWithParams(
		`FOR a IN annotation FILTER a.entry_id == @e RETURN 1`,
		map[string]any{"e": phenoEntry},
	)
	require.NoError(t, err)

	return count
}

// countEntryGroups counts the groups that hold an annotation of entryID.
func countEntryGroups(
	t *testing.T,
	repo repository.TaggedAnnotationRepository,
	entryID string,
) int64 {
	t.Helper()
	count, err := repo.Dbh().CountWithParams(
		`FOR g IN annotation_group
			FILTER LENGTH(
				FOR k IN g.group
					FILTER DOCUMENT("annotation", k).entry_id == @e
					RETURN 1
			) > 0
			RETURN 1`,
		map[string]any{"e": entryID},
	)
	require.NoError(t, err)

	return count
}

// newRankedAnnotation builds a CreateAnnotation request at one rank.
func newRankedAnnotation(
	entryID, ontology, tag string,
	rank int64,
) *annotation.NewTaggedAnnotation {
	return &annotation.NewTaggedAnnotation{
		Data: &annotation.NewTaggedAnnotation_Data{
			Type: "annotations",
			Attributes: &annotation.NewTaggedAnnotationAttributes{
				Value:     "novalue",
				CreatedBy: phenoCurator,
				Tag:       tag,
				Ontology:  ontology,
				EntryId:   entryID,
				Rank:      rank,
			},
		},
	}
}

func TestPhenotypeMembers(t *testing.T) {
	t.Parallel()
	assert := require.New(t)
	minimal := phenotypeMembers(phenotypeParams(phenoEntry, phenoTerm, phenoPubmed))
	assert.Equal(
		[]phenotypeMember{
			newPhenotypeMember("Dicty Phenotypes", phenoTerm, "novalue"),
			newPhenotypeMember("dicty_annotation", "pubmed id", phenoPubmed),
		},
		minimal,
	)
	blankNote := F.Pipe1(
		phenotypeParams(phenoEntry, phenoTerm, phenoPubmed),
		phenotypeParamsL.Note.Set("   \t\n "),
	)
	assert.Equal(minimal, phenotypeMembers(blankNote), "whitespace-only note is skipped")
	full := phenotypeMembers(fullPhenotypeParams(phenoEntry, "  slow  "))
	assert.Equal(
		[]phenotypeMember{
			newPhenotypeMember("Dicty Phenotypes", phenoTerm, "novalue"),
			newPhenotypeMember("dicty_annotation", "pubmed id", phenoPubmed),
			newPhenotypeMember("Dicty Environment", phenoEnvTerm, "novalue"),
			newPhenotypeMember("Dictyostelium Assay", phenoAssayTerm, "novalue"),
			newPhenotypeMember("dicty_annotation", "public note", "slow"),
		},
		full,
	)
}

func TestCreatePhenotypeMinimal(t *testing.T) {
	t.Parallel()
	assert, repo := setUpCreatePhenotype(t)
	grp, err := createPhenotype(
		context.Background(), repo,
		phenotypeParams(phenoEntry, phenoTerm, phenoPubmed),
	)
	assert.NoError(err)
	assert.NotEmpty(grp.GroupID)
	assert.Len(grp.AnnoDocs, 2)
	for _, doc := range grp.AnnoDocs {
		assert.NotEmpty(doc.Key)
		assert.Equal(int64(0), doc.Rank)
		assert.Equal(int64(1), doc.Version)
		assert.False(doc.IsObsolete)
		assert.Equal(phenoEntry, doc.EnrtyID)
		assert.Equal(phenoCurator, doc.CreatedBy)
		assert.Empty(doc.EditableValue)
	}
	pheno, ref := grp.AnnoDocs[0], grp.AnnoDocs[1]
	assert.Equal(phenoLabel, pheno.Tag)
	assert.Equal(phenoTerm, pheno.TagID)
	assert.Equal("Dicty Phenotypes", pheno.Ontology)
	assert.Equal("novalue", pheno.Value)
	assert.Equal("pubmed id", ref.Tag)
	assert.Equal(phenoPubmed, ref.Value)
	assert.Equal(int64(2), countEntryAnnotations(t, repo))
	assert.Equal(int64(1), countEntryGroups(t, repo, phenoEntry))
}

func TestCreatePhenotypeFull(t *testing.T) {
	t.Parallel()
	assert, repo := setUpCreatePhenotype(t)
	grp, err := createPhenotype(
		context.Background(), repo, fullPhenotypeParams(phenoEntry, "  slow  "),
	)
	assert.NoError(err)
	assert.Len(grp.AnnoDocs, 5)
	assert.Equal(int64(0), groupRank(t, grp))
	ontologies := make([]string, 0, len(grp.AnnoDocs))
	for _, doc := range grp.AnnoDocs {
		ontologies = append(ontologies, doc.Ontology)
	}
	assert.Equal(
		[]string{
			"Dicty Phenotypes", "dicty_annotation", "Dicty Environment",
			"Dictyostelium Assay", "dicty_annotation",
		},
		ontologies,
	)
	assert.Equal("public note", grp.AnnoDocs[4].Tag)
	assert.Equal("slow", grp.AnnoDocs[4].Value)
	assert.Empty(grp.AnnoDocs[4].EditableValue)
}

func TestCreatePhenotypeRanks(t *testing.T) {
	t.Parallel()
	assert, repo := setUpCreatePhenotype(t)
	ctx := context.Background()

	_, err := repo.AddAnnotation(
		newRankedAnnotation(phenoEntry, "dicty_annotation", "description", 5),
	)
	assert.NoError(err)
	grp, err := createPhenotype(ctx, repo, phenotypeParams(phenoEntry, phenoTerm, phenoPubmed))
	assert.NoError(err)
	assert.Equal(int64(0), groupRank(t, grp), "an unrelated tag does not count")

	second := "DBS0235508"
	_, err = repo.AddAnnotation(
		newRankedAnnotation(second, "dicty_annotation", "public note", 2),
	)
	assert.NoError(err)
	grp, err = createPhenotype(ctx, repo, fullPhenotypeParams(second, "slow"))
	assert.NoError(err)
	assert.Equal(int64(3), groupRank(t, grp), "a member tag counts")
	grp, err = createPhenotype(ctx, repo, phenotypeParams(second, "DDPHENO_0001190", phenoPubmed))
	assert.NoError(err)
	assert.Equal(int64(4), groupRank(t, grp))

	third := "DBS0235509"
	_, err = repo.AddAnnotation(
		newRankedAnnotation(third, "Dicty Environment", phenoEnvTerm, 6),
	)
	assert.NoError(err)
	grp, err = createPhenotype(ctx, repo, phenotypeParams(third, phenoTerm, phenoPubmed))
	assert.NoError(err)
	assert.Equal(int64(7), groupRank(t, grp), "a phenotype ontology term counts")
}

func TestCreatePhenotypeSamePhenotypeNewPaper(t *testing.T) {
	t.Parallel()
	assert, repo := setUpCreatePhenotype(t)
	ctx := context.Background()
	first, err := createPhenotype(ctx, repo, phenotypeParams(phenoEntry, phenoTerm, phenoPubmed))
	assert.NoError(err)
	second, err := createPhenotype(ctx, repo, phenotypeParams(phenoEntry, phenoTerm, phenoPubmedNew))
	assert.NoError(err)
	assert.Equal(int64(0), groupRank(t, first))
	assert.Equal(int64(1), groupRank(t, second))
}

func TestCreatePhenotypeDuplicate(t *testing.T) {
	t.Parallel()
	assert, repo := setUpCreatePhenotype(t)
	ctx := context.Background()
	params := phenotypeParams(phenoEntry, phenoTerm, phenoPubmed)
	grp, err := createPhenotype(ctx, repo, params)
	assert.NoError(err)

	_, err = createPhenotype(ctx, repo, params)
	assert.Error(err)
	assert.True(repository.IsPhenotypeExists(err))
	assert.Equal(int64(2), countEntryAnnotations(t, repo))
	assert.Equal(int64(1), countEntryGroups(t, repo, phenoEntry))

	_, err = repo.EditAnnotation(&annotation.TaggedAnnotationUpdate{
		Data: &annotation.TaggedAnnotationUpdate_Data{
			Type: "annotations",
			Id:   grp.AnnoDocs[1].Key,
			Attributes: &annotation.TaggedAnnotationUpdateAttributes{
				Value:         phenoPubmedNew,
				EditableValue: phenoPubmedNew,
				CreatedBy:     phenoCurator,
			},
		},
	})
	assert.NoError(err)
	again, err := createPhenotype(ctx, repo, params)
	assert.NoError(err, "the edit releases the old key")
	assert.Equal(int64(1), groupRank(t, again))
	_, err = createPhenotype(ctx, repo, phenotypeParams(phenoEntry, phenoTerm, phenoPubmedNew))
	assert.True(repository.IsPhenotypeExists(err), "the edit holds the new key")
}

func TestCreatePhenotypeDuplicateIncludesEnvironmentAndAssay(t *testing.T) {
	t.Parallel()
	assert, repo := setUpCreatePhenotype(t)
	ctx := context.Background()

	// First phenotype annotation has environment and assay; the next has no environment (cpnC- case).
	withEnv := fullPhenotypeParams(phenoEntry, "SibA expression in vegetative stage")
	first, err := createPhenotype(ctx, repo, withEnv)
	assert.NoError(err)
	assert.Equal(int64(0), groupRank(t, first))

	noEnv := F.Pipe2(
		phenotypeParams(phenoEntry, phenoTerm, phenoPubmed),
		phenotypeParamsL.Assay.Set(phenoAssayTerm),
		phenotypeParamsL.Note.Set("RegA levels in vegetative cells"),
	)
	second, err := createPhenotype(ctx, repo, noEnv)
	assert.NoError(err, "empty environment must not collide with populated environment")
	assert.Equal(int64(1), groupRank(t, second))

	// Different environment succeeds.
	otherEnv := F.Pipe1(withEnv, phenotypeParamsL.Environment.Set(phenoEnvTerm2))
	third, err := createPhenotype(ctx, repo, otherEnv)
	assert.NoError(err, "different environment must succeed")
	assert.Equal(int64(2), groupRank(t, third))

	// Different assay succeeds.
	otherAssay := F.Pipe1(withEnv, phenotypeParamsL.Assay.Set(phenoAssay2))
	fourth, err := createPhenotype(ctx, repo, otherAssay)
	assert.NoError(err, "different assay must succeed")
	assert.Equal(int64(3), groupRank(t, fourth))

	// Empty assay does not collide with populated assay.
	noAssay := F.Pipe1(withEnv, phenotypeParamsL.Assay.Set(""))
	fifth, err := createPhenotype(ctx, repo, noAssay)
	assert.NoError(err, "empty assay must not collide with populated assay")
	assert.Equal(int64(4), groupRank(t, fifth))

	// Populated environment does not collide with an earlier empty-environment group.
	reverseEntry := "DBS0235510"
	_, err = createPhenotype(ctx, repo, phenotypeParams(reverseEntry, phenoTerm, phenoPubmed))
	assert.NoError(err)
	reverseWithEnv := F.Pipe1(
		phenotypeParams(reverseEntry, phenoTerm, phenoPubmed),
		phenotypeParamsL.Environment.Set(phenoEnvTerm),
	)
	_, err = createPhenotype(ctx, repo, reverseWithEnv)
	assert.NoError(err, "populated environment must not collide with earlier empty environment")

	// Same key with a different note is still a duplicate and names env and assay.
	diffNote := F.Pipe1(withEnv, phenotypeParamsL.Note.Set("completely different note"))
	_, err = createPhenotype(ctx, repo, diffNote)
	assert.Error(err)
	assert.True(repository.IsPhenotypeExists(err))
	assert.Contains(err.Error(), phenoEnvTerm)
	assert.Contains(err.Error(), phenoAssayTerm)

	// Same key with an empty note is also a duplicate.
	emptyNote := F.Pipe1(withEnv, phenotypeParamsL.Note.Set(""))
	_, err = createPhenotype(ctx, repo, emptyNote)
	assert.Error(err)
	assert.True(repository.IsPhenotypeExists(err))

	// Exact duplicate of the empty-environment phenotype annotation fails too.
	_, err = createPhenotype(ctx, repo, noEnv)
	assert.Error(err)
	assert.True(repository.IsPhenotypeExists(err))
	assert.NotContains(err.Error(), "environment")
	assert.Contains(err.Error(), phenoAssayTerm)
}

func TestCreatePhenotypeRecreateAfterSoftDelete(t *testing.T) {
	t.Parallel()
	assert, repo := setUpCreatePhenotype(t)
	ctx := context.Background()
	params := phenotypeParams(phenoEntry, phenoTerm, phenoPubmed)
	first, err := createPhenotype(ctx, repo, params)
	assert.NoError(err)
	for _, doc := range first.AnnoDocs {
		assert.NoError(repo.RemoveAnnotation(doc.Key, false))
	}

	recreated, err := createPhenotype(ctx, repo, params)
	assert.NoError(err, "soft-deleted annotations do not block recreation")
	assert.Equal(int64(0), groupRank(t, recreated))
}

func TestCreatePhenotypeUnknownTerm(t *testing.T) {
	t.Parallel()
	assert, repo := setUpCreatePhenotype(t)
	ctx := context.Background()
	cases := []repository.CreatePhenotypeParams{
		phenotypeParams(phenoEntry, "DDPHENO_9999999", phenoPubmed),
		phenotypeParams(phenoEntry, phenoObsolete, phenoPubmed),
		F.Pipe1(
			phenotypeParams(phenoEntry, phenoTerm, phenoPubmed),
			phenotypeParamsL.Environment.Set("DDENVIR_9999999"),
		),
	}
	for _, params := range cases {
		_, err := createPhenotype(ctx, repo, params)
		assert.True(repository.IsAnnoTagNotFound(err), "%v", err)
	}
	assert.Equal(int64(0), countEntryAnnotations(t, repo))
}

func TestCreatePhenotypeConcurrentRanks(t *testing.T) {
	t.Parallel()
	assert, repo := setUpCreatePhenotype(t)
	ctx := context.Background()
	terms := []string{phenoTerm, "DDPHENO_0001190", "DDPHENO_0001191", "DDPHENO_0001121"}
	ranks := make([]int64, len(terms))
	errs := make([]error, len(terms))
	var wg sync.WaitGroup
	for idx, term := range terms {
		wg.Go(func() {
			grp, err := createPhenotype(ctx, repo, phenotypeParams(phenoEntry, term, phenoPubmed))
			errs[idx] = err
			if err == nil {
				ranks[idx] = grp.AnnoDocs[0].Rank
			}
		})
	}
	wg.Wait()
	for _, err := range errs {
		assert.NoError(err)
	}
	slices.Sort(ranks)
	assert.Equal([]int64{0, 1, 2, 3}, ranks)
}

func TestCreatePhenotypeConcurrentDuplicate(t *testing.T) {
	t.Parallel()
	assert, repo := setUpCreatePhenotype(t)
	ctx := context.Background()
	params := phenotypeParams(phenoEntry, phenoTerm, phenoPubmed)
	errs := make([]error, 2)
	var wg sync.WaitGroup
	for idx := range 2 {
		wg.Go(func() {
			_, errs[idx] = createPhenotype(ctx, repo, params)
		})
	}
	wg.Wait()
	var succeeded, exists int
	for _, err := range errs {
		switch {
		case err == nil:
			succeeded++
		case repository.IsPhenotypeExists(err):
			exists++
		default:
			t.Fatalf("unexpected error: %v", err)
		}
	}
	assert.Equal(1, succeeded)
	assert.Equal(1, exists)
	assert.Equal(int64(2), countEntryAnnotations(t, repo))
	assert.Equal(int64(1), countEntryGroups(t, repo, phenoEntry))
}

func TestCreatePhenotypeNilContext(t *testing.T) {
	t.Parallel()
	assert, repo := setUpCreatePhenotype(t)
	var nilCtx context.Context
	grp, err := createPhenotype(nilCtx, repo, phenotypeParams(phenoEntry, phenoTerm, phenoPubmed))
	assert.NoError(err)
	assert.Equal(int64(0), groupRank(t, grp))
}

func TestCreatePhenotypeCanceledContext(t *testing.T) {
	t.Parallel()
	assert, repo := setUpCreatePhenotype(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := createPhenotype(ctx, repo, phenotypeParams(phenoEntry, phenoTerm, phenoPubmed))
	assert.Error(err)
	assert.Equal(int64(0), countEntryAnnotations(t, repo))
}
