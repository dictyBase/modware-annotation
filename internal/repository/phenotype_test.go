package repository_test

import (
	"errors"
	"fmt"
	"testing"

	fperrors "github.com/IBM/fp-go/v2/errors"
	F "github.com/IBM/fp-go/v2/function"
	"github.com/dictyBase/modware-annotation/internal/repository"
	"github.com/stretchr/testify/require"
)

func TestPhenotypeExistsError(t *testing.T) {
	t.Parallel()
	assert := require.New(t)
	err := repository.NewPhenotypeExistsError("DBS0235507", "DDPHENO_0001192", "17659086")
	assert.Equal(
		"phenotype DDPHENO_0001192 with pubmed id 17659086 already exists for entry DBS0235507",
		err.Error(),
	)
	assert.True(repository.IsPhenotypeExists(err))
	assert.True(repository.IsPhenotypeExists(fmt.Errorf("wrap: %w", err)))
	assert.True(repository.IsPhenotypeExists(fperrors.OnError("outer")(err)))
	assert.False(repository.IsPhenotypeExists(errors.New("boom")))
}

func TestCreatePhenotypeParamsLenses(t *testing.T) {
	t.Parallel()
	assert := require.New(t)
	pl := repository.MakeCreatePhenotypeParamsLenses()
	params := F.Pipe7(
		repository.CreatePhenotypeParams{},
		pl.EntryID.Set("DBS0235507"),
		pl.Phenotype.Set("DDPHENO_0001192"),
		pl.PubmedID.Set("17659086"),
		pl.Environment.Set("DDENVIR_0000016"),
		pl.Assay.Set("DDASSAY_0000047"),
		pl.Note.Set("slow"),
		pl.CreatedBy.Set("curator@dictybase.org"),
	)
	assert.Equal("DBS0235507", pl.EntryID.Get(params))
	assert.Equal("DDPHENO_0001192", pl.Phenotype.Get(params))
	assert.Equal("17659086", pl.PubmedID.Get(params))
	assert.Equal("DDENVIR_0000016", pl.Environment.Get(params))
	assert.Equal("DDASSAY_0000047", pl.Assay.Get(params))
	assert.Equal("slow", pl.Note.Get(params))
	assert.Equal("curator@dictybase.org", pl.CreatedBy.Get(params))
}
