package repository

import (
	"errors"
	"fmt"

	A "github.com/IBM/fp-go/v2/array"
	F "github.com/IBM/fp-go/v2/function"
	S "github.com/IBM/fp-go/v2/string"
	endoutils "github.com/dictyBase/fp-go-loom/endomorphism"
	"github.com/dictyBase/fp-go-loom/strutils"
)

//go:generate go run github.com/IBM/fp-go/v2@v2.13.5 lens --dir . --filename gen_lens.go

// CreatePhenotypeParams holds the validated input of one phenotype write.
// Environment, Assay, and Note are empty when the request leaves them out.
// fp-go:Lens
type CreatePhenotypeParams struct {
	EntryID     string
	Phenotype   string
	PubmedID    string
	Environment string
	Assay       string
	Note        string
	CreatedBy   string
}

// PhenotypeExistsError is returned when the strain already has an active
// phenotype with the same term, PubMed ID, environment, and assay.
// fp-go:Lens
type PhenotypeExistsError struct {
	EntryID     string
	Phenotype   string
	PubmedID    string
	Environment string
	Assay       string
}

var (
	createPhenotypeParamsL = MakeCreatePhenotypeParamsLenses()
	phenotypeExistsL       = MakePhenotypeExistsErrorLenses()

	phenotypeExistsFrom = endoutils.BuildFrom(
		A.From(
			F.Flow2(createPhenotypeParamsL.EntryID.Get, phenotypeExistsL.EntryID.Set),
			F.Flow2(createPhenotypeParamsL.Phenotype.Get, phenotypeExistsL.Phenotype.Set),
			F.Flow2(createPhenotypeParamsL.PubmedID.Get, phenotypeExistsL.PubmedID.Set),
			F.Flow2(createPhenotypeParamsL.Environment.Get, phenotypeExistsL.Environment.Set),
			F.Flow2(createPhenotypeParamsL.Assay.Get, phenotypeExistsL.Assay.Set),
		),
	)

	formatPhenotypeQualifier = F.Pipe1(
		A.From(
			F.Flow2(phenotypeExistsL.PubmedID.Get, S.Prepend("pubmed id ")),
			F.Flow2(phenotypeExistsL.Environment.Get, strutils.MapNonEmpty(S.Prepend("environment "))),
			F.Flow2(phenotypeExistsL.Assay.Get, strutils.MapNonEmpty(S.Prepend("assay "))),
		),
		strutils.ConcatFields[PhenotypeExistsError](strutils.Comma),
	)
)

// NewPhenotypeExistsError returns a PhenotypeExistsError for one strain,
// phenotype term, PubMed ID, environment, and assay.
func NewPhenotypeExistsError(params CreatePhenotypeParams) error {
	return phenotypeExistsFrom(params)
}

// Error returns the error message of a PhenotypeExistsError.
func (pe PhenotypeExistsError) Error() string {
	phenotype := phenotypeExistsL.Phenotype.Get(pe)
	qualifiers := formatPhenotypeQualifier(pe)
	entryID := phenotypeExistsL.EntryID.Get(pe)

	return fmt.Sprintf(
		"phenotype %s with %s already exists for entry %s",
		phenotype,
		qualifiers,
		entryID,
	)
}

// IsPhenotypeExists reports whether err holds a PhenotypeExistsError.
func IsPhenotypeExists(err error) bool {
	var target PhenotypeExistsError

	return errors.As(err, &target)
}
