package repository

import (
	"errors"
	"fmt"

	F "github.com/IBM/fp-go/v2/function"
)

//go:generate go run github.com/IBM/fp-go/v2@v2.13.4 lens --dir . --filename gen_lens.go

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
// phenotype with the same term and the same PubMed ID.
// fp-go:Lens
type PhenotypeExistsError struct {
	EntryID   string
	Phenotype string
	PubmedID  string
}

var phenotypeExistsL = MakePhenotypeExistsErrorLenses()

// NewPhenotypeExistsError returns a PhenotypeExistsError for one strain,
// phenotype term, and PubMed ID.
func NewPhenotypeExistsError(entryID, phenotype, pubmedID string) error {
	return F.Pipe3(
		PhenotypeExistsError{},
		phenotypeExistsL.EntryID.Set(entryID),
		phenotypeExistsL.Phenotype.Set(phenotype),
		phenotypeExistsL.PubmedID.Set(pubmedID),
	)
}

// Error returns the error message of a PhenotypeExistsError.
func (pe PhenotypeExistsError) Error() string {
	phenotype := phenotypeExistsL.Phenotype.Get(pe)
	pubmedID := phenotypeExistsL.PubmedID.Get(pe)
	entryID := phenotypeExistsL.EntryID.Get(pe)

	return fmt.Sprintf(
		"phenotype %s with pubmed id %s already exists for entry %s",
		phenotype,
		pubmedID,
		entryID,
	)
}

// IsPhenotypeExists reports whether err holds a PhenotypeExistsError.
func IsPhenotypeExists(err error) bool {
	var target PhenotypeExistsError

	return errors.As(err, &target)
}
