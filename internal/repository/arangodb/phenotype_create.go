package arangodb

import (
	"context"
	"strings"
	"time"

	A "github.com/IBM/fp-go/v2/array"
	E "github.com/IBM/fp-go/v2/either"
	EQ "github.com/IBM/fp-go/v2/eq"
	fperrors "github.com/IBM/fp-go/v2/errors"
	F "github.com/IBM/fp-go/v2/function"
	IOE "github.com/IBM/fp-go/v2/ioeither"
	L "github.com/IBM/fp-go/v2/optics/lens"
	P "github.com/IBM/fp-go/v2/predicate"
	S "github.com/IBM/fp-go/v2/string"
	driver "github.com/arangodb/go-driver"
	predord "github.com/dictyBase/fp-go-loom/predicate/ord"
	"github.com/dictyBase/modware-annotation/internal/model"
	"github.com/dictyBase/modware-annotation/internal/repository"
)

//go:generate go run github.com/IBM/fp-go/v2@v2.13.4 lens --dir . --filename gen_lens.go

const (
	// tagPubmedID is the dicty_annotation tag of the reference member.
	tagPubmedID = "pubmed id"
	// phenotypeNoValue is the value of the term members of a phenotype.
	phenotypeNoValue = "novalue"
	// phenotypeTxLockTimeout is the time a writer waits for the exclusive
	// lock of another phenotype writer.
	phenotypeTxLockTimeout = 30 * time.Second
)

// phenotypeMember is one member of a phenotype before term resolution.
// fp-go:Lens
type phenotypeMember struct {
	ontology string
	tag      string
	value    string
}

// phenotypeMemberRow is one resolved member. It is the element type of
// the @members bind parameter.
// fp-go:Lens
type phenotypeMemberRow struct {
	Value    string `json:"value"`
	Cvtid    string `json:"cvtid"`
	Ontology string `json:"ontology"`
	Tag      string `json:"tag"`
	TagID    string `json:"tag_id"`
}

// phenotypeState carries the inputs, resolved members, transaction handles,
// and result of one CreatePhenotype run.
// fp-go:Lens
type phenotypeState struct {
	ctx     context.Context
	params  repository.CreatePhenotypeParams
	members []phenotypeMemberRow
	txID    driver.TransactionID
	txCtx   context.Context
	rank    int64
	group   *model.AnnoGroup
}

var (
	phenotypeMemberL    = MakephenotypeMemberLenses()
	phenotypeMemberRowL = MakephenotypeMemberRowLenses()
	phenotypeStateL     = MakephenotypeStateLenses()
	phenotypeParamsL    = repository.MakeCreatePhenotypeParamsLenses()

	txExclusiveLens = L.MakeLens(
		func(c driver.TransactionCollections) []string { return c.Exclusive },
		func(c driver.TransactionCollections, v []string) driver.TransactionCollections {
			c.Exclusive = v
			return c
		},
	)
	txReadLens = L.MakeLens(
		func(c driver.TransactionCollections) []string { return c.Read },
		func(c driver.TransactionCollections, v []string) driver.TransactionCollections {
			c.Read = v
			return c
		},
	)
	txLockTimeoutLens = L.MakeLens(
		func(o driver.BeginTransactionOptions) time.Duration { return o.LockTimeout },
		func(o driver.BeginTransactionOptions, v time.Duration) driver.BeginTransactionOptions {
			o.LockTimeout = v
			return o
		},
	)
	annoTagNameLens = L.MakeLensRef(
		func(t *model.AnnoTag) string { return t.Name },
		func(t *model.AnnoTag, v string) *model.AnnoTag {
			t.Name = v
			return t
		},
	)
	annoTagIDLens = L.MakeLensRef(
		func(t *model.AnnoTag) string { return t.ID },
		func(t *model.AnnoTag, v string) *model.AnnoTag {
			t.ID = v
			return t
		},
	)

	// isFilledPhenotypeMember keeps a member with a tag and a value. An empty
	// optional request field gives an empty tag or an empty value.
	isFilledPhenotypeMember = F.Pipe1(
		F.Flow2(phenotypeMemberL.tag.Get, S.IsNonEmpty),
		P.And(F.Flow2(phenotypeMemberL.value.Get, S.IsNonEmpty)),
	)
	isNoPhenotypeDuplicate = F.Pipe1(0, EQ.Equals(predord.IntEq))

	beginPhenotypeTxFault   = fperrors.OnError("error in starting phenotype transaction")
	commitPhenotypeTxFault  = fperrors.OnError("error in committing phenotype transaction")
	phenotypeDuplicateFault = fperrors.OnError("error in phenotype duplicate query")
	phenotypeRankFault      = fperrors.OnError("error in phenotype rank query")
	phenotypeInsertFault    = fperrors.OnError("error in phenotype insert query")
	phenotypeRankOntologies = []string{phenotypeOntology, environmentOntology, assayOntology}
)

// CreatePhenotype writes one phenotype of a strain as one annotation group.
// It resolves the member terms, starts a stream transaction, writes the
// group, and commits or rolls back on error.
func (ar *arangorepository) CreatePhenotype(
	ctx context.Context,
	params repository.CreatePhenotypeParams,
) IOE.IOEither[error, *model.AnnoGroup] {
	baseCtx := normalizeQueryContext(ctx)

	return F.Pipe7(
		phenotypeState{},
		IOE.Of[error, phenotypeState],
		IOE.LetTo[error](phenotypeStateL.ctx.Set, baseCtx),
		IOE.LetTo[error](phenotypeStateL.params.Set, params),
		IOE.Bind(phenotypeStateL.members.Set, ar.resolvePhenotypeMembers),
		IOE.Bind(phenotypeStateL.txID.Set, ar.beginPhenotypeTx),
		IOE.Let[error](phenotypeStateL.txCtx.Set, bindPhenotypeTxCtx),
		IOE.Chain(ar.writeAndCommitPhenotype),
	)
}

// newPhenotypeMember builds one member before term resolution.
func newPhenotypeMember(ontology, tag, value string) phenotypeMember {
	return F.Pipe3(
		phenotypeMember{},
		phenotypeMemberL.ontology.Set(ontology),
		phenotypeMemberL.tag.Set(tag),
		phenotypeMemberL.value.Set(value),
	)
}

// phenotypeMembers lists the members of params in a fixed order: phenotype,
// pubmed id, environment, assay, public note. It trims note and drops any
// empty optional member.
func phenotypeMembers(params repository.CreatePhenotypeParams) []phenotypeMember {
	phenotype := phenotypeParamsL.Phenotype.Get(params)
	pubmedID := phenotypeParamsL.PubmedID.Get(params)
	environment := phenotypeParamsL.Environment.Get(params)
	assay := phenotypeParamsL.Assay.Get(params)
	note := F.Pipe2(params, phenotypeParamsL.Note.Get, strings.TrimSpace)

	return F.Pipe6(
		A.Empty[phenotypeMember](),
		A.Push(newPhenotypeMember(phenotypeOntology, phenotype, phenotypeNoValue)),
		A.Push(newPhenotypeMember(dictyAnnotationOntology, tagPubmedID, pubmedID)),
		A.Push(newPhenotypeMember(environmentOntology, environment, phenotypeNoValue)),
		A.Push(newPhenotypeMember(assayOntology, assay, phenotypeNoValue)),
		A.Push(newPhenotypeMember(dictyAnnotationOntology, tagPublicNote, note)),
		A.Filter(isFilledPhenotypeMember),
	)
}

// toPhenotypeMemberRow joins a member with its resolved term.
func toPhenotypeMemberRow(member phenotypeMember, term resolvedTag) phenotypeMemberRow {
	tag := resolvedAnnoTagLens.Get(term)
	value := phenotypeMemberL.value.Get(member)
	cvtid := resolvedTagKeyLens.Get(term)
	ontology := phenotypeMemberL.ontology.Get(member)
	label := annoTagNameLens.Get(tag)
	tagID := annoTagIDLens.Get(tag)

	return F.Pipe5(
		phenotypeMemberRow{},
		phenotypeMemberRowL.Value.Set(value),
		phenotypeMemberRowL.Cvtid.Set(cvtid),
		phenotypeMemberRowL.Ontology.Set(ontology),
		phenotypeMemberRowL.Tag.Set(label),
		phenotypeMemberRowL.TagID.Set(tagID),
	)
}

// resolvePhenotypeMember resolves the term of one member to one active term.
func (ar *arangorepository) resolvePhenotypeMember(
	ctx context.Context,
	member phenotypeMember,
) IOE.IOEither[error, phenotypeMemberRow] {
	ontology := phenotypeMemberL.ontology.Get(member)
	tag := phenotypeMemberL.tag.Get(member)

	return F.Pipe1(
		ar.resolveTag(ctx, ontology, tag, activeTermsOnly),
		IOE.Map[error](F.Bind1st(toPhenotypeMemberRow, member)),
	)
}

// resolvePhenotypeMembers resolves the terms of all members, one at a time.
// An unknown or obsolete term stops the run before the transaction starts.
func (ar *arangorepository) resolvePhenotypeMembers(
	s phenotypeState,
) IOE.IOEither[error, []phenotypeMemberRow] {
	ctx := phenotypeStateL.ctx.Get(s)

	return F.Pipe3(
		s,
		phenotypeStateL.params.Get,
		phenotypeMembers,
		IOE.TraverseArraySeq(F.Bind1st(ar.resolvePhenotypeMember, ctx)),
	)
}

// phenotypeTxCollections lists the collections of the transaction. The write
// collections are exclusive, so concurrent writers wait for each other.
func (ar *arangorepository) phenotypeTxCollections() driver.TransactionCollections {
	exclusive := []string{
		ar.anno.annot.Name(),
		ar.anno.term.Name(),
		ar.anno.annog.Name(),
	}
	read := []string{ar.onto.Cv.Name(), ar.onto.Term.Name()}

	return F.Pipe2(
		driver.TransactionCollections{},
		txExclusiveLens.Set(exclusive),
		txReadLens.Set(read),
	)
}

// beginPhenotypeTx starts the stream transaction with the caller context.
func (ar *arangorepository) beginPhenotypeTx(
	s phenotypeState,
) IOE.IOEither[error, driver.TransactionID] {
	ctx := phenotypeStateL.ctx.Get(s)
	cols := ar.phenotypeTxCollections()
	opts := F.Pipe1(
		driver.BeginTransactionOptions{},
		txLockTimeoutLens.Set(phenotypeTxLockTimeout),
	)
	dbh := ar.database.Handler()

	return F.Pipe1(
		IOE.TryCatchError(func() (driver.TransactionID, error) {
			return dbh.BeginTransaction(ctx, cols, &opts)
		}),
		IOE.MapLeft[driver.TransactionID](beginPhenotypeTxFault),
	)
}

// bindPhenotypeTxCtx attaches the transaction id to the caller context.
func bindPhenotypeTxCtx(s phenotypeState) context.Context {
	ctx := phenotypeStateL.ctx.Get(s)
	id := phenotypeStateL.txID.Get(s)

	return driver.WithTransactionID(ctx, id)
}

// readPhenotypeRow decodes the one row of a query result.
func readPhenotypeRow[T any](row *contextResult) IOE.IOEither[error, T] {
	return IOE.TryCatchError(func() (T, error) {
		var value T
		err := row.Read(&value)

		return value, err
	})
}

// writeAndCommitPhenotype rejects duplicates, selects the next rank, inserts
// the group, and commits. Any fault aborts the transaction while preserving
// the original error.
func (ar *arangorepository) writeAndCommitPhenotype(
	s phenotypeState,
) IOE.IOEither[error, *model.AnnoGroup] {
	abort := ar.abortPhenotypeTx(s)

	return F.Pipe7(
		s,
		IOE.Of[error, phenotypeState],
		IOE.ChainFirst(ar.rejectDuplicatePhenotype),
		IOE.Bind(phenotypeStateL.rank.Set, ar.nextPhenotypeRank),
		IOE.Bind(phenotypeStateL.group.Set, ar.insertPhenotypeGroup),
		IOE.ChainFirst(ar.commitPhenotypeTx),
		IOE.TapLeft[phenotypeState](F.Constant1[error](abort)),
		IOE.Map[error](phenotypeStateL.group.Get),
	)
}

// rejectDuplicatePhenotype fails with PhenotypeExistsError when the strain
// already has an active phenotype with the same term, PubMed ID, environment,
// and assay.
func (ar *arangorepository) rejectDuplicatePhenotype(
	s phenotypeState,
) IOE.IOEither[error, int] {
	txCtx := phenotypeStateL.txCtx.Get(s)
	params := phenotypeStateL.params.Get(s)
	exists := repository.NewPhenotypeExistsError(params)
	binds := map[string]any{
		"@anno_collection":     ar.anno.annot.Name(),
		"@anno_cv_collection":  ar.anno.term.Name(),
		"@cv_collection":       ar.onto.Cv.Name(),
		"entry_id":             phenotypeParamsL.EntryID.Get(params),
		"members":              phenotypeStateL.members.Get(s),
		"phenotype_ontology":   phenotypeOntology,
		"environment_ontology": environmentOntology,
		"assay_ontology":       assayOntology,
		"reference_tag":        tagPubmedID,
	}

	return F.Pipe3(
		IOE.TryCatchError(func() (*contextResult, error) {
			return ar.getRow(txCtx, phenotypeDuplicateQ, binds)
		}),
		IOE.Chain(readPhenotypeRow[int]),
		IOE.MapLeft[int](phenotypeDuplicateFault),
		IOE.ChainEitherK(E.FromPredicate(isNoPhenotypeDuplicate, F.Constant1[int](exists))),
	)
}

// nextPhenotypeRank reads the rank of the new phenotype.
func (ar *arangorepository) nextPhenotypeRank(
	s phenotypeState,
) IOE.IOEither[error, int64] {
	txCtx := phenotypeStateL.txCtx.Get(s)
	params := phenotypeStateL.params.Get(s)
	binds := map[string]any{
		"@anno_collection":    ar.anno.annot.Name(),
		"@anno_cv_collection": ar.anno.term.Name(),
		"@cv_collection":      ar.onto.Cv.Name(),
		"entry_id":            phenotypeParamsL.EntryID.Get(params),
		"members":             phenotypeStateL.members.Get(s),
		"rank_ontologies":     phenotypeRankOntologies,
	}

	return F.Pipe2(
		IOE.TryCatchError(func() (*contextResult, error) {
			return ar.getRow(txCtx, phenotypeRankQ, binds)
		}),
		IOE.Chain(readPhenotypeRow[int64]),
		IOE.MapLeft[int64](phenotypeRankFault),
	)
}

// insertPhenotypeGroup inserts the members, their term edges, and the group.
func (ar *arangorepository) insertPhenotypeGroup(
	s phenotypeState,
) IOE.IOEither[error, *model.AnnoGroup] {
	txCtx := phenotypeStateL.txCtx.Get(s)
	params := phenotypeStateL.params.Get(s)
	binds := map[string]any{
		"@anno_collection":       ar.anno.annot.Name(),
		"@anno_cv_collection":    ar.anno.term.Name(),
		"@anno_group_collection": ar.anno.annog.Name(),
		"entry_id":               phenotypeParamsL.EntryID.Get(params),
		"created_by":             phenotypeParamsL.CreatedBy.Get(params),
		"members":                phenotypeStateL.members.Get(s),
		"rank":                   phenotypeStateL.rank.Get(s),
	}

	return F.Pipe2(
		IOE.TryCatchError(func() (*contextResult, error) {
			return ar.getRow(txCtx, phenotypeInsertQ, binds)
		}),
		IOE.Chain(readPhenotypeRow[*model.AnnoGroup]),
		IOE.MapLeft[*model.AnnoGroup](phenotypeInsertFault),
	)
}

// commitPhenotypeTx commits the transaction without caller cancellation.
func (ar *arangorepository) commitPhenotypeTx(
	s phenotypeState,
) IOE.IOEither[error, struct{}] {
	ctx := phenotypeStateL.ctx.Get(s)
	base := context.WithoutCancel(ctx)
	id := phenotypeStateL.txID.Get(s)
	dbh := ar.database.Handler()

	return F.Pipe1(
		IOE.TryCatchError(func() (struct{}, error) {
			return struct{}{}, dbh.CommitTransaction(base, id, nil)
		}),
		IOE.MapLeft[struct{}](commitPhenotypeTxFault),
	)
}

// abortPhenotypeTx aborts the transaction without caller cancellation.
func (ar *arangorepository) abortPhenotypeTx(
	s phenotypeState,
) IOE.IOEither[error, struct{}] {
	ctx := phenotypeStateL.ctx.Get(s)
	base := context.WithoutCancel(ctx)
	id := phenotypeStateL.txID.Get(s)
	dbh := ar.database.Handler()

	return IOE.TryCatchError(func() (struct{}, error) {
		return struct{}{}, dbh.AbortTransaction(base, id, nil)
	})
}
