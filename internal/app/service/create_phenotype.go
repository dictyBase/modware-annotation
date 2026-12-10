package service

import (
	"context"

	E "github.com/IBM/fp-go/v2/either"
	En "github.com/IBM/fp-go/v2/endomorphism"
	F "github.com/IBM/fp-go/v2/function"
	IOE "github.com/IBM/fp-go/v2/ioeither"
	O "github.com/IBM/fp-go/v2/option"
	R "github.com/IBM/fp-go/v2/record"
	S "github.com/IBM/fp-go/v2/string"
	"github.com/bufbuild/protovalidate-go"
	endoutils "github.com/dictyBase/fp-go-loom/endomorphism"
	ioeutils "github.com/dictyBase/fp-go-loom/ioeitherutils"
	MO "github.com/dictyBase/fp-go-loom/matchopt"
	"github.com/dictyBase/go-genproto/dictybaseapis/annotation"
	"github.com/dictyBase/modware-annotation/internal/message"
	"github.com/dictyBase/modware-annotation/internal/model"
	"github.com/dictyBase/modware-annotation/internal/repository"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

//go:generate go run github.com/IBM/fp-go/v2@v2.13.4 lens --dir . --filename gen_lens.go

const (
	// phenotypeCreateTopic is the topics key of the CreatePhenotype event.
	phenotypeCreateTopic = "phenotypeCreate"
	// defaultPhenotypeCreateSubject is used when Topics omits phenotypeCreate.
	defaultPhenotypeCreateSubject = "AnnotationService.CreatePhenotype"
)

// createPhenotypeState is the state of one CreatePhenotype handler run. The
// caller context, the request, the repository, and the publisher travel as
// data.
// fp-go:Lens
type createPhenotypeState struct {
	ctx       context.Context
	request   *annotation.NewPhenotype
	repo      repository.TaggedAnnotationRepository
	publisher message.Publisher
	subject   string
	params    repository.CreatePhenotypeParams
	group     *model.AnnoGroup
	response  *annotation.TaggedAnnotationGroup
}

var (
	createPhenotypeStateL  = MakecreatePhenotypeStateLenses()
	createPhenotypeParamsL = repository.MakeCreatePhenotypeParamsLenses()

	// checkCreatePhenotypeRequest runs the protovalidate rules of the
	// request. A nil request fails the rules.
	checkCreatePhenotypeRequest = E.FromError(validateCreatePhenotypeRequest)

	// createPhenotypeParamsFrom copies the request attributes into the
	// repository params.
	createPhenotypeParamsFrom = endoutils.BuildFrom(
		[]func(*annotation.NewPhenotypeAttributes) En.Endomorphism[repository.CreatePhenotypeParams]{
			F.Flow2((*annotation.NewPhenotypeAttributes).GetEntryId, createPhenotypeParamsL.EntryID.Set),
			F.Flow2((*annotation.NewPhenotypeAttributes).GetPhenotype, createPhenotypeParamsL.Phenotype.Set),
			F.Flow2((*annotation.NewPhenotypeAttributes).GetPubmedId, createPhenotypeParamsL.PubmedID.Set),
			F.Flow2((*annotation.NewPhenotypeAttributes).GetEnvironment, createPhenotypeParamsL.Environment.Set),
			F.Flow2((*annotation.NewPhenotypeAttributes).GetAssay, createPhenotypeParamsL.Assay.Set),
			F.Flow2((*annotation.NewPhenotypeAttributes).GetNote, createPhenotypeParamsL.Note.Set),
			F.Flow2((*annotation.NewPhenotypeAttributes).GetCreatedBy, createPhenotypeParamsL.CreatedBy.Set),
		},
	)

	// createPhenotypeCode maps a repository fault onto its gRPC code.
	createPhenotypeCode = MO.Match(
		codes.Internal,
		[]O.Kleisli[error, codes.Code]{
			MO.Const(repository.IsPhenotypeExists, codes.AlreadyExists),
			MO.Const(repository.IsAnnoTagNotFound, codes.NotFound),
			MO.Const(repository.IsAnnoTagAmbiguous, codes.InvalidArgument),
			MO.Const(isCanceledError, codes.Canceled),
			MO.Const(isDeadlineExceededError, codes.DeadlineExceeded),
		},
	)
)

// CreatePhenotype adds one phenotype to a strain as one annotation group.
// The repository selects the rank, and the handler publishes the group.
func (srv *AnnotationService) CreatePhenotype(
	ctx context.Context,
	r *annotation.NewPhenotype,
) (*annotation.TaggedAnnotationGroup, error) {
	subject := phenotypeSubject(srv.Topics)
	result := F.Pipe14(
		createPhenotypeState{},
		IOE.Of[error, createPhenotypeState],
		IOE.LetTo[error](createPhenotypeStateL.ctx.Set, ctx),
		IOE.LetTo[error](createPhenotypeStateL.request.Set, r),
		IOE.LetTo[error](createPhenotypeStateL.repo.Set, srv.repo),
		IOE.LetTo[error](createPhenotypeStateL.publisher.Set, srv.publisher),
		IOE.LetTo[error](createPhenotypeStateL.subject.Set, subject),
		IOE.ChainEitherK(checkCreatePhenotypeRequest),
		IOE.MapLeft[createPhenotypeState](invalidParamStatus),
		IOE.Let[error](createPhenotypeStateL.params.Set, toCreatePhenotypeParams),
		IOE.Bind(createPhenotypeStateL.group.Set, createPhenotypeGroup),
		IOE.Let[error](createPhenotypeStateL.response.Set, srv.toPhenotypeResponse),
		IOE.ChainFirst(publishPhenotypeGroup),
		IOE.Map[error](createPhenotypeStateL.response.Get),
		ioeutils.ToEither[error, *annotation.TaggedAnnotationGroup],
	)

	return E.UnwrapError(result)
}

// phenotypeSubject resolves the NATS subject from topics, falling back to
// defaultPhenotypeCreateSubject when the key is absent or empty.
func phenotypeSubject(topics map[string]string) string {
	return F.Pipe3(
		topics,
		R.Lookup[string](phenotypeCreateTopic),
		O.Chain(O.FromPredicate(S.IsNonEmpty)),
		O.GetOrElse(F.Constant(defaultPhenotypeCreateSubject)),
	)
}

// validateCreatePhenotypeRequest runs protovalidate on the request of s.
func validateCreatePhenotypeRequest(s createPhenotypeState) error {
	request := createPhenotypeStateL.request.Get(s)

	return protovalidate.Validate(request)
}

// toCreatePhenotypeParams builds the repository params from the validated
// request of s.
func toCreatePhenotypeParams(s createPhenotypeState) repository.CreatePhenotypeParams {
	return F.Pipe4(
		s,
		createPhenotypeStateL.request.Get,
		(*annotation.NewPhenotype).GetData,
		(*annotation.NewPhenotype_Data).GetAttributes,
		createPhenotypeParamsFrom,
	)
}

// createPhenotypeGroup calls the repository and stamps the gRPC status of a
// repository fault.
func createPhenotypeGroup(s createPhenotypeState) IOE.IOEither[error, *model.AnnoGroup] {
	repo := createPhenotypeStateL.repo.Get(s)
	ctx := createPhenotypeStateL.ctx.Get(s)
	params := createPhenotypeStateL.params.Get(s)
	effect := repo.CreatePhenotype(ctx, params)

	return F.Pipe1(
		effect,
		IOE.MapLeft[*model.AnnoGroup](createPhenotypeStatus),
	)
}

// toPhenotypeResponse projects the created model group onto its protobuf wire
// representation.
func (srv *AnnotationService) toPhenotypeResponse(
	s createPhenotypeState,
) *annotation.TaggedAnnotationGroup {
	grp := createPhenotypeStateL.group.Get(s)

	return srv.getGroup(grp)
}

// createPhenotypeStatus maps a repository fault onto its gRPC status.
func createPhenotypeStatus(err error) error {
	code := createPhenotypeCode(err)
	message := err.Error()

	return status.Error(code, message)
}

// publishPhenotypeGroup publishes the created group on the CreatePhenotype
// subject. The data is already committed, so a publish fault gives INTERNAL.
func publishPhenotypeGroup(s createPhenotypeState) IOE.IOEither[error, struct{}] {
	publisher := createPhenotypeStateL.publisher.Get(s)
	subject := createPhenotypeStateL.subject.Get(s)
	group := createPhenotypeStateL.response.Get(s)

	return F.Pipe1(
		IOE.TryCatchError(func() (struct{}, error) {
			return struct{}{}, publisher.PublishGroup(subject, group)
		}),
		IOE.MapLeft[struct{}](serverErrorStatus),
	)
}
