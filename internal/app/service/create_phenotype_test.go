package service

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	IOE "github.com/IBM/fp-go/v2/ioeither"
	"github.com/dictyBase/aphgrpc"
	"github.com/dictyBase/go-genproto/dictybaseapis/annotation"
	"github.com/dictyBase/modware-annotation/internal/model"
	"github.com/dictyBase/modware-annotation/internal/repository"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// createPhenotypeCtxKey marks the caller context in the handler tests.
type createPhenotypeCtxKey struct{}

// stubCreatePhenotypeRepo records the CreatePhenotype call it received and
// returns a canned result.
type stubCreatePhenotypeRepo struct {
	repository.TaggedAnnotationRepository
	params repository.CreatePhenotypeParams
	gotCtx context.Context
	group  *model.AnnoGroup
	err    error
	calls  int
}

// CreatePhenotype implements the repository method under test.
func (s *stubCreatePhenotypeRepo) CreatePhenotype(
	ctx context.Context,
	params repository.CreatePhenotypeParams,
) IOE.IOEither[error, *model.AnnoGroup] {
	s.calls++
	s.gotCtx = ctx
	s.params = params
	if s.err != nil {
		return IOE.Left[*model.AnnoGroup](s.err)
	}

	return IOE.Of[error](s.group)
}

// recordingPublisher records the group events it receives and returns err.
type recordingPublisher struct {
	MockTaggedMessage
	subject string
	group   *annotation.TaggedAnnotationGroup
	err     error
	calls   int
}

// PublishGroup implements the message.Publisher method under test.
func (rp *recordingPublisher) PublishGroup(
	subject string,
	grp *annotation.TaggedAnnotationGroup,
) error {
	rp.calls++
	rp.subject = subject
	rp.group = grp

	return rp.err
}

// newCreatePhenotypeTestService builds a service with a recording publisher.
func newCreatePhenotypeTestService(
	t *testing.T,
	repo repository.TaggedAnnotationRepository,
	pub *recordingPublisher,
) *AnnotationService {
	t.Helper()
	svc, err := NewAnnotationService(&Params{
		Repository: repo,
		Publisher:  pub,
		Options: []aphgrpc.Option{
			aphgrpc.TopicsOption(map[string]string{
				"phenotypeCreate": "phenotype_create_test",
			}),
		},
		Group: "annotation_group_test",
	})
	require.NoError(t, err)

	return svc
}

// validNewPhenotype builds a request with all fields.
func validNewPhenotype() *annotation.NewPhenotype {
	return &annotation.NewPhenotype{
		Data: &annotation.NewPhenotype_Data{
			Type: "phenotype",
			Attributes: &annotation.NewPhenotypeAttributes{
				EntryId:     "DBS0235507",
				Phenotype:   "DDPHENO_0001192",
				PubmedId:    "17659086",
				Environment: "DDENVIR_0000016",
				Assay:       "DDASSAY_0000047",
				Note:        "slow",
				CreatedBy:   "curator@dictybase.org",
			},
		},
	}
}

// newPhenotypeWith changes one attribute of a valid request.
func newPhenotypeWith(
	change func(*annotation.NewPhenotypeAttributes),
) *annotation.NewPhenotype {
	req := validNewPhenotype()
	change(req.Data.Attributes)

	return req
}

func TestCreatePhenotypeMapsRequest(t *testing.T) {
	t.Parallel()
	assert := require.New(t)
	now := time.Now()
	repo := &stubCreatePhenotypeRepo{
		group: &model.AnnoGroup{
			GroupID:   "g1",
			CreatedAt: now,
			UpdatedAt: now,
			AnnoDocs: []*model.AnnoDoc{
				{Value: "novalue", Rank: 4, Tag: "decreased number of autophagosomes"},
				{Value: "17659086", Rank: 4, Tag: "pubmed id"},
			},
		},
	}
	pub := &recordingPublisher{}
	svc := newCreatePhenotypeTestService(t, repo, pub)
	ctx := context.WithValue(context.Background(), createPhenotypeCtxKey{}, "marker")

	grp, err := svc.CreatePhenotype(ctx, validNewPhenotype())
	assert.NoError(err)
	assert.Equal(1, repo.calls)
	assert.Equal(ctx, repo.gotCtx)
	pl := repository.MakeCreatePhenotypeParamsLenses()
	assert.Equal("DBS0235507", pl.EntryID.Get(repo.params))
	assert.Equal("DDPHENO_0001192", pl.Phenotype.Get(repo.params))
	assert.Equal("17659086", pl.PubmedID.Get(repo.params))
	assert.Equal("DDENVIR_0000016", pl.Environment.Get(repo.params))
	assert.Equal("DDASSAY_0000047", pl.Assay.Get(repo.params))
	assert.Equal("slow", pl.Note.Get(repo.params))
	assert.Equal("curator@dictybase.org", pl.CreatedBy.Get(repo.params))
	assert.Equal("g1", grp.GroupId)
	assert.Len(grp.Data, 2)
	for _, item := range grp.Data {
		assert.Equal("annotation_group_test", item.Type)
		assert.Equal(int64(4), item.Attributes.Rank)
	}
	assert.Equal(1, pub.calls)
	assert.Equal("phenotype_create_test", pub.subject)
	assert.Same(grp, pub.group)
}

func TestCreatePhenotypeDefaultSubject(t *testing.T) {
	t.Parallel()
	assert := require.New(t)
	repo := &stubCreatePhenotypeRepo{group: &model.AnnoGroup{GroupID: "g1"}}
	pub := &recordingPublisher{}
	svc, err := NewAnnotationService(&Params{
		Repository: repo,
		Publisher:  pub,
		Options: []aphgrpc.Option{
			aphgrpc.TopicsOption(map[string]string{
				"annotationCreate": "AnnotationService.Create",
			}),
		},
		Group: "annotation_group_test",
	})
	assert.NoError(err)

	_, err = svc.CreatePhenotype(context.Background(), validNewPhenotype())
	assert.NoError(err)
	assert.Equal("AnnotationService.CreatePhenotype", pub.subject)
}

func TestCreatePhenotypePublishFailure(t *testing.T) {
	t.Parallel()
	assert := require.New(t)
	repo := &stubCreatePhenotypeRepo{group: &model.AnnoGroup{GroupID: "g1"}}
	pub := &recordingPublisher{err: errors.New("nats down")}
	svc := newCreatePhenotypeTestService(t, repo, pub)
	grp, err := svc.CreatePhenotype(context.Background(), validNewPhenotype())
	assert.Nil(grp)
	assert.Equal(codes.Internal, status.Code(err), "%v", err)
	assert.Equal("nats down", status.Convert(err).Message())
	assert.Equal(1, repo.calls)
	assert.Equal(1, pub.calls)
}

func TestCreatePhenotypeRejectsInvalidRequest(t *testing.T) {
	t.Parallel()
	cases := map[string]*annotation.NewPhenotype{
		"nil request":        nil,
		"empty request":      {},
		"missing attributes": {Data: &annotation.NewPhenotype_Data{}},
		"label as phenotype": newPhenotypeWith(func(a *annotation.NewPhenotypeAttributes) {
			a.Phenotype = "aberrant slug migration"
		}),
		"phenotype as environment": newPhenotypeWith(func(a *annotation.NewPhenotypeAttributes) {
			a.Environment = "DDPHENO_0000029"
		}),
		"internal reference": newPhenotypeWith(func(a *annotation.NewPhenotypeAttributes) {
			a.PubmedId = "PUB11485"
		}),
		"gene entry": newPhenotypeWith(func(a *annotation.NewPhenotypeAttributes) {
			a.EntryId = "DDB_G0285418"
		}),
		"bad email": newPhenotypeWith(func(a *annotation.NewPhenotypeAttributes) {
			a.CreatedBy = "curator"
		}),
	}
	for name, req := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert := require.New(t)
			repo := &stubCreatePhenotypeRepo{}
			pub := &recordingPublisher{}
			svc := newCreatePhenotypeTestService(t, repo, pub)
			grp, err := svc.CreatePhenotype(context.Background(), req)
			assert.Nil(grp)
			assert.Equal(codes.InvalidArgument, status.Code(err), "%v", err)
			assert.Equal(0, repo.calls)
			assert.Equal(0, pub.calls)
		})
	}
}

func TestCreatePhenotypeMapsRepositoryErrors(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		err  error
		code codes.Code
	}{
		"exists": {
			repository.NewPhenotypeExistsError(repository.CreatePhenotypeParams{
				EntryID:     "DBS0235507",
				Phenotype:   "DDPHENO_0001192",
				PubmedID:    "17659086",
				Environment: "DDENVIR_0000016",
				Assay:       "DDASSAY_0000047",
			}),
			codes.AlreadyExists,
		},
		"unknown term": {
			repository.NewAnnoTagNotFoundError("DDPHENO_9999999", "Dicty Phenotypes"),
			codes.NotFound,
		},
		"ambiguous term": {
			repository.NewAnnoTagAmbiguousError("DDPHENO_0001192", "Dicty Phenotypes"),
			codes.InvalidArgument,
		},
		"canceled":          {fmt.Errorf("x: %w", context.Canceled), codes.Canceled},
		"deadline exceeded": {context.DeadlineExceeded, codes.DeadlineExceeded},
		"other":             {errors.New("boom"), codes.Internal},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert := require.New(t)
			repo := &stubCreatePhenotypeRepo{err: tc.err}
			pub := &recordingPublisher{}
			svc := newCreatePhenotypeTestService(t, repo, pub)
			_, err := svc.CreatePhenotype(context.Background(), validNewPhenotype())
			assert.Equal(tc.code, status.Code(err), "%v", err)
			assert.Equal(tc.err.Error(), status.Convert(err).Message())
			assert.Equal(0, pub.calls)
		})
	}
}
