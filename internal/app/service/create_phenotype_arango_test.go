package service

import (
	"context"
	"testing"

	"github.com/dictyBase/go-genproto/dictybaseapis/annotation"
	"github.com/dictyBase/modware-annotation/internal/repository"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// addCreatePhenotypeTerm adds one cv document and one active cvterm document.
func addCreatePhenotypeTerm(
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

func TestCreatePhenotypeEndToEnd(t *testing.T) {
	t.Parallel()
	assert := require.New(t)
	client, repo := fullSearchEndToEndSetup(t)
	addCreatePhenotypeTerm(t, repo, "Dicty Environment", "DDENVIR_0000016", "on non-nutrient agar")
	addCreatePhenotypeTerm(
		t, repo, "Dictyostelium Assay", "DDASSAY_0000047",
		"high throughput bright field microscopy",
	)
	ctx := context.Background()

	tag, err := client.GetAnnotationTag(ctx, &annotation.TagRequest{
		Name:     "decreased number of autophagosomes",
		Ontology: "Dicty Phenotypes",
	})
	assert.NoError(err)
	assert.Equal("DDPHENO_0001192", tag.Id)
	assert.False(tag.IsObsolete)

	req := validNewPhenotype()
	req.Data.Attributes.Phenotype = tag.Id
	grp, err := client.CreatePhenotype(ctx, req)
	assert.NoError(err)
	assert.NotEmpty(grp.GroupId)
	assert.Len(grp.Data, 5)
	rank := grp.Data[0].Attributes.Rank
	for _, item := range grp.Data {
		assert.Equal(rank, item.Attributes.Rank)
	}

	stored, err := client.GetAnnotationGroup(ctx, &annotation.GroupEntryId{GroupId: grp.GroupId})
	assert.NoError(err)
	assert.Len(stored.Data, 5)

	_, err = client.CreatePhenotype(ctx, req)
	assert.Equal(codes.AlreadyExists, status.Code(err), "%v", err)
	assert.Contains(status.Convert(err).Message(), "DDENVIR_0000016")
	assert.Contains(status.Convert(err).Message(), "DDASSAY_0000047")

	diffNoteReq := validNewPhenotype()
	diffNoteReq.Data.Attributes.Phenotype = tag.Id
	diffNoteReq.Data.Attributes.Note = "different note only"
	_, err = client.CreatePhenotype(ctx, diffNoteReq)
	assert.Equal(codes.AlreadyExists, status.Code(err), "%v", err)

	noEnvReq := validNewPhenotype()
	noEnvReq.Data.Attributes.Phenotype = tag.Id
	noEnvReq.Data.Attributes.Environment = ""
	noEnvGrp, err := client.CreatePhenotype(ctx, noEnvReq)
	assert.NoError(err)
	assert.Equal(rank+1, noEnvGrp.Data[0].Attributes.Rank)

	req.Data.Attributes.PubmedId = "20097741"
	next, err := client.CreatePhenotype(ctx, req)
	assert.NoError(err)
	assert.Equal(rank+2, next.Data[0].Attributes.Rank)
}
