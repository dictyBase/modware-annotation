package service

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/dictyBase/go-genproto/dictybaseapis/annotation"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const tagLookupServiceOntology = "tag_lookup"

// storedTagIDs maps each tag_lookup label to the stored form of its term id.
var storedTagIDs = map[string]string{
	"alpha": "TGLK_0000001",
	"beta":  "TGLK_0000002",
}

func tagLookupEntryAnno(
	entryID, tag string,
) *annotation.NewTaggedAnnotation {
	return &annotation.NewTaggedAnnotation{
		Data: &annotation.NewTaggedAnnotation_Data{
			Type: "annotations",
			Attributes: &annotation.NewTaggedAnnotationAttributes{
				Value:     "novalue",
				CreatedBy: "curator@example.org",
				Tag:       tag,
				Ontology:  tagLookupServiceOntology,
				EntryId:   entryID,
				Rank:      0,
			},
		},
	}
}

func tagLookupServiceAnno(tag string) *annotation.NewTaggedAnnotation {
	return tagLookupEntryAnno("DBS0000002", tag)
}

// groupTagIDs returns the term id of each annotation in a group.
func groupTagIDs(data []*annotation.TaggedAnnotationGroup_Data) []string {
	ids := make([]string, 0, len(data))
	for _, d := range data {
		ids = append(ids, d.Attributes.TagId)
	}

	return ids
}

// TestTagLookupByTermIDOverGRPC verifies term id lookup and the tag_id field
// of the tagged annotation RPCs on a real ArangoDB.
//
//nolint:tparallel // the subtests share one database fixture in order
func TestTagLookupByTermIDOverGRPC(t *testing.T) {
	t.Parallel()
	assert := require.New(t)
	client, repo := autocompleteEndToEndSetup(t)

	dir, err := os.Getwd()
	assert.NoError(err)
	reader, err := os.Open(filepath.Join(
		filepath.Dir(filepath.Dir(dir)),
		"repository",
		"testdata",
		"tag_lookup.json",
	))
	assert.NoError(err)
	defer func() { _ = reader.Close() }()
	_, err = repo.LoadOboJSON(reader)
	assert.NoError(err, "expect the tag_lookup ontology to load")

	ctx := context.Background()
	t.Run("lookup", func(t *testing.T) {
		assert := require.New(t)
		tag, err := client.GetAnnotationTag(ctx, &annotation.TagRequest{
			Name:     "TGLK:0000001",
			Ontology: tagLookupServiceOntology,
		})
		assert.NoError(err)
		assert.Equal("alpha", tag.Name)
		assert.Equal("TGLK_0000001", tag.Id)

		_, err = client.GetAnnotationTag(ctx, &annotation.TagRequest{
			Name:     "TGLK:9999999",
			Ontology: tagLookupServiceOntology,
		})
		assert.Equal(codes.NotFound, status.Code(err))

		_, err = client.GetAnnotationTag(ctx, &annotation.TagRequest{
			Name:     "shared synonym",
			Ontology: tagLookupServiceOntology,
		})
		assert.Equal(codes.InvalidArgument, status.Code(err))

		created, err := client.CreateAnnotation(
			ctx,
			tagLookupServiceAnno("TGLK:0000001"),
		)
		assert.NoError(err, "expect create with a term id to succeed")
		assert.Equal("alpha", created.Data.Attributes.Tag)
		assert.Equal("TGLK_0000001", created.Data.Attributes.TagId)
		assert.Equal(tagLookupServiceOntology, created.Data.Attributes.Ontology)

		_, err = client.CreateAnnotation(ctx, tagLookupServiceAnno("alpha"))
		assert.Error(err, "expect duplicate error with the label of the same term")

		_, err = client.CreateAnnotation(
			ctx,
			tagLookupServiceAnno("shared synonym"),
		)
		assert.Equal(codes.InvalidArgument, status.Code(err))
	})
	t.Run("tag_id_across_rpcs", func(t *testing.T) {
		testTagIDAcrossRPCs(t, ctx, client)
	})
}

// testTagIDAcrossRPCs checks tag_id on every tagged annotation RPC except
// AddToAnnotationGroup, which fails for one id (issue #520).
func testTagIDAcrossRPCs(
	t *testing.T,
	ctx context.Context,
	client annotation.TaggedAnnotationServiceClient,
) {
	t.Helper()
	assert := require.New(t)
	const entry = "DBS0000003"
	bothIDs := []string{"TGLK_0000001", "TGLK_0000002"}

	alpha, err := client.CreateAnnotation(
		ctx,
		tagLookupEntryAnno(entry, "TGLK_0000001"),
	)
	assert.NoError(err)
	assert.Equal("alpha", alpha.Data.Attributes.Tag)
	assert.Equal("TGLK_0000001", alpha.Data.Attributes.TagId)

	got, err := client.GetAnnotation(
		ctx,
		&annotation.AnnotationId{Id: alpha.Data.Id},
	)
	assert.NoError(err)
	assert.Equal("TGLK_0000001", got.Data.Attributes.TagId)

	byEntry, err := client.GetEntryAnnotation(
		ctx,
		&annotation.EntryAnnotationRequest{
			Tag:      "alpha",
			EntryId:  entry,
			Ontology: tagLookupServiceOntology,
		},
	)
	assert.NoError(err)
	assert.Equal("TGLK_0000001", byEntry.Data.Attributes.TagId)

	updated, err := client.UpdateAnnotation(
		ctx,
		&annotation.TaggedAnnotationUpdate{
			Data: &annotation.TaggedAnnotationUpdate_Data{
				Type: "annotations",
				Id:   alpha.Data.Id,
				Attributes: &annotation.TaggedAnnotationUpdateAttributes{
					Value:         "changed",
					EditableValue: "changed",
					CreatedBy:     "curator@example.org",
				},
			},
		},
	)
	assert.NoError(err)
	assert.Equal("TGLK_0000001", updated.Data.Attributes.TagId)

	beta, err := client.CreateAnnotation(ctx, tagLookupEntryAnno(entry, "beta"))
	assert.NoError(err)
	assert.Equal("TGLK_0000002", beta.Data.Attributes.TagId)

	list, err := client.ListAnnotations(ctx, &annotation.ListParameters{
		Limit:  10,
		Filter: "entry_id==" + entry,
	})
	assert.NoError(err)
	assert.Len(list.Data, 2)
	for _, item := range list.Data {
		want, ok := storedTagIDs[item.Attributes.Tag]
		assert.Truef(ok, "unexpected tag %s", item.Attributes.Tag)
		assert.Equal(want, item.Attributes.TagId)
	}

	group, err := client.CreateAnnotationGroup(
		ctx,
		&annotation.AnnotationIdList{
			Ids: []string{updated.Data.Id, beta.Data.Id},
		},
	)
	assert.NoError(err)
	assert.Len(group.Data, 2)
	assert.ElementsMatch(bothIDs, groupTagIDs(group.Data))

	gotGroup, err := client.GetAnnotationGroup(
		ctx,
		&annotation.GroupEntryId{GroupId: group.GroupId},
	)
	assert.NoError(err)
	assert.Len(gotGroup.Data, 2)
	assert.ElementsMatch(bothIDs, groupTagIDs(gotGroup.Data))

	groups, err := client.ListAnnotationGroups(
		ctx,
		&annotation.ListGroupParameters{
			Limit:  10,
			Filter: "entry_id==" + entry,
		},
	)
	assert.NoError(err)
	assert.Len(groups.Data, 1)
	assert.Len(groups.Data[0].Group.Data, 2)
	assert.ElementsMatch(bothIDs, groupTagIDs(groups.Data[0].Group.Data))
}
