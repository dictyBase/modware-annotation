package arangodb

import (
	"context"
	"testing"
	"time"

	"github.com/dictyBase/go-genproto/dictybaseapis/annotation"
	"github.com/dictyBase/modware-annotation/internal/model"
	"github.com/dictyBase/modware-annotation/internal/repository"
	"github.com/stretchr/testify/require"
)

// storedTagIDs maps each tag_lookup label to the stored form of its term id.
var storedTagIDs = map[string]string{
	"alpha": "TGLK_0000001",
	"beta":  "TGLK_0000002",
}

// assertTagIDs checks that docs is not empty and that every annotation
// carries the stored term id of its tag.
func assertTagIDs(assert *require.Assertions, docs []*model.AnnoDoc) {
	assert.NotEmpty(docs, "expect annotations")
	for _, doc := range docs {
		want, ok := storedTagIDs[doc.Tag]
		assert.Truef(ok, "unexpected tag %s", doc.Tag)
		assert.Equalf(want, doc.TagID, "term id of tag %s", doc.Tag)
	}
}

func TestTagIDOnRepositoryWrites(t *testing.T) {
	t.Parallel()
	assert, anrepo := setUpTagLookup(t)
	defer tearDown(anrepo)
	arepo, ok := anrepo.(*arangorepository)
	assert.True(ok, "expect the arangodb repository implementation")

	var rank0 *model.AnnoDoc
	for rank, form := range []string{
		"TGLK:0000001", "TGLK_0000001", "alpha", "alpha alias",
	} {
		m, err := anrepo.AddAnnotation(newTagLookupAnno(form, int64(rank)))
		assert.NoErrorf(err, "create with tag form %s", form)
		assert.Equal("alpha", m.Tag)
		assert.Equalf("TGLK_0000001", m.TagID, "tag form %s", form)
		if rank == 0 {
			rank0 = m
		}
	}

	edited, err := anrepo.EditAnnotation(&annotation.TaggedAnnotationUpdate{
		Data: &annotation.TaggedAnnotationUpdate_Data{
			Id: rank0.Key,
			Attributes: &annotation.TaggedAnnotationUpdateAttributes{
				Value:         "changed",
				EditableValue: "changed",
				CreatedBy:     "curator@example.org",
			},
		},
	})
	assert.NoError(err)
	assert.Equal("alpha", edited.Tag)
	assert.Equal("TGLK_0000001", edited.TagID)

	for _, key := range []string{rank0.Key, edited.Key} {
		var raw map[string]any
		_, err := arepo.anno.annot.ReadDocument(context.Background(), key, &raw)
		assert.NoError(err)
		assert.Equal(tagLookupEntry, raw["entry_id"])
		assert.NotContains(raw, "tag_id", "expect no stored term id")
	}
}

func TestTagIDOnRepositoryReads(t *testing.T) {
	t.Parallel()
	assert, anrepo := setUpTagLookup(t)
	defer tearDown(anrepo)
	ctx := context.Background()

	a1, err := anrepo.AddAnnotation(newTagLookupAnno("alpha", 0))
	assert.NoError(err)
	a2, err := anrepo.AddAnnotation(newTagLookupAnno("beta", 1))
	assert.NoError(err)

	byID, err := anrepo.GetAnnotationByID(a1.Key)
	assert.NoError(err)
	assert.Equal("TGLK_0000001", byID.TagID)

	byEntry, err := anrepo.GetAnnotationByEntry(&annotation.EntryAnnotationRequest{
		Tag:      "alpha",
		EntryId:  tagLookupEntry,
		Ontology: tagLookupOntology,
	})
	assert.NoError(err)
	assert.Equal("TGLK_0000001", byEntry.TagID)

	future := time.Now().Add(time.Hour).UnixMilli()
	for _, filter := range []string{
		"entry_id==" + tagLookupEntry, // FirstFilter
		"tag==beta",                   // SecondFilter
		"entry_id==" + tagLookupEntry + ";tag==beta", // BothFilters
	} {
		for _, cursor := range []int64{0, future} {
			docs, err := anrepo.ListAnnotations(
				ctx,
				&repository.ListAnnotationsParams{
					Cursor: cursor,
					Limit:  10,
					Filter: filter,
				},
			)
			assert.NoErrorf(err, "filter %s cursor %d", filter, cursor)
			assertTagIDs(assert, docs)
		}
	}

	grp, err := anrepo.AddAnnotationGroup(a1.Key, a2.Key)
	assert.NoError(err)
	assertTagIDs(assert, grp.AnnoDocs)
	got, err := anrepo.GetAnnotationGroup(grp.GroupID)
	assert.NoError(err)
	assertTagIDs(assert, got.AnnoDocs)

	for _, fstr := range []string{
		"",
		"FILTER ann.entry_id == '" + tagLookupEntry + "'",
	} {
		for _, cursor := range []int64{0, future} {
			groups, err := anrepo.ListAnnotationGroup(ctx, cursor, 10, fstr)
			assert.NoErrorf(err, "filter %q cursor %d", fstr, cursor)
			assert.NotEmpty(groups)
			for _, g := range groups {
				assertTagIDs(assert, g.AnnoDocs)
			}
		}
	}
}
