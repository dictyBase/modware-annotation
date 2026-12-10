package nats

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/dictyBase/go-genproto/dictybaseapis/annotation"
	"github.com/stretchr/testify/require"
)

type stubBytePublisher struct {
	subject string
	data    []byte
	err     error
	calls   int
}

func (s *stubBytePublisher) Publish(subj string, data []byte) error {
	s.calls++
	s.subject = subj
	s.data = data

	return s.err
}

func TestPublishGroupJSONSuccess(t *testing.T) {
	t.Parallel()
	assert := require.New(t)
	pub := &stubBytePublisher{}
	grp := &annotation.TaggedAnnotationGroup{
		GroupId: "grp-1",
		Data: []*annotation.TaggedAnnotationGroup_Data{
			{
				Type: "annotation_group",
				Id:   "ann-1",
				Attributes: &annotation.TaggedAnnotationAttributes{
					EntryId:  "DBS0235507",
					Tag:      "decreased number of autophagosomes",
					TagId:    "DDPHENO_0001192",
					Ontology: "Dicty Phenotypes",
					Value:    "novalue",
					Rank:     2,
				},
			},
		},
	}

	err := publishGroupJSON(pub, "AnnotationService.CreatePhenotype", grp)
	assert.NoError(err)
	assert.Equal(1, pub.calls)
	assert.Equal("AnnotationService.CreatePhenotype", pub.subject)

	var decoded annotation.TaggedAnnotationGroup
	assert.NoError(json.Unmarshal(pub.data, &decoded))
	assert.Equal("grp-1", decoded.GroupId)
	assert.Len(decoded.Data, 1)
	assert.Equal("DBS0235507", decoded.Data[0].Attributes.EntryId)
	assert.Equal(int64(2), decoded.Data[0].Attributes.Rank)
}

func TestPublishGroupJSONTransportError(t *testing.T) {
	t.Parallel()
	assert := require.New(t)
	cause := errors.New("nats connection closed")
	pub := &stubBytePublisher{err: cause}
	grp := &annotation.TaggedAnnotationGroup{GroupId: "grp-1"}

	err := publishGroupJSON(pub, "AnnotationService.CreatePhenotype", grp)
	assert.Error(err)
	assert.ErrorIs(err, cause)
	assert.Contains(err.Error(), "error in publishing annotation group through nats")
	assert.Equal(1, pub.calls)
}
