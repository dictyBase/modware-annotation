package service

import (
	"testing"

	"github.com/dictyBase/modware-annotation/internal/model"
	"github.com/stretchr/testify/require"
)

func TestGetAnnoAttributesTagID(t *testing.T) {
	t.Parallel()
	assert := require.New(t)
	assert.Equal(
		"TGLK_0000001",
		getAnnoAttributes(&model.AnnoDoc{TagID: "TGLK_0000001"}).GetTagId(),
	)
	assert.Empty(getAnnoAttributes(&model.AnnoDoc{}).GetTagId())
}
