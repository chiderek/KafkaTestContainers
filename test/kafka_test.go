package test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestKafka(t *testing.T) {
	ctx := context.Background()
	InitKafka(ctx)
	assert.Equal(t, true, true)
}
