package ingestion

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBufferPoolPowerOfTwoAndNonPo2Safety(t *testing.T) {
	assert.Nil(t, GetBuffer(0))
	assert.Nil(t, GetBuffer(-5))

	b := GetBuffer(100)
	require.NotNil(t, b)
	assert.GreaterOrEqual(t, cap(*b), 128)
	PutBuffer(b)

	// Putting a non-power-of-two capacity slice (e.g. cap=300) must NOT poison
	// the 512-byte pool bucket with an undersized buffer.
	odd := make([]byte, 300)
	PutBuffer(&odd)
	for i := 0; i < 16; i++ {
		got := GetBuffer(500)
		require.NotNil(t, got)
		assert.GreaterOrEqual(t, cap(*got), 512)
		PutBuffer(got)
	}
}
