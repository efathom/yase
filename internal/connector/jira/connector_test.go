package jira

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestFormatJiraJQLTime(t *testing.T) {
	assert.Equal(t, "2026-03-28 12:00", formatJiraJQLTime("2026-03-28T12:00:00.000+0000"))
	assert.Equal(t, "2026-03-28 12:00", formatJiraJQLTime("2026-03-28T12:00:00Z"))
	assert.Equal(t, "2026-03-28 12:00", formatJiraJQLTime("2026-03-28 12:00"))
}

func TestValidJiraProjectKey(t *testing.T) {
	assert.True(t, validJiraProjectKey("ENG"))
	assert.True(t, validJiraProjectKey("PLAT_2"))
	assert.False(t, validJiraProjectKey(""))
	assert.False(t, validJiraProjectKey(`ENG) OR (1=1`))
	assert.False(t, validJiraProjectKey(`"ENG"`))
}
