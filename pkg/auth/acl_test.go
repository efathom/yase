package auth

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInjectTenantAndACLFilter(t *testing.T) {
	// Caller-supplied _acl is always stripped even when unauthenticated.
	f := map[string]string{"cat": "docs", ACLField: "*"}
	out := InjectTenantFilter(nil, f)
	assert.Equal(t, map[string]string{"cat": "docs"}, out)
	assert.Equal(t, "*", f[ACLField], "original map must not be mutated")

	// Non-admin user with UserID and Groups gets tenant + _acl principals.
	user := &AuthContext{
		TenantID: "acme",
		UserID:   "alice",
		Groups:   []string{"eng", "platform"},
		Roles:    []string{"reader"},
	}
	out = InjectTenantFilter(user, map[string]string{ACLField: "user:bob"})
	assert.Equal(t, "acme", out[TenantField])
	assert.Equal(t, "*,user:alice,role:reader,group:eng,group:platform", out[ACLField])

	// Admin user within tenant bypasses _acl restriction (still tenant-scoped).
	admin := &AuthContext{
		TenantID: "acme",
		UserID:   "root",
		Roles:    []string{"admin"},
	}
	out = InjectTenantFilter(admin, map[string]string{ACLField: "forged"})
	assert.Equal(t, "acme", out[TenantField])
	_, hasACL := out[ACLField]
	assert.False(t, hasACL)
}

func TestAPIKeyAndJWTGroupsExtraction(t *testing.T) {
	ctx := context.Background()

	ak := NewAPIKeyAuthenticator([]APIKeyEntry{
		{Key: "k1", TenantID: "t1", UserID: "alice", Groups: []string{"eng"}, Roles: []string{"reader"}},
	})
	ac, err := ak.Authenticate(ctx, "k1")
	require.NoError(t, err)
	assert.Equal(t, []string{"eng"}, ac.Groups)
	assert.Contains(t, ac.ACLPrincipals(), "group:eng")
	assert.Contains(t, ac.ACLPrincipals(), "user:alice")

	secret := "0123456789abcdef0123456789abcdef"
	ja := NewJWTAuthenticator(JWTConfig{Secret: secret})
	tok := buildTestJWT(t, secret, map[string]interface{}{
		"sub":       "bob",
		"tenant_id": "t1",
		"roles":     []string{"reader"},
		"groups":    []string{"sales", "emea"},
		"exp":       time.Now().Add(time.Hour).Unix(),
	})
	ac2, err := ja.Authenticate(ctx, tok)
	require.NoError(t, err)
	assert.Equal(t, []string{"sales", "emea"}, ac2.Groups)
	assert.Contains(t, ac2.ACLPrincipals(), "group:sales")
}
