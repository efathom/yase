package auth

import (
	"strings"

	"github.com/efathom/yase/pkg/index"
)

// TenantField is the reserved document metadata field carrying the owning
// tenant. Re-exported from pkg/index so callers on the policy side do not need
// to import the index package directly.
const TenantField = index.TenantField

// ACLField is the reserved document metadata field carrying document-level ACL
// principals.
const ACLField = index.ACLField

// InjectTenantFilter enforces tenant isolation and document-level ACL filters
// on search metadata filters. Caller-supplied _acl filters are always stripped
// so clients cannot forge ACL overrides. Non-admin callers carrying a UserID
// or Groups are automatically restricted to documents whose _acl contains "*"
// or one of their principals.
func InjectTenantFilter(ac *AuthContext, filters map[string]string) map[string]string {
	needsTenant := ac != nil && ac.TenantID != ""
	needsACL := ac != nil && !ac.HasRole("admin") && (ac.UserID != "" || len(ac.Groups) > 0)
	_, hasCallerACL := filters[ACLField]

	if !needsTenant && !needsACL && !hasCallerACL {
		return filters
	}

	out := make(map[string]string, len(filters)+2)
	for k, v := range filters {
		if k == ACLField {
			continue // never trust caller-supplied _acl filter
		}
		out[k] = v
	}
	if needsTenant {
		// Force tenant filter — cannot be overridden by the request.
		out[TenantField] = ac.TenantID
	}
	if needsACL {
		out[ACLField] = strings.Join(ac.ACLPrincipals(), ",")
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// InjectTenantMetadata adds the tenant ID to document metadata during ingestion.
// Ensures every document is tagged with its owning tenant.
//
// This is the write-side counterpart to InjectTenantFilter: without it nothing
// carries a tenant, and every tenant-scoped search matches zero documents while
// every unscoped read matches all of them.
func InjectTenantMetadata(ac *AuthContext, metadata map[string]string) map[string]string {
	if ac == nil || ac.TenantID == "" {
		return metadata
	}

	out := make(map[string]string, len(metadata)+1)
	for k, v := range metadata {
		out[k] = v
	}
	out[TenantField] = ac.TenantID
	return out
}
