package connector

import (
	"context"
	"net/http"
	"sync"
	"time"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"
)

// oauth2Authenticator handles OAuth2 token management with auto-refresh.
// Supports both client credentials (server-to-server) and authorization code
// (user-delegated with refresh token) flows.
type oauth2Authenticator struct {
	oauthCfg   *oauth2.Config
	ccCfg      *clientcredentials.Config
	httpClient *http.Client
	mu         sync.Mutex
	token      *oauth2.Token
}

func newOAuth2Authenticator(cfg *AuthConfig) (*oauth2Authenticator, error) {
	a := &oauth2Authenticator{
		httpClient: &http.Client{Timeout: 15 * time.Second},
	}

	if cfg.RefreshToken != "" {
		a.oauthCfg = &oauth2.Config{
			ClientID:     cfg.ClientID,
			ClientSecret: cfg.ClientSecret,
			Endpoint: oauth2.Endpoint{
				TokenURL: cfg.TokenURL,
				AuthURL:  cfg.AuthURL,
			},
			Scopes: cfg.Scopes,
		}
		a.token = &oauth2.Token{RefreshToken: cfg.RefreshToken}
	} else {
		a.ccCfg = &clientcredentials.Config{
			ClientID:     cfg.ClientID,
			ClientSecret: cfg.ClientSecret,
			TokenURL:     cfg.TokenURL,
			Scopes:       cfg.Scopes,
		}
	}

	// Pre-fetch initial token with bounded timeout.
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := a.Refresh(ctx); err != nil {
		return nil, err
	}
	return a, nil
}

func (a *oauth2Authenticator) fetchFreshToken(ctx context.Context, refreshToken string) (*oauth2.Token, error) {
	reqCtx := context.WithValue(ctx, oauth2.HTTPClient, a.httpClient)
	if a.oauthCfg != nil {
		// Construct a fresh TokenSource with an expired token carrying the
		// refresh token so ReuseTokenSource always performs an exchange.
		ts := a.oauthCfg.TokenSource(reqCtx, &oauth2.Token{RefreshToken: refreshToken})
		return ts.Token()
	}
	return a.ccCfg.Token(reqCtx)
}

func (a *oauth2Authenticator) Apply(req *http.Request) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.token == nil || !a.token.Valid() {
		ctx, cancel := context.WithTimeout(req.Context(), 15*time.Second)
		defer cancel()
		var rt string
		if a.token != nil {
			rt = a.token.RefreshToken
		}
		token, err := a.fetchFreshToken(ctx, rt)
		if err != nil {
			return err
		}
		a.token = token
	}
	a.token.SetAuthHeader(req)
	return nil
}

// Refresh forces a new token exchange (e.g., after HTTP 401 on a revoked token).
func (a *oauth2Authenticator) Refresh(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	var rt string
	if a.token != nil {
		rt = a.token.RefreshToken
	}
	token, err := a.fetchFreshToken(ctx, rt)
	if err != nil {
		return err
	}
	a.token = token
	return nil
}
