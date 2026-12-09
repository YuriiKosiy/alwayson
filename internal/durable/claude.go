// Claude with no API key. The leader signs an identity token with its own key,
// which Anthropic knows by its public half (Workload Identity Federation), and
// trades it for a short-lived access token. A spot holds nothing: the leader
// puts the access token where the spot's egress gateway reads it, and the
// gateway adds it to the spot's calls.
package durable

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/anthropics/anthropic-sdk-go/option"
	"google.golang.org/adk/v2/model"
	"google.golang.org/adk/v2/model/anthropicmodel"
)

const (
	anthropicAPI      = "https://api.anthropic.com"
	anthropicIdentity = "alwayson:leader"
	// renewBefore is how long before it expires an access token is replaced.
	renewBefore = 4 * time.Minute
)

// claudeAuth is how the leader gets access tokens.
type claudeAuth struct {
	key                              *ecdsa.PrivateKey
	kid                              string
	issuer, rule, org, account, work string
	tokenURL                         string

	mu      sync.Mutex
	token   string
	expires time.Time
}

func newClaudeAuth(o Options) (*claudeAuth, error) {
	raw, err := os.ReadFile(o.AnthropicKeyFile)
	if err != nil {
		return nil, fmt.Errorf("--anthropic-identity-key: %w", err)
	}
	block, _ := pem.Decode(raw)
	if block == nil {
		return nil, errors.New("--anthropic-identity-key: not a PEM file")
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("--anthropic-identity-key: %w", err)
	}
	key, ok := parsed.(*ecdsa.PrivateKey)
	if !ok || key.Curve.Params().BitSize != 256 {
		return nil, errors.New("--anthropic-identity-key: want a P-256 key")
	}
	pub, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(pub)
	return &claudeAuth{
		key: key, kid: b64(sum[:12]), issuer: o.AnthropicIssuer, rule: o.AnthropicRule, org: o.AnthropicOrg,
		account: o.AnthropicAccount, work: o.AnthropicWorkspace, tokenURL: anthropicAPI + "/v1/oauth/token",
	}, nil
}

func b64(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

// identity is a fresh signed token: Anthropic refuses one it has seen.
func (a *claudeAuth) identity(now time.Time) (string, error) {
	nonce := make([]byte, 16)
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	head, err := json.Marshal(map[string]string{"alg": "ES256", "typ": "JWT", "kid": a.kid})
	if err != nil {
		return "", err
	}
	claims, err := json.Marshal(map[string]any{
		"iss": a.issuer, "sub": anthropicIdentity, "aud": anthropicAPI,
		"iat": now.Unix(), "exp": now.Add(10 * time.Minute).Unix(), "jti": b64(nonce),
	})
	if err != nil {
		return "", err
	}
	signing := b64(head) + "." + b64(claims)
	digest := sha256.Sum256([]byte(signing))
	r, s, err := ecdsa.Sign(rand.Reader, a.key, digest[:])
	if err != nil {
		return "", err
	}
	sig := make([]byte, 64)
	r.FillBytes(sig[:32])
	s.FillBytes(sig[32:])
	return signing + "." + b64(sig), nil
}

// access returns an access token with some life left in it.
func (a *claudeAuth) access(ctx context.Context) (string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.token != "" && time.Until(a.expires) > renewBefore {
		return a.token, nil
	}
	jwt, err := a.identity(time.Now())
	if err != nil {
		return "", err
	}
	body := map[string]string{
		"grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer", "assertion": jwt,
		"federation_rule_id": a.rule, "organization_id": a.org,
	}
	if a.account != "" {
		body["service_account_id"] = a.account
	}
	if a.work != "" {
		body["workspace_id"] = a.work
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.tokenURL, bytes.NewReader(raw))
	if err != nil {
		return "", err
	}
	req.Header.Set("content-type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", err
	}
	var out struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
	}
	if resp.StatusCode != http.StatusOK || json.Unmarshal(data, &out) != nil || out.AccessToken == "" {
		return "", fmt.Errorf("anthropic token exchange: %d %s", resp.StatusCode, truncate(string(data), 300))
	}
	a.token, a.expires = out.AccessToken, time.Now().Add(time.Duration(out.ExpiresIn)*time.Second)
	return a.token, nil
}

// publish keeps the current access token where the egress gateway reads it, until
// ctx ends. write stores it.
func (a *claudeAuth) publish(ctx context.Context, write func(context.Context, string) error, warn func(error)) {
	last := ""
	for {
		token, err := a.access(ctx)
		if err == nil && token != last {
			if err = write(ctx, token); err == nil {
				last = token
			}
		}
		if err != nil && ctx.Err() == nil {
			warn(err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(30 * time.Second):
		}
	}
}

// bearer puts the leader's current access token on each request.
type bearer struct{ a *claudeAuth }

func (b bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	token, err := b.a.access(r.Context())
	if err != nil {
		return nil, err
	}
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+token)
	return http.DefaultTransport.RoundTrip(r)
}

func isClaude(name string) bool { return strings.HasPrefix(name, "claude-") }

// claudeModel builds a Claude model. auth is nil in a spot: it sends a
// placeholder, which its egress gateway replaces with the leader's token.
func claudeModel(ctx context.Context, name string, auth *claudeAuth) (model.LLM, error) {
	cfg := anthropicmodel.ClientConfig{
		Backend:   anthropicmodel.BackendAnthropic,
		AuthToken: "replaced-by-egress",
		// The tool descriptions are the bulk of every call and do not change.
		PromptCache: &anthropicmodel.PromptCacheConfig{},
		// ADK records every model call with its tokens already; the SDK's own
		// span would count each one twice.
		RequestOptions: []option.RequestOption{option.WithoutOpenTelemetry()},
	}
	if auth != nil {
		cfg.HTTPClient = &http.Client{Transport: bearer{auth}, Timeout: 3 * time.Minute}
	}
	return anthropicmodel.NewModel(ctx, name, cfg)
}
