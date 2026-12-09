package gemini

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"time"

	"google.golang.org/genai"
)

// Auth modes accepted by --gemini-auth.
const (
	AuthAuto   = "auto"
	AuthAPIKey = "apikey"
	AuthADC    = "adc"
)

// Config holds Gemini client settings. API keys come only from GEMINI_API_KEY
// and must never be written to logs.
type Config struct {
	// Auth is auto, apikey, or adc. Empty means auto.
	Auth string
	// APIKey for the Developer API. Empty means read GEMINI_API_KEY.
	APIKey string
	// Project for ADC/Vertex. Empty means $GOOGLE_CLOUD_PROJECT, then gcloud's current project.
	Project string
	// Location for ADC/Vertex. Empty means global.
	Location string
	// Model IDs. Defaults match the flags in internal/config.
	DecisionModel string
	FastModel     string
	LiveModel     string
	// Timeout applied to each request context. Zero means 30s.
	Timeout time.Duration
	// HTTPClient and BaseURL override the genai transport. Tests use these
	// to point at an httptest server. They are not flags.
	HTTPClient *http.Client
	BaseURL    string
}

// Resolved is a genai client config plus the auth mode that was selected.
type Resolved struct {
	Auth     string
	Project  string
	Location string
	Config   *genai.ClientConfig
}

// APIKeyFromEnv returns GEMINI_API_KEY, or the content of the file named by
// GEMINI_API_KEY_FILE, or empty.
func APIKeyFromEnv() string {
	if k := strings.TrimSpace(os.Getenv("GEMINI_API_KEY")); k != "" {
		return k
	}
	if f := os.Getenv("GEMINI_API_KEY_FILE"); f != "" {
		if b, err := os.ReadFile(f); err == nil {
			return strings.TrimSpace(string(b))
		}
	}
	return ""
}

// lookupGcloudProject is replaced in tests.
var lookupGcloudProject = defaultLookupGcloudProject

func defaultLookupGcloudProject() string {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "gcloud", "config", "get-value", "project")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return ""
	}
	s := strings.TrimSpace(stdout.String())
	if s == "" || s == "(unset)" {
		return ""
	}
	return s
}

func (c Config) withDefaults() Config {
	if c.Auth == "" {
		c.Auth = AuthAuto
	}
	if c.DecisionModel == "" {
		c.DecisionModel = "gemini-decision-1"
	}
	if c.FastModel == "" {
		c.FastModel = "gemini-3.5-flash-lite"
	}
	if c.LiveModel == "" {
		c.LiveModel = "gemini-3.8-live"
	}
	if c.Timeout <= 0 {
		c.Timeout = 30 * time.Second
	}
	if c.Location == "" {
		c.Location = "global"
	}
	if c.APIKey == "" {
		c.APIKey = APIKeyFromEnv()
	}
	return c
}

func resolveProject(cfg Config) string {
	if p := strings.TrimSpace(cfg.Project); p != "" {
		return p
	}
	if p := strings.TrimSpace(os.Getenv("GOOGLE_CLOUD_PROJECT")); p != "" {
		return p
	}
	return strings.TrimSpace(lookupGcloudProject())
}

func resolveAuth(cfg Config) (string, error) {
	mode := strings.ToLower(strings.TrimSpace(cfg.Auth))
	switch mode {
	case "", AuthAuto:
		if strings.TrimSpace(cfg.APIKey) != "" {
			return AuthAPIKey, nil
		}
		return AuthADC, nil
	case AuthAPIKey, AuthADC:
		return mode, nil
	default:
		return "", fmt.Errorf("unknown gemini auth %q (want auto, apikey, or adc)", cfg.Auth)
	}
}

// Resolve selects an auth mode and builds a genai.ClientConfig without
// opening a model request. Live and Decisions require API version v1beta
// on the Gemini Developer API, so that version is always set.
func Resolve(cfg Config) (Resolved, error) {
	cfg = cfg.withDefaults()
	auth, err := resolveAuth(cfg)
	if err != nil {
		return Resolved{}, err
	}
	out := &genai.ClientConfig{
		HTTPOptions: genai.HTTPOptions{APIVersion: "v1beta"},
	}
	res := Resolved{Auth: auth, Config: out}
	switch auth {
	case AuthAPIKey:
		if cfg.APIKey == "" {
			return Resolved{}, fmt.Errorf("gemini auth apikey requires GEMINI_API_KEY")
		}
		out.Backend = genai.BackendGeminiAPI
		out.APIKey = cfg.APIKey
	case AuthADC:
		project := resolveProject(cfg)
		if project == "" {
			return Resolved{}, fmt.Errorf("gemini auth adc requires --gemini-project, GOOGLE_CLOUD_PROJECT, or a current gcloud project")
		}
		out.Backend = genai.BackendVertexAI
		out.Project = project
		out.Location = cfg.Location
		res.Project = project
		res.Location = cfg.Location
	default:
		return Resolved{}, fmt.Errorf("unknown gemini auth %q", auth)
	}
	if cfg.HTTPClient != nil {
		out.HTTPClient = cfg.HTTPClient
	}
	if strings.TrimSpace(cfg.BaseURL) != "" {
		out.HTTPOptions.BaseURL = strings.TrimSpace(cfg.BaseURL)
	}
	return res, nil
}
