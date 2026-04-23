// Package gitlab wraps the subset of the GitLab REST API that roborev's
// CI poller uses. It mirrors the surface of internal/github but talks to
// GitLab via the glab CLI (glab api), which handles auth and hostname
// routing the same way gh does for GitHub. Tests can inject a Transport
// to bypass the glab dependency.
package gitlab

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strings"
	"time"
)

// Transport executes a single GitLab REST call. The path is relative to the
// GitLab API v4 root (e.g., "projects/group%2Fproject/merge_requests").
// Implementations are responsible for auth and hostname routing.
type Transport interface {
	Do(ctx context.Context, method, path string, body []byte) (statusCode int, respBody []byte, err error)
}

// Client is a thin wrapper around a Transport. All high-level methods
// (ListOpenMergeRequests, UpsertMRNote, etc.) live in sibling files.
type Client struct {
	transport Transport
	hostname  string
}

type ClientOption func(*clientOptions)

type clientOptions struct {
	transport Transport
	hostname  string
}

// WithTransport replaces the default glab-backed transport. Intended for
// tests that stand up an httptest server.
func WithTransport(t Transport) ClientOption {
	return func(o *clientOptions) { o.transport = t }
}

// WithHostname pins the GitLab hostname passed to glab via --hostname.
// Empty string means "use glab's default" (gitlab.com or git-configured host).
func WithHostname(host string) ClientOption {
	return func(o *clientOptions) { o.hostname = strings.TrimSpace(host) }
}

// NewClient creates a Client. The token argument is accepted for parity
// with the GitHub client and is not used when the default glab transport
// is active — glab manages auth itself. It is passed to custom transports
// for tests that want to assert on it.
func NewClient(token string, opts ...ClientOption) (*Client, error) {
	cfg := clientOptions{}
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.transport == nil {
		cfg.transport = newGlabTransport(strings.TrimSpace(token), cfg.hostname)
	}
	return &Client{transport: cfg.transport, hostname: cfg.hostname}, nil
}

// Hostname returns the resolved GitLab hostname (e.g., "gitlab.com" or
// a self-hosted instance).
func (c *Client) Hostname() string {
	if c.hostname != "" {
		return c.hostname
	}
	return DefaultGitLabHost()
}

// EnvironmentToken returns a GitLab token from GITLAB_TOKEN or
// GITLAB_PRIVATE_TOKEN, whichever is set first. Empty if neither.
func EnvironmentToken() string {
	for _, key := range []string{"GITLAB_TOKEN", "GITLAB_PRIVATE_TOKEN"} {
		token := strings.TrimSpace(os.Getenv(key))
		if token != "" {
			return token
		}
	}
	return ""
}

// ResolveAuthToken returns the first non-empty token from: the provided
// token, GITLAB_TOKEN/GITLAB_PRIVATE_TOKEN env vars, or
// `glab auth status --show-token`. When hostname is provided and is not
// "gitlab.com", the glab fallback uses --hostname to request the correct
// token for self-hosted instances.
func ResolveAuthToken(ctx context.Context, token string, hostname ...string) string {
	token = strings.TrimSpace(token)
	if token != "" {
		return token
	}
	if envTok := EnvironmentToken(); envTok != "" {
		return envTok
	}
	host := ""
	if len(hostname) > 0 {
		host = hostname[0]
	}
	tok, err := glabAuthTokenFn(ctx, host)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(tok)
}

// DefaultGitLabHost returns the GitLab hostname from GITLAB_HOST, or
// "gitlab.com" when unset.
func DefaultGitLabHost() string {
	host := strings.TrimSpace(os.Getenv("GITLAB_HOST"))
	if host == "" {
		return "gitlab.com"
	}
	if strings.Contains(host, "://") {
		if parsed, err := url.Parse(host); err == nil && parsed.Host != "" {
			return parsed.Host
		}
	}
	return strings.TrimSuffix(host, "/")
}

// GitLabAPIBaseURL normalizes an optional base URL to the v4 API root.
// Empty defaults to https://<DefaultGitLabHost()>/api/v4/.
func GitLabAPIBaseURL(rawBase string) (string, error) {
	rawBase = strings.TrimSpace(rawBase)
	if rawBase == "" {
		return "https://" + DefaultGitLabHost() + "/api/v4/", nil
	}
	parsed, err := url.Parse(rawBase)
	if err != nil {
		return "", fmt.Errorf("parse GitLab API base URL: %w", err)
	}
	if parsed.Scheme == "" || parsed.Host == "" {
		return "", fmt.Errorf("invalid GitLab API base URL %q", rawBase)
	}
	if !strings.Contains(parsed.Path, "/api/") {
		parsed.Path = strings.TrimSuffix(parsed.Path, "/") + "/api/v4/"
	} else if !strings.HasSuffix(parsed.Path, "/") {
		parsed.Path += "/"
	}
	return parsed.String(), nil
}

// GitLabWebBaseURL derives the web (clone) base URL from a raw base (or
// the default instance). Returns a URL ending in "/".
func GitLabWebBaseURL(rawBase string) (string, error) {
	api, err := GitLabAPIBaseURL(rawBase)
	if err != nil {
		return "", err
	}
	parsed, err := url.Parse(api)
	if err != nil {
		return "", fmt.Errorf("parse GitLab API base URL: %w", err)
	}
	parsed.Path = "/"
	parsed.RawPath = ""
	parsed.RawQuery = ""
	parsed.Fragment = ""
	return parsed.String(), nil
}

// HostnameFromAPIBaseURL extracts the hostname from a resolved API
// base URL. Falls back to DefaultGitLabHost when empty/unparseable.
func HostnameFromAPIBaseURL(apiBaseURL string) string {
	apiBaseURL = strings.TrimSpace(apiBaseURL)
	if apiBaseURL == "" {
		return DefaultGitLabHost()
	}
	parsed, err := url.Parse(apiBaseURL)
	if err != nil || parsed.Host == "" {
		return DefaultGitLabHost()
	}
	return parsed.Host
}

// projectPath URL-encodes a "group/project" (or deeper) identifier for
// use in API paths like "projects/:id/...". GitLab accepts the encoded
// full path in place of a numeric ID.
func projectPath(glRepo string) (string, error) {
	glRepo = strings.Trim(strings.TrimSpace(glRepo), "/")
	if glRepo == "" || !strings.Contains(glRepo, "/") {
		return "", fmt.Errorf("invalid GitLab project %q (expected group/project)", glRepo)
	}
	return url.PathEscape(glRepo), nil
}

// APIError is returned by the default transport when GitLab responds
// with a non-2xx status. Mirrors the pattern used by go-github for
// caller-side status checks.
type APIError struct {
	StatusCode int
	Path       string
	Body       []byte
}

func (e *APIError) Error() string {
	body := strings.TrimSpace(string(e.Body))
	if body == "" {
		return fmt.Sprintf("gitlab api: %s returned HTTP %d", e.Path, e.StatusCode)
	}
	return fmt.Sprintf("gitlab api: %s returned HTTP %d: %s", e.Path, e.StatusCode, truncate(body, 200))
}

// isGitLabStatus reports whether err is an APIError with a matching
// status code. Mirrors isGitHubStatus.
func isGitLabStatus(err error, statuses ...int) bool {
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		return false
	}
	return slices.Contains(statuses, apiErr.StatusCode)
}

// GitAuthEnv builds a GIT_CONFIG_* environment augmentation that
// attaches a GitLab token to https:// clone URLs via an Authorization
// header, the same way internal/github.GitAuthEnv works for GitHub.
// GitLab recognizes "oauth2:<token>" basic-auth over HTTPS.
func GitAuthEnv(baseEnv []string, token string) []string {
	return GitAuthEnvForBase(baseEnv, token, "")
}

// GitAuthEnvForBase is GitAuthEnv targeted at a specific instance base.
func GitAuthEnvForBase(baseEnv []string, token, rawBase string) []string {
	token = strings.TrimSpace(token)
	if token == "" {
		return baseEnv
	}
	webBase, err := GitLabWebBaseURL(rawBase)
	if err != nil {
		return baseEnv
	}
	header := "AUTHORIZATION: basic " + base64.StdEncoding.EncodeToString([]byte("oauth2:"+token))
	env, configs := splitGitConfigEnv(baseEnv)
	configs = append(configs, gitConfigEntry{
		key:   "http." + webBase + ".extraheader",
		value: header,
	})
	env = append(env, fmt.Sprintf("GIT_CONFIG_COUNT=%d", len(configs)))
	for i, c := range configs {
		env = append(env,
			fmt.Sprintf("GIT_CONFIG_KEY_%d=%s", i, c.key),
			fmt.Sprintf("GIT_CONFIG_VALUE_%d=%s", i, c.value),
		)
		if c.scope != "" {
			env = append(env, fmt.Sprintf("GIT_CONFIG_SCOPE_%d=%s", i, c.scope))
		}
	}
	return env
}

// CloneURL returns the HTTPS clone URL for a GitLab project on the
// default instance.
func CloneURL(glRepo string) (string, error) {
	return CloneURLForBase(glRepo, "")
}

// CloneURLForBase returns the HTTPS clone URL for a project on a
// specific instance (empty rawBase = default instance).
func CloneURLForBase(glRepo, rawBase string) (string, error) {
	glRepo = strings.Trim(strings.TrimSpace(glRepo), "/")
	if glRepo == "" || !strings.Contains(glRepo, "/") {
		return "", fmt.Errorf("invalid GitLab project %q", glRepo)
	}
	webBase, err := GitLabWebBaseURL(rawBase)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s%s.git", webBase, glRepo), nil
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "…"
}

// --- glab-backed transport ------------------------------------------------

// glabAuthTokenFn is overridable in tests.
var glabAuthTokenFn = func(ctx context.Context, hostname string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	args := []string{"auth", "status", "--show-token"}
	if hostname != "" && !strings.EqualFold(hostname, "gitlab.com") {
		args = append(args, "--hostname", hostname)
	}
	cmd := exec.CommandContext(ctx, "glab", args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", err
	}
	return parseGlabAuthStatus(out)
}

// parseGlabAuthStatus scans the human-readable output of
// `glab auth status --show-token` for the token line. Typical output:
//
//	gitlab.com
//	  ✓ Logged in to gitlab.com as alice
//	  ✓ Git operations for gitlab.com configured to use https
//	  ✓ Token: glpat-xxxxxxxx
//
// Returns an error when no "Token:" line is present.
func parseGlabAuthStatus(out []byte) (string, error) {
	for line := range strings.SplitSeq(string(out), "\n") {
		line = strings.TrimSpace(line)
		if _, after, ok := strings.Cut(line, "Token:"); ok {
			return strings.TrimSpace(after), nil
		}
	}
	return "", fmt.Errorf("no token reported by glab auth status")
}

type glabTransport struct {
	token    string
	hostname string
	glabPath string // override for tests
}

func newGlabTransport(token, hostname string) *glabTransport {
	return &glabTransport{token: token, hostname: hostname}
}

func (t *glabTransport) Do(ctx context.Context, method, path string, body []byte) (int, []byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	bin := t.glabPath
	if bin == "" {
		bin = "glab"
	}
	args := []string{"api", path, "-X", strings.ToUpper(method), "-i"}
	if t.hostname != "" && !strings.EqualFold(t.hostname, "gitlab.com") {
		args = append(args, "--hostname", t.hostname)
	}
	if len(body) > 0 {
		args = append(args, "--input", "-", "-H", "Content-Type: application/json")
	}
	cmd := exec.CommandContext(ctx, bin, args...)
	if len(body) > 0 {
		cmd.Stdin = bytes.NewReader(body)
	}
	if t.token != "" {
		cmd.Env = append(os.Environ(), "GITLAB_TOKEN="+t.token)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		// glab exits non-zero on >=400 but still writes headers + body to stdout
		// when -i is set. If stdout has a status line, parse it; otherwise
		// return the error wrapped with stderr.
		status, respBody, parseErr := parseGlabIncludeOutput(stdout.Bytes())
		if parseErr == nil && status > 0 {
			return status, respBody, &APIError{StatusCode: status, Path: path, Body: respBody}
		}
		return 0, nil, fmt.Errorf("glab api %s %s: %w: %s", method, path, err, strings.TrimSpace(stderr.String()))
	}
	status, respBody, err := parseGlabIncludeOutput(stdout.Bytes())
	if err != nil {
		return 0, nil, fmt.Errorf("parse glab output: %w", err)
	}
	if status >= 400 {
		return status, respBody, &APIError{StatusCode: status, Path: path, Body: respBody}
	}
	return status, respBody, nil
}

// parseGlabIncludeOutput parses the response produced by `glab api -i`,
// which prefixes the HTTP response body with the status line + headers.
func parseGlabIncludeOutput(out []byte) (int, []byte, error) {
	reader := bytes.NewReader(out)
	// Peek for "HTTP/" prefix; if not present, assume body-only 200.
	peek := make([]byte, 5)
	n, _ := reader.ReadAt(peek, 0)
	if n < 5 || !bytes.HasPrefix(peek, []byte("HTTP/")) {
		return http.StatusOK, bytes.TrimSpace(out), nil
	}
	// Find end of headers (double CRLF or double LF).
	sep := []byte("\r\n\r\n")
	idx := bytes.Index(out, sep)
	if idx < 0 {
		sep = []byte("\n\n")
		idx = bytes.Index(out, sep)
	}
	if idx < 0 {
		return 0, nil, fmt.Errorf("malformed glab response (no header terminator)")
	}
	headers := out[:idx]
	body := out[idx+len(sep):]

	// Parse status line (first line of headers).
	nl := bytes.IndexAny(headers, "\r\n")
	statusLine := headers
	if nl > 0 {
		statusLine = headers[:nl]
	}
	parts := bytes.SplitN(statusLine, []byte(" "), 3)
	if len(parts) < 2 {
		return 0, nil, fmt.Errorf("malformed status line %q", statusLine)
	}
	var code int
	if _, err := fmt.Sscanf(string(parts[1]), "%d", &code); err != nil {
		return 0, nil, fmt.Errorf("parse status code %q: %w", parts[1], err)
	}
	return code, body, nil
}

// request is an internal helper used by the operation files (repo_ops,
// comment, etc.) to make JSON GET/POST/PUT requests via the Transport.
// Non-nil body is JSON-encoded.
func (c *Client) request(ctx context.Context, method, path string, body, out any) (int, error) {
	var raw []byte
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, fmt.Errorf("encode request body: %w", err)
		}
		raw = b
	}
	status, respBody, err := c.transport.Do(ctx, method, path, raw)
	if err != nil {
		return status, err
	}
	if out != nil && len(bytes.TrimSpace(respBody)) > 0 {
		if decErr := json.Unmarshal(respBody, out); decErr != nil {
			return status, fmt.Errorf("decode %s response: %w", path, decErr)
		}
	}
	return status, nil
}

// gitConfigEntry/splitGitConfigEnv are intentionally duplicated from
// internal/github so the two packages stay independent.
type gitConfigEntry struct {
	key   string
	value string
	scope string
}

func splitGitConfigEnv(baseEnv []string) ([]string, []gitConfigEntry) {
	env := make([]string, 0, len(baseEnv))
	keys := map[int]string{}
	values := map[int]string{}
	scopes := map[int]string{}
	configCount := 0
	hasConfigCount := false
	for _, entry := range baseEnv {
		name, value, ok := strings.Cut(entry, "=")
		if !ok {
			env = append(env, entry)
			continue
		}
		switch {
		case name == "GIT_CONFIG_COUNT":
			if parsed, err := parseNonNegative(value); err == nil {
				configCount = parsed
				hasConfigCount = true
			}
		case strings.HasPrefix(name, "GIT_CONFIG_KEY_"):
			if idx, err := parseNonNegative(strings.TrimPrefix(name, "GIT_CONFIG_KEY_")); err == nil {
				keys[idx] = value
			}
		case strings.HasPrefix(name, "GIT_CONFIG_VALUE_"):
			if idx, err := parseNonNegative(strings.TrimPrefix(name, "GIT_CONFIG_VALUE_")); err == nil {
				values[idx] = value
			}
		case strings.HasPrefix(name, "GIT_CONFIG_SCOPE_"):
			if idx, err := parseNonNegative(strings.TrimPrefix(name, "GIT_CONFIG_SCOPE_")); err == nil {
				scopes[idx] = value
			}
		default:
			env = append(env, entry)
		}
	}
	if !hasConfigCount {
		return env, nil
	}
	configs := make([]gitConfigEntry, 0, configCount)
	for i := 0; i < configCount; i++ {
		key, ok := keys[i]
		if !ok {
			continue
		}
		configs = append(configs, gitConfigEntry{key: key, value: values[i], scope: scopes[i]})
	}
	return env, configs
}

func parseNonNegative(s string) (int, error) {
	var n int
	if _, err := fmt.Sscanf(s, "%d", &n); err != nil {
		return 0, err
	}
	if n < 0 {
		return 0, fmt.Errorf("negative")
	}
	return n, nil
}

// Convenience timestamp parser for GitLab's ISO 8601 strings.
func parseGitLabTime(s string) time.Time {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}
	}
	// GitLab returns RFC3339-compatible timestamps.
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02T15:04:05.000Z"} {
		if ts, err := time.Parse(layout, s); err == nil {
			return ts
		}
	}
	return time.Time{}
}
