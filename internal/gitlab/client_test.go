package gitlab

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// httpTransport forwards client calls to an httptest server. It lets us
// exercise the full request-path → parse-response loop without spawning
// the real glab binary.
type httpTransport struct {
	baseURL  string
	wantAuth string
	t        *testing.T
}

func (h *httpTransport) Do(ctx context.Context, method, path string, body []byte) (int, []byte, error) {
	h.t.Helper()
	fullURL := strings.TrimRight(h.baseURL, "/") + "/" + strings.TrimLeft(path, "/")
	var reader io.Reader
	if len(body) > 0 {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, fullURL, reader)
	require.NoError(h.t, err)
	if len(body) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	if h.wantAuth != "" {
		req.Header.Set("PRIVATE-TOKEN", h.wantAuth)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, err
	}
	if resp.StatusCode >= 400 {
		return resp.StatusCode, respBody, &APIError{StatusCode: resp.StatusCode, Path: path, Body: respBody}
	}
	return resp.StatusCode, respBody, nil
}

func newTestClient(t *testing.T, server *httptest.Server) *Client {
	t.Helper()
	client, err := NewClient("", WithTransport(&httpTransport{baseURL: server.URL, t: t}))
	require.NoError(t, err)
	return client
}

func TestDefaultGitLabHost_EnvOverride(t *testing.T) {
	t.Setenv("GITLAB_HOST", "gitlab.example.com")
	assert.Equal(t, "gitlab.example.com", DefaultGitLabHost())
}

func TestGitLabAPIBaseURL_DefaultAndCustom(t *testing.T) {
	t.Setenv("GITLAB_HOST", "")
	u, err := GitLabAPIBaseURL("")
	require.NoError(t, err)
	assert.Equal(t, "https://gitlab.com/api/v4/", u)

	u, err = GitLabAPIBaseURL("https://gl.example.com")
	require.NoError(t, err)
	assert.Equal(t, "https://gl.example.com/api/v4/", u)
}

func TestCloneURL(t *testing.T) {
	t.Setenv("GITLAB_HOST", "")
	got, err := CloneURL("group/project")
	require.NoError(t, err)
	assert.Equal(t, "https://gitlab.com/group/project.git", got)

	got, err = CloneURL("group/subgroup/project")
	require.NoError(t, err)
	assert.Equal(t, "https://gitlab.com/group/subgroup/project.git", got)

	_, err = CloneURL("invalid")
	assert.Error(t, err)
}

func TestGitAuthEnv_AppendsHeaderConfig(t *testing.T) {
	t.Setenv("GITLAB_HOST", "")
	env := GitAuthEnv([]string{"FOO=bar"}, "glpat-secret")
	joined := strings.Join(env, "\n")
	assert.Contains(t, joined, "GIT_CONFIG_KEY_0=http.https://gitlab.com/.extraheader")
	assert.Contains(t, joined, "GIT_CONFIG_VALUE_0=AUTHORIZATION: basic ")
	// Empty token is a no-op.
	assert.Equal(t, []string{"FOO=bar"}, GitAuthEnv([]string{"FOO=bar"}, ""))
}

func TestResolveAuthToken_PreferenceOrder(t *testing.T) {
	t.Setenv("GITLAB_TOKEN", "")
	t.Setenv("GITLAB_PRIVATE_TOKEN", "")

	orig := glabAuthTokenFn
	t.Cleanup(func() { glabAuthTokenFn = orig })
	glabAuthTokenFn = func(ctx context.Context, hostname string) (string, error) {
		return "from-glab-cli", nil
	}

	// Explicit token wins.
	assert.Equal(t, "provided", ResolveAuthToken(context.Background(), "provided"))

	// Env var beats CLI.
	t.Setenv("GITLAB_TOKEN", "from-env")
	assert.Equal(t, "from-env", ResolveAuthToken(context.Background(), ""))

	// CLI fallback when nothing else set.
	t.Setenv("GITLAB_TOKEN", "")
	assert.Equal(t, "from-glab-cli", ResolveAuthToken(context.Background(), ""))
}

func TestProjectPath_Encoding(t *testing.T) {
	got, err := projectPath("group/sub group/project")
	require.NoError(t, err)
	// url.PathEscape encodes spaces as %20; both "/" and spaces must be percent-encoded for the API path slot.
	decoded, decErr := url.PathUnescape(got)
	require.NoError(t, decErr)
	assert.Equal(t, "group/sub group/project", decoded)
	// And the encoded string must itself contain no literal slashes (they belong to the path encoding).
	assert.NotContains(t, got, "/")

	_, err = projectPath("no-slash")
	assert.Error(t, err)
}

// --- API behavior ---------------------------------------------------------

type mrAPIServer struct {
	t               *testing.T
	notesByMR       map[int][]noteJSON
	discussionsByMR map[int][]discussionJSON
	members         []memberJSON

	listNotesStatus int
	createStatus    int
	patchStatus     int

	createdBodies []string
	patchedBodies []string

	openMergeRequests []mrJSON
	mrState           map[int]string
	commitStatusCalls []commitStatusBody
}

func newMRAPIServer(t *testing.T) *mrAPIServer {
	return &mrAPIServer{
		t:               t,
		notesByMR:       make(map[int][]noteJSON),
		discussionsByMR: make(map[int][]discussionJSON),
		mrState:         make(map[int]string),
	}
}

func (s *mrAPIServer) handler(w http.ResponseWriter, r *http.Request) {
	s.t.Helper()
	w.Header().Set("Content-Type", "application/json")
	p := r.URL.Path
	// Path uses the URL-escaped project path "group%2Fproject" even after
	// httptest decodes the raw URI. r.URL.Path returns the decoded form,
	// so we match against the decoded project prefix.
	const proj = "/projects/group/project"
	switch {
	case r.Method == http.MethodGet && strings.HasSuffix(p, "/merge_requests") && strings.HasPrefix(p, proj) && !strings.Contains(p, "/merge_requests/"):
		_ = json.NewEncoder(w).Encode(s.openMergeRequests)
	case r.Method == http.MethodGet && strings.HasPrefix(p, proj+"/merge_requests/") && strings.HasSuffix(p, "/notes"):
		mrIID := extractMRIID(p)
		if s.listNotesStatus != 0 {
			w.WriteHeader(s.listNotesStatus)
			_, _ = w.Write([]byte(`{"message":"failed"}`))
			return
		}
		_ = json.NewEncoder(w).Encode(s.notesByMR[mrIID])
	case r.Method == http.MethodPost && strings.HasPrefix(p, proj+"/merge_requests/") && strings.HasSuffix(p, "/notes"):
		var payload noteBody
		_ = json.NewDecoder(r.Body).Decode(&payload)
		s.createdBodies = append(s.createdBodies, payload.Body)
		status := s.createStatus
		if status == 0 {
			status = http.StatusCreated
		}
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(noteJSON{ID: 999, Body: payload.Body})
	case r.Method == http.MethodPut && strings.Contains(p, "/notes/"):
		var payload noteBody
		_ = json.NewDecoder(r.Body).Decode(&payload)
		s.patchedBodies = append(s.patchedBodies, payload.Body)
		status := s.patchStatus
		if status == 0 {
			status = http.StatusOK
		}
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(noteJSON{ID: 42, Body: payload.Body})
	case r.Method == http.MethodGet && strings.HasPrefix(p, proj+"/merge_requests/") && strings.HasSuffix(p, "/discussions"):
		mrIID := extractMRIID(p)
		_ = json.NewEncoder(w).Encode(s.discussionsByMR[mrIID])
	case r.Method == http.MethodGet && strings.HasPrefix(p, proj+"/merge_requests/"):
		mrIID := extractMRIID(p)
		state := s.mrState[mrIID]
		if state == "" {
			state = "opened"
		}
		_ = json.NewEncoder(w).Encode(mrJSON{IID: mrIID, State: state})
	case r.Method == http.MethodPost && strings.HasPrefix(p, proj+"/statuses/"):
		var body commitStatusBody
		_ = json.NewDecoder(r.Body).Decode(&body)
		s.commitStatusCalls = append(s.commitStatusCalls, body)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{}`))
	case r.Method == http.MethodGet && p == proj+"/members/all":
		_ = json.NewEncoder(w).Encode(s.members)
	default:
		http.NotFound(w, r)
	}
}

func extractMRIID(path string) int {
	// ".../merge_requests/<iid>[/...]"
	_, after, ok := strings.Cut(path, "/merge_requests/")
	if !ok {
		return 0
	}
	rest := after
	if slash := strings.Index(rest, "/"); slash >= 0 {
		rest = rest[:slash]
	}
	n := 0
	for _, r := range rest {
		if r < '0' || r > '9' {
			return 0
		}
		n = n*10 + int(r-'0')
	}
	return n
}

func TestListOpenMergeRequests(t *testing.T) {
	api := newMRAPIServer(t)
	api.openMergeRequests = []mrJSON{
		{IID: 7, State: "opened", Title: "feat", SourceBranch: "feature", TargetBranch: "main", SHA: "abc"},
	}
	api.openMergeRequests[0].Author.Username = "alice"
	srv := httptest.NewServer(http.HandlerFunc(api.handler))
	defer srv.Close()

	client := newTestClient(t, srv)
	mrs, err := client.ListOpenMergeRequests(context.Background(), "group/project", 0)
	require.NoError(t, err)
	require.Len(t, mrs, 1)
	assert.Equal(t, 7, mrs[0].Number)
	assert.Equal(t, "abc", mrs[0].HeadRefOID)
	assert.Equal(t, "feature", mrs[0].HeadRefName)
	assert.Equal(t, "main", mrs[0].BaseRefName)
	assert.Equal(t, "alice", mrs[0].AuthorLogin)
}

func TestIsMergeRequestOpen(t *testing.T) {
	api := newMRAPIServer(t)
	api.mrState[1] = "opened"
	api.mrState[2] = "merged"
	srv := httptest.NewServer(http.HandlerFunc(api.handler))
	defer srv.Close()

	client := newTestClient(t, srv)
	open, err := client.IsMergeRequestOpen(context.Background(), "group/project", 1)
	require.NoError(t, err)
	assert.True(t, open)

	open, err = client.IsMergeRequestOpen(context.Background(), "group/project", 2)
	require.NoError(t, err)
	assert.False(t, open)
}

func TestTranslateCommitState(t *testing.T) {
	cases := map[string]string{
		"error":     "failed",
		"failure":   "failed",
		"failed":    "failed",
		"pending":   "running",
		"running":   "running",
		"success":   "success",
		"canceled":  "canceled",
		"cancelled": "canceled",
		"skipped":   "skipped",
		"bogus":     "failed",
		"":          "failed",
	}
	for input, want := range cases {
		assert.Equal(t, want, translateCommitState(input), "translateCommitState(%q)", input)
	}
}

func TestSetCommitStatus_TranslatesState(t *testing.T) {
	api := newMRAPIServer(t)
	srv := httptest.NewServer(http.HandlerFunc(api.handler))
	defer srv.Close()

	client := newTestClient(t, srv)
	require.NoError(t, client.SetCommitStatus(context.Background(), "group/project", "deadbeef", "failure", "boom"))
	require.NoError(t, client.SetCommitStatus(context.Background(), "group/project", "deadbeef", "pending", ""))
	require.NoError(t, client.SetCommitStatus(context.Background(), "group/project", "deadbeef", "success", ""))
	require.Len(t, api.commitStatusCalls, 3)
	assert.Equal(t, "failed", api.commitStatusCalls[0].State)
	assert.Equal(t, "boom", api.commitStatusCalls[0].Description)
	assert.Equal(t, "roborev", api.commitStatusCalls[0].Context)
	assert.Equal(t, "running", api.commitStatusCalls[1].State)
	assert.Equal(t, "success", api.commitStatusCalls[2].State)
}

func TestFindExistingNote_FindsLatestMarkedNote(t *testing.T) {
	api := newMRAPIServer(t)
	api.notesByMR[3] = []noteJSON{
		{ID: 10, Body: "unrelated"},
		{ID: 20, Body: NoteMarker + "\nold"},
		{ID: 30, Body: NoteMarker + "\nnew"},
	}
	srv := httptest.NewServer(http.HandlerFunc(api.handler))
	defer srv.Close()

	client := newTestClient(t, srv)
	id, err := client.FindExistingNote(context.Background(), "group/project", 3)
	require.NoError(t, err)
	assert.Equal(t, int64(30), id)
}

func TestFindExistingNote_NoMatch(t *testing.T) {
	api := newMRAPIServer(t)
	srv := httptest.NewServer(http.HandlerFunc(api.handler))
	defer srv.Close()

	client := newTestClient(t, srv)
	id, err := client.FindExistingNote(context.Background(), "group/project", 3)
	require.NoError(t, err)
	assert.Zero(t, id)
}

func TestUpsertMRNote_CreateWhenAbsent(t *testing.T) {
	api := newMRAPIServer(t)
	srv := httptest.NewServer(http.HandlerFunc(api.handler))
	defer srv.Close()

	client := newTestClient(t, srv)
	require.NoError(t, client.UpsertMRNote(context.Background(), "group/project", 3, "hello"))
	require.Len(t, api.createdBodies, 1)
	assert.Empty(t, api.patchedBodies)
	assert.True(t, strings.HasPrefix(api.createdBodies[0], NoteMarker+"\n"))
}

func TestUpsertMRNote_UpdateWhenPresent(t *testing.T) {
	api := newMRAPIServer(t)
	api.notesByMR[3] = []noteJSON{{ID: 42, Body: NoteMarker + "\nold"}}
	srv := httptest.NewServer(http.HandlerFunc(api.handler))
	defer srv.Close()

	client := newTestClient(t, srv)
	require.NoError(t, client.UpsertMRNote(context.Background(), "group/project", 3, "new body"))
	require.Len(t, api.patchedBodies, 1)
	assert.Empty(t, api.createdBodies)
}

func TestUpsertMRNote_Patch403FallsBackToCreate(t *testing.T) {
	api := newMRAPIServer(t)
	api.notesByMR[3] = []noteJSON{{ID: 42, Body: NoteMarker + "\nold"}}
	api.patchStatus = http.StatusForbidden
	srv := httptest.NewServer(http.HandlerFunc(api.handler))
	defer srv.Close()

	client := newTestClient(t, srv)
	require.NoError(t, client.UpsertMRNote(context.Background(), "group/project", 3, "new body"))
	require.Len(t, api.patchedBodies, 1)
	require.Len(t, api.createdBodies, 1)
}

func TestUpsertMRNote_Patch500ReturnsError(t *testing.T) {
	api := newMRAPIServer(t)
	api.notesByMR[3] = []noteJSON{{ID: 42, Body: NoteMarker + "\nold"}}
	api.patchStatus = http.StatusInternalServerError
	srv := httptest.NewServer(http.HandlerFunc(api.handler))
	defer srv.Close()

	client := newTestClient(t, srv)
	err := client.UpsertMRNote(context.Background(), "group/project", 3, "new body")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "patch MR note")
}

func TestListMRDiscussionComments_FiltersAndSorts(t *testing.T) {
	api := newMRAPIServer(t)
	disc := discussionJSON{ID: "d1"}
	disc.Notes = append(disc.Notes, struct {
		ID     int64  `json:"id"`
		Body   string `json:"body"`
		System bool   `json:"system"`
		Author struct {
			Username string `json:"username"`
			Type     string `json:"state"`
			Bot      bool   `json:"bot"`
		} `json:"author"`
		CreatedAt string `json:"created_at"`
		Position  *struct {
			NewPath string `json:"new_path"`
			OldPath string `json:"old_path"`
			NewLine int    `json:"new_line"`
			OldLine int    `json:"old_line"`
		} `json:"position"`
	}{
		ID: 1, Body: "human note", CreatedAt: "2026-03-24T14:00:00Z",
		Author: struct {
			Username string `json:"username"`
			Type     string `json:"state"`
			Bot      bool   `json:"bot"`
		}{Username: "alice"},
	})
	disc.Notes = append(disc.Notes, struct {
		ID     int64  `json:"id"`
		Body   string `json:"body"`
		System bool   `json:"system"`
		Author struct {
			Username string `json:"username"`
			Type     string `json:"state"`
			Bot      bool   `json:"bot"`
		} `json:"author"`
		CreatedAt string `json:"created_at"`
		Position  *struct {
			NewPath string `json:"new_path"`
			OldPath string `json:"old_path"`
			NewLine int    `json:"new_line"`
			OldLine int    `json:"old_line"`
		} `json:"position"`
	}{
		ID: 2, Body: "auto-generated", System: true, CreatedAt: "2026-03-24T14:00:00Z",
	})
	disc.Notes = append(disc.Notes, struct {
		ID     int64  `json:"id"`
		Body   string `json:"body"`
		System bool   `json:"system"`
		Author struct {
			Username string `json:"username"`
			Type     string `json:"state"`
			Bot      bool   `json:"bot"`
		} `json:"author"`
		CreatedAt string `json:"created_at"`
		Position  *struct {
			NewPath string `json:"new_path"`
			OldPath string `json:"old_path"`
			NewLine int    `json:"new_line"`
			OldLine int    `json:"old_line"`
		} `json:"position"`
	}{
		ID: 3, Body: "inline note", CreatedAt: "2026-03-24T15:00:00Z",
		Author: struct {
			Username string `json:"username"`
			Type     string `json:"state"`
			Bot      bool   `json:"bot"`
		}{Username: "bob"},
		Position: &struct {
			NewPath string `json:"new_path"`
			OldPath string `json:"old_path"`
			NewLine int    `json:"new_line"`
			OldLine int    `json:"old_line"`
		}{NewPath: "path.go", NewLine: 99},
	})
	disc.Notes = append(disc.Notes, struct {
		ID     int64  `json:"id"`
		Body   string `json:"body"`
		System bool   `json:"system"`
		Author struct {
			Username string `json:"username"`
			Type     string `json:"state"`
			Bot      bool   `json:"bot"`
		} `json:"author"`
		CreatedAt string `json:"created_at"`
		Position  *struct {
			NewPath string `json:"new_path"`
			OldPath string `json:"old_path"`
			NewLine int    `json:"new_line"`
			OldLine int    `json:"old_line"`
		} `json:"position"`
	}{
		ID: 4, Body: NoteMarker + "\nroborev note", CreatedAt: "2026-03-24T14:30:00Z",
		Author: struct {
			Username string `json:"username"`
			Type     string `json:"state"`
			Bot      bool   `json:"bot"`
		}{Username: "roborev"},
	})
	api.discussionsByMR[5] = []discussionJSON{disc}
	srv := httptest.NewServer(http.HandlerFunc(api.handler))
	defer srv.Close()

	client := newTestClient(t, srv)
	comments, err := client.ListMRDiscussionComments(context.Background(), "group/project", 5)
	require.NoError(t, err)
	require.Len(t, comments, 2)
	assert.Equal(t, "alice", comments[0].Author)
	assert.Equal(t, MRDiscussionSourceNote, comments[0].Source)
	assert.Equal(t, "bob", comments[1].Author)
	assert.Equal(t, MRDiscussionSourceInline, comments[1].Source)
	assert.Equal(t, "path.go", comments[1].Path)
	assert.Equal(t, 99, comments[1].Line)
}

func TestListTrustedProjectMembers_FiltersByAccessLevel(t *testing.T) {
	api := newMRAPIServer(t)
	api.members = []memberJSON{
		{Username: "alice", AccessLevel: 50}, // owner
		{Username: "bob", AccessLevel: 40},   // maintainer
		{Username: "eve", AccessLevel: 30},   // developer
	}
	srv := httptest.NewServer(http.HandlerFunc(api.handler))
	defer srv.Close()

	client := newTestClient(t, srv)
	trusted, err := client.ListTrustedProjectMembers(context.Background(), "group/project")
	require.NoError(t, err)
	assert.Contains(t, trusted, "alice")
	assert.Contains(t, trusted, "bob")
	assert.NotContains(t, trusted, "eve")
}

func TestParseGlabAuthStatus(t *testing.T) {
	// Matches the output of `glab auth status --show-token` in glab 1.93.
	realOutput := []byte("gitlab.com\n" +
		"  ✓ Logged in to gitlab.com as alice (/Users/alice/.config/glab-cli/config.yml)\n" +
		"  ✓ Git operations for gitlab.com configured to use https protocol.\n" +
		"  ✓ API calls for gitlab.com are made over https protocol\n" +
		"  ✓ REST API Endpoint: https://gitlab.com/api/v4/\n" +
		"  ✓ GraphQL Endpoint: https://gitlab.com/api/graphql/\n" +
		"  ✓ Token: glpat-abcdef1234567890\n")
	token, err := parseGlabAuthStatus(realOutput)
	require.NoError(t, err)
	assert.Equal(t, "glpat-abcdef1234567890", token)

	// Only one Token: line — the scanner returns the first match.
	// (glab's own output has only one, but guard against accidental
	// ordering changes.)
	token, err = parseGlabAuthStatus([]byte("Token: first\nToken: second\n"))
	require.NoError(t, err)
	assert.Equal(t, "first", token)

	// No token line (e.g., user ran without --show-token).
	_, err = parseGlabAuthStatus([]byte("gitlab.com\n  ✓ Logged in to gitlab.com as alice\n"))
	require.Error(t, err)

	// Empty output.
	_, err = parseGlabAuthStatus(nil)
	require.Error(t, err)
}

func TestParseGlabIncludeOutput(t *testing.T) {
	in := []byte("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\r\n{\"ok\":true}")
	status, body, err := parseGlabIncludeOutput(in)
	require.NoError(t, err)
	assert.Equal(t, 200, status)
	assert.Equal(t, []byte(`{"ok":true}`), body)

	in = []byte("{\"bare\":true}")
	status, body, err = parseGlabIncludeOutput(in)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, []byte(`{"bare":true}`), body)

	in = []byte("HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\n\r\n{\"message\":\"no\"}")
	status, body, err = parseGlabIncludeOutput(in)
	require.NoError(t, err)
	assert.Equal(t, 404, status)
	assert.JSONEq(t, `{"message":"no"}`, string(body))
}
