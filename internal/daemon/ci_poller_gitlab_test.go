package daemon

import (
	"context"
	"fmt"
	"testing"

	"github.com/roborev-dev/roborev/internal/config"
	glpkg "github.com/roborev-dev/roborev/internal/gitlab"
	"github.com/roborev-dev/roborev/internal/storage"
	"github.com/roborev-dev/roborev/internal/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newGitLabHarness builds a CIPoller wired up for GitLab-only tests. It
// registers a local clone at identity "git@gitlab.com:acme/api.git" so
// findLocalGitLabRepo can resolve it without auto-cloning.
func newGitLabHarness(t *testing.T) *ciPollerHarness {
	t.Helper()
	db := testutil.OpenTestDB(t)
	repoPath := t.TempDir()
	repo, err := db.GetOrCreateRepo(repoPath, "git@gitlab.com:acme/api.git")
	require.NoError(t, err)

	cfg := config.DefaultConfig()
	cfg.CI.Enabled = true
	cfg.CI.GitLabRepos = []string{"acme/api"}
	cfg.CI.SynthesisAgent = "test"

	p := NewCIPoller(db, NewStaticConfig(cfg), nil)
	p.isMROpenFn = func(string, int) bool { return true }
	p.gitFetchFn = func(context.Context, string, []string) error { return nil }
	p.gitFetchMRHeadFn = func(context.Context, string, int, []string) error { return nil }
	p.mergeBaseFn = func(_, _, ref2 string) (string, error) { return "base-" + ref2, nil }
	p.agentResolverFn = func(name string) (string, error) { return name, nil }
	p.listTrustedGLMembersFn = func(context.Context, string) (map[string]struct{}, error) {
		return map[string]struct{}{}, nil
	}
	p.listMRDiscussionFn = func(context.Context, string, int) ([]glpkg.MRDiscussionComment, error) {
		return nil, nil
	}

	return &ciPollerHarness{DB: db, RepoPath: repo.RootPath, Repo: repo, Cfg: cfg, Poller: p}
}

func TestPollGitLabRepo_EnqueuesBatchForOpenMR(t *testing.T) {
	h := newGitLabHarness(t)

	h.Poller.listOpenMRsFn = func(_ context.Context, glRepo string) ([]glMR, error) {
		assert.Equal(t, "acme/api", glRepo)
		return []glMR{
			{Number: 7, HeadRefOID: "abc123", BaseRefName: "main", HeadRefName: "feature", Title: "feat: x", AuthorLogin: "alice"},
		}, nil
	}

	var statusCalls []capturedStatus
	h.Poller.setGitLabCommitStatusFn = func(repo, sha, state, desc string) error {
		statusCalls = append(statusCalls, capturedStatus{repo, sha, state, desc})
		return nil
	}

	require.NoError(t, h.Poller.pollGitLabRepo(context.Background(), "acme/api", h.Cfg))

	hasBatch, err := h.DB.HasCIBatchForProvider(storage.CIProviderGitLab, "acme/api", 7, "abc123")
	require.NoError(t, err)
	assert.True(t, hasBatch, "expected GitLab batch to exist for MR 7")

	require.NotEmpty(t, statusCalls, "expected a pending commit status on enqueue")
	last := statusCalls[len(statusCalls)-1]
	assert.Equal(t, "pending", last.State)
	assert.Equal(t, "abc123", last.SHA)
}

func TestPollGitLabRepo_SkipsAlreadyBatched(t *testing.T) {
	h := newGitLabHarness(t)

	// Pre-seed a batch and a linked job so HasCIBatch returns true.
	batch, _, err := h.DB.CreateCIBatchForProvider(storage.CIProviderGitLab, "acme/api", 7, "abc123", 1)
	require.NoError(t, err)
	job, err := h.DB.EnqueueJob(storage.EnqueueOpts{
		RepoID: h.Repo.ID, GitRef: "base..abc123", Agent: "test", ReviewType: "review", JobType: storage.JobTypeRange,
	})
	require.NoError(t, err)
	require.NoError(t, h.DB.RecordBatchJob(batch.ID, job.ID))

	h.Poller.listOpenMRsFn = func(context.Context, string) ([]glMR, error) {
		return []glMR{{Number: 7, HeadRefOID: "abc123", BaseRefName: "main", HeadRefName: "feature"}}, nil
	}
	enqueueAttempts := 0
	originalResolver := h.Poller.agentResolverFn
	h.Poller.agentResolverFn = func(name string) (string, error) {
		enqueueAttempts++
		return originalResolver(name)
	}

	require.NoError(t, h.Poller.pollGitLabRepo(context.Background(), "acme/api", h.Cfg))
	assert.Zero(t, enqueueAttempts, "expected no new enqueue when batch already exists")
}

func TestPollGitLabRepo_CancelsSupersededBatch(t *testing.T) {
	h := newGitLabHarness(t)

	// Seed a batch at an older HEAD.
	batch, _, err := h.DB.CreateCIBatchForProvider(storage.CIProviderGitLab, "acme/api", 7, "oldsha", 1)
	require.NoError(t, err)
	job, err := h.DB.EnqueueJob(storage.EnqueueOpts{
		RepoID: h.Repo.ID, GitRef: "base..oldsha", Agent: "test", ReviewType: "review", JobType: storage.JobTypeRange,
	})
	require.NoError(t, err)
	require.NoError(t, h.DB.RecordBatchJob(batch.ID, job.ID))

	var canceled []int64
	h.Poller.jobCancelFn = func(id int64) { canceled = append(canceled, id) }
	h.Poller.listOpenMRsFn = func(context.Context, string) ([]glMR, error) {
		return []glMR{{Number: 7, HeadRefOID: "newsha", BaseRefName: "main", HeadRefName: "feature"}}, nil
	}
	h.Poller.setGitLabCommitStatusFn = func(string, string, string, string) error { return nil }

	require.NoError(t, h.Poller.pollGitLabRepo(context.Background(), "acme/api", h.Cfg))
	assert.Contains(t, canceled, job.ID, "expected the superseded job to be canceled")
}

func TestProcessMR_RollbackOnEnqueueFailure(t *testing.T) {
	h := newGitLabHarness(t)

	// Force the agent resolver to fail so enqueue rolls back.
	h.Poller.agentResolverFn = func(name string) (string, error) {
		return "", fmt.Errorf("no agent available (test)")
	}

	var statusCalls []capturedStatus
	h.Poller.setGitLabCommitStatusFn = func(repo, sha, state, desc string) error {
		statusCalls = append(statusCalls, capturedStatus{repo, sha, state, desc})
		return nil
	}

	mr := glMR{Number: 11, HeadRefOID: "sha-new", BaseRefName: "main", HeadRefName: "feature", AuthorLogin: "alice"}
	err := h.Poller.processMR(context.Background(), "acme/api", mr, h.Cfg)
	require.Error(t, err, "expected processMR to surface the enqueue failure")

	// The batch row should have been cleaned up so the next poll can retry.
	hasBatch, hasErr := h.DB.HasCIBatchForProvider(storage.CIProviderGitLab, "acme/api", mr.Number, mr.HeadRefOID)
	require.NoError(t, hasErr)
	assert.False(t, hasBatch, "rollback should delete the batch so the next poll retries cleanly")

	// An "error" commit status should have been posted to surface the failure.
	var sawError bool
	for _, c := range statusCalls {
		if c.State == "error" {
			sawError = true
			break
		}
	}
	assert.True(t, sawError, "expected an error commit status after rollback, got %+v", statusCalls)
}

func TestFormatBatchRequestRef(t *testing.T) {
	assert.Equal(t, "owner/repo#42",
		formatBatchRequestRef(&storage.CIPRBatch{Provider: storage.CIProviderGitHub, GithubRepo: "owner/repo", PRNumber: 42}))
	assert.Equal(t, "group/project!7",
		formatBatchRequestRef(&storage.CIPRBatch{Provider: storage.CIProviderGitLab, GithubRepo: "group/project", PRNumber: 7}))
}

func TestPostCommentForBatch_DispatchesByProvider(t *testing.T) {
	h := newGitLabHarness(t)
	var (
		ghCalls []string
		glCalls []string
	)
	h.Poller.postPRCommentFn = func(repo string, num int, body string) error {
		ghCalls = append(ghCalls, repo)
		return nil
	}
	h.Poller.postMRNoteFn = func(repo string, num int, body string) error {
		glCalls = append(glCalls, repo)
		return nil
	}

	require.NoError(t, h.Poller.postCommentForBatch(&storage.CIPRBatch{
		Provider: storage.CIProviderGitHub, GithubRepo: "owner/repo", PRNumber: 1,
	}, "hello"))
	require.NoError(t, h.Poller.postCommentForBatch(&storage.CIPRBatch{
		Provider: storage.CIProviderGitLab, GithubRepo: "group/project", PRNumber: 2,
	}, "hello"))

	assert.Equal(t, []string{"owner/repo"}, ghCalls)
	assert.Equal(t, []string{"group/project"}, glCalls)
}
