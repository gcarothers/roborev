package daemon

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/roborev-dev/roborev/internal/agent"
	"github.com/roborev-dev/roborev/internal/config"
	gitpkg "github.com/roborev-dev/roborev/internal/git"
	ghpkg "github.com/roborev-dev/roborev/internal/github"
	glpkg "github.com/roborev-dev/roborev/internal/gitlab"
	"github.com/roborev-dev/roborev/internal/storage"
)

// glMR mirrors ghPR for the GitLab merge-request flow. Kept distinct to
// keep the GitHub type system untouched.
type glMR struct {
	Number      int
	HeadRefOID  string
	BaseRefName string
	HeadRefName string
	Title       string
	AuthorLogin string
}

// pollGitLab iterates the configured GitLab projects and runs the
// merge-request poll/enqueue cycle for each one. It is a GitLab-side
// mirror of the per-poll loop in poll() that processes GitHub repos.
func (p *CIPoller) pollGitLab(ctx context.Context, cfg *config.Config) {
	if !cfg.CI.GitLabEnabled() {
		return
	}
	repos := applyExclusions(ExactReposOnly(cfg.CI.GitLabRepos), cfg.CI.GitLabExcludeRepos)
	if maxRepos := cfg.CI.ResolvedMaxRepos(); len(repos) > maxRepos {
		sort.Strings(repos)
		repos = repos[:maxRepos]
	}
	for _, glRepo := range repos {
		if err := p.pollGitLabRepo(ctx, glRepo, cfg); err != nil {
			log.Printf("CI poller: error polling GitLab %s: %v", glRepo, err)
		}
	}
}

// pollGitLabRepo lists open MRs for a single project, cancels superseded
// closed-MR batches, and dispatches each open MR to processMR. Mirrors
// pollRepo.
func (p *CIPoller) pollGitLabRepo(ctx context.Context, glRepo string, cfg *config.Config) error {
	mrs, err := p.callListOpenMRs(ctx, glRepo)
	if err != nil {
		return fmt.Errorf("list MRs: %w", err)
	}

	openMRs := make(map[int]bool, len(mrs))
	for _, mr := range mrs {
		openMRs[mr.Number] = true
	}
	pending, err := p.db.GetPendingBatchPRsForProvider(storage.CIProviderGitLab, glRepo)
	if err != nil {
		log.Printf("CI poller: error getting pending batch MRs for %s: %v", glRepo, err)
	} else {
		for _, ref := range pending {
			if openMRs[ref.PRNumber] {
				continue
			}
			if p.callIsMROpen(ctx, glRepo, ref.PRNumber) {
				continue
			}
			canceledIDs, cancelErr := p.db.CancelClosedPRBatchesForProvider(
				storage.CIProviderGitLab, glRepo, ref.PRNumber,
			)
			if len(canceledIDs) > 0 {
				log.Printf("CI poller: canceled %d jobs for closed MR %s!%d",
					len(canceledIDs), glRepo, ref.PRNumber)
				if p.jobCancelFn != nil {
					for _, jid := range canceledIDs {
						p.jobCancelFn(jid)
					}
				}
			}
			if cancelErr != nil {
				log.Printf("CI poller: error canceling closed-MR batches for %s!%d: %v",
					glRepo, ref.PRNumber, cancelErr)
			}
		}
	}

	for _, mr := range mrs {
		if err := p.processMR(ctx, glRepo, mr, cfg); err != nil {
			log.Printf("CI poller: error processing %s!%d: %v", glRepo, mr.Number, err)
		}
	}
	return nil
}

// processMR is a GitLab-side mirror of processPR. It handles batch
// bookkeeping, throttle checks, local clone management, git fetching,
// and job enqueuing for a single merge request.
func (p *CIPoller) processMR(ctx context.Context, glRepo string, mr glMR, cfg *config.Config) error {
	hasBatch, err := p.db.HasCIBatchForProvider(storage.CIProviderGitLab, glRepo, mr.Number, mr.HeadRefOID)
	if err != nil {
		return fmt.Errorf("check CI batch: %w", err)
	}
	if hasBatch {
		return nil
	}

	if canceledIDs, err := p.db.CancelSupersededBatchesForProvider(storage.CIProviderGitLab, glRepo, mr.Number, mr.HeadRefOID); err != nil {
		log.Printf("CI poller: error canceling superseded batches for %s!%d: %v", glRepo, mr.Number, err)
	} else if len(canceledIDs) > 0 {
		log.Printf("CI poller: canceled %d superseded jobs for %s!%d (new HEAD=%s)",
			len(canceledIDs), glRepo, mr.Number, gitpkg.ShortSHA(mr.HeadRefOID))
		if p.jobCancelFn != nil {
			for _, jid := range canceledIDs {
				p.jobCancelFn(jid)
			}
		}
	}

	// Throttle: skip if this MR was reviewed recently.
	throttle := cfg.CI.ResolvedThrottleInterval()
	if throttle > 0 && !cfg.CI.IsThrottleBypassed(mr.AuthorLogin) {
		lastReview, err := p.db.LatestBatchTimeForPRForProvider(storage.CIProviderGitLab, glRepo, mr.Number)
		if err != nil {
			return fmt.Errorf("check MR throttle: %w", err)
		}
		if !lastReview.IsZero() && time.Since(lastReview) < throttle {
			nextReview := lastReview.Add(throttle)
			desc := fmt.Sprintf("Review deferred — next eligible at %s", nextReview.UTC().Format("15:04 UTC"))
			if err := p.callSetGitLabCommitStatus(glRepo, mr.HeadRefOID, "pending", desc); err != nil {
				log.Printf("CI poller: failed to set throttle status: %v", err)
			}
			return nil
		}
	}

	repo, err := p.findOrCloneGitLabRepo(ctx, glRepo)
	if err != nil {
		return fmt.Errorf("find local repo for %s: %w", glRepo, err)
	}

	if err := p.callGitFetchGitLab(ctx, glRepo, repo.RootPath); err != nil {
		return fmt.Errorf("git fetch: %w", err)
	}
	if err := p.callGitFetchMRHead(ctx, glRepo, repo.RootPath, mr.Number); err != nil {
		log.Printf("CI poller: warning: could not fetch MR head for %s!%d: %v", glRepo, mr.Number, err)
	}

	baseRef := "origin/" + mr.BaseRefName
	mergeBase, err := p.callMergeBase(repo.RootPath, baseRef, mr.HeadRefOID)
	if err != nil {
		return fmt.Errorf("merge-base %s %s: %w", baseRef, mr.HeadRefOID, err)
	}
	gitRef := mergeBase + ".." + mr.HeadRefOID

	discussionContext, err := p.buildMRDiscussionContext(ctx, glRepo, mr.Number)
	if err != nil {
		log.Printf("CI poller: warning: failed to load MR discussion for %s!%d: %v", glRepo, mr.Number, err)
	}

	matrix, reasoning, err := p.resolveReviewPlan(repo.RootPath, glRepo, cfg)
	if err != nil {
		return err
	}
	if len(matrix) == 0 {
		log.Printf("CI poller: empty review matrix for %s!%d, skipping", glRepo, mr.Number)
		return nil
	}
	totalJobs := len(matrix)

	batch, created, err := p.db.CreateCIBatchForProvider(storage.CIProviderGitLab, glRepo, mr.Number, mr.HeadRefOID, totalJobs)
	if err != nil {
		return fmt.Errorf("create CI batch: %w", err)
	}
	if !created {
		linked, err := p.db.CountBatchJobs(batch.ID)
		if err != nil {
			return fmt.Errorf("count batch jobs: %w", err)
		}
		if linked < batch.TotalJobs {
			stale, err := p.db.IsBatchStale(batch.ID)
			if err != nil {
				return fmt.Errorf("check batch staleness: %w", err)
			}
			if !stale {
				return nil
			}
			log.Printf("CI poller: batch %d has %d/%d linked jobs (stale incomplete), cleaning up",
				batch.ID, linked, batch.TotalJobs)
			jobIDs, err := p.db.GetBatchJobIDs(batch.ID)
			if err != nil {
				return fmt.Errorf("get batch job IDs: %w", err)
			}
			for _, jid := range jobIDs {
				if err := p.db.CancelJob(jid); err != nil {
					if errors.Is(err, sql.ErrNoRows) {
						continue
					}
					return fmt.Errorf("cancel orphan job %d: %w", jid, err)
				}
			}
			if err := p.db.DeleteCIBatch(batch.ID); err != nil {
				return fmt.Errorf("clean up incomplete batch: %w", err)
			}
			batch, created, err = p.db.CreateCIBatchForProvider(storage.CIProviderGitLab, glRepo, mr.Number, mr.HeadRefOID, totalJobs)
			if err != nil {
				return fmt.Errorf("re-create CI batch: %w", err)
			}
			if !created {
				return nil
			}
		} else {
			return nil
		}
	}

	var createdJobIDs []int64
	rollback := func(reason string) {
		for _, jid := range createdJobIDs {
			if err := p.db.CancelJob(jid); err != nil {
				log.Printf("CI poller: failed to cancel orphan job %d: %v", jid, err)
			}
		}
		if err := p.db.DeleteCIBatch(batch.ID); err != nil {
			log.Printf("CI poller: failed to clean up batch %d: %v", batch.ID, err)
		}
		if err := p.callSetGitLabCommitStatus(glRepo, mr.HeadRefOID, "error", reason); err != nil {
			log.Printf("CI poller: failed to set error status: %v", err)
		}
	}

	for _, entry := range matrix {
		rt := entry.ReviewType
		ag := entry.Agent
		workflow := "review"
		if !config.IsDefaultReviewType(rt) {
			workflow = rt
		}
		resolution, err := agent.ResolveWorkflowConfig(ag, repo.RootPath, cfg, workflow, reasoning)
		if err != nil {
			rollback("Review enqueue failed")
			return fmt.Errorf("resolve workflow config: %w", err)
		}
		resolvedAgent := resolution.PreferredAgent
		if p.agentResolverFn != nil {
			name, err := p.agentResolverFn(resolvedAgent)
			if err != nil {
				rollback("No agent available — check agent config or quota")
				return fmt.Errorf("no review agent available for type=%s: %w", rt, err)
			}
			resolvedAgent = name
		} else if resolved, err := agent.GetAvailableWithConfig(resolvedAgent, cfg, resolution.BackupAgent); err != nil {
			rollback("No agent available — check agent config or quota")
			return fmt.Errorf("no review agent available for type=%s: %w", rt, err)
		} else {
			resolvedAgent = resolved.Name()
		}

		resolvedModel := resolution.ModelForSelectedAgent(resolvedAgent, cfg.CI.Model)

		storedPrompt := ""
		if discussionContext != "" {
			reviewPrompt, err := p.callBuildReviewPrompt(
				repo.RootPath, gitRef, repo.ID, cfg.ReviewContextCount,
				resolvedAgent, rt,
				resolveMinSeverity(cfg.CI.MinSeverity, repo.RootPath, glRepo),
				discussionContext, cfg,
			)
			if err != nil {
				log.Printf("CI poller: failed to prebuild prompt for %s!%d (type=%s, agent=%s): %v; enqueuing without stored prompt", glRepo, mr.Number, rt, resolvedAgent, err)
			} else {
				storedPrompt = reviewPrompt
			}
		}

		job, err := p.db.EnqueueJob(storage.EnqueueOpts{
			RepoID:         repo.ID,
			GitRef:         gitRef,
			Agent:          resolvedAgent,
			Model:          resolvedModel,
			Reasoning:      reasoning,
			ReviewType:     rt,
			Prompt:         storedPrompt,
			PromptPrebuilt: storedPrompt != "",
			JobType:        storage.JobTypeRange,
		})
		if err != nil {
			rollback("Review enqueue failed")
			return fmt.Errorf("enqueue job (type=%s, agent=%s): %w", rt, resolvedAgent, err)
		}
		createdJobIDs = append(createdJobIDs, job.ID)
		if err := p.db.RecordBatchJob(batch.ID, job.ID); err != nil {
			rollback("Review enqueue failed")
			return fmt.Errorf("record batch job: %w", err)
		}
		log.Printf("CI poller: enqueued job %d for %s!%d (type=%s, agent=%s, range=%s)",
			job.ID, glRepo, mr.Number, rt, resolvedAgent, gitRef)
	}

	log.Printf("CI poller: created batch %d for %s!%d (HEAD=%s, %d jobs)",
		batch.ID, glRepo, mr.Number, gitpkg.ShortSHA(mr.HeadRefOID), totalJobs)
	if err := p.callSetGitLabCommitStatus(glRepo, mr.HeadRefOID, "pending", "Review in progress"); err != nil {
		log.Printf("CI poller: failed to set pending status for %s@%s: %v", glRepo, gitpkg.ShortSHA(mr.HeadRefOID), err)
	}
	return nil
}

// --- local repo lookup & cloning -----------------------------------------

// findOrCloneGitLabRepo mirrors findOrCloneRepo for the GitLab side.
func (p *CIPoller) findOrCloneGitLabRepo(ctx context.Context, glRepo string) (*storage.Repo, error) {
	repo, err := p.findLocalGitLabRepo(glRepo)
	if err == nil {
		return repo, nil
	}
	if !errors.Is(err, errLocalRepoNotFound) {
		return nil, err
	}
	return p.ensureGitLabClone(ctx, glRepo)
}

// findLocalGitLabRepo looks up a registered repo matching the GitLab
// project, trying common clone-URL identities (SSH, HTTPS, with/without
// .git suffix) across the configured host.
func (p *CIPoller) findLocalGitLabRepo(glRepo string) (*storage.Repo, error) {
	host := p.gitlabHost()
	lower := strings.ToLower(glRepo)
	patterns := []string{
		fmt.Sprintf("git@%s:%s.git", host, lower),
		fmt.Sprintf("https://%s/%s.git", host, lower),
		fmt.Sprintf("https://%s/%s", host, lower),
	}
	for _, pattern := range patterns {
		repo, err := p.db.GetRepoByIdentityCaseInsensitive(pattern)
		if err != nil {
			continue
		}
		if repo != nil {
			if repo.RootPath == repo.Identity {
				continue
			}
			return repo, nil
		}
	}
	return p.findGitLabRepoByPartialIdentity(glRepo)
}

// findGitLabRepoByPartialIdentity mirrors findRepoByPartialIdentity but
// scopes matches to the configured GitLab host so cross-host identity
// suffixes don't accidentally resolve.
func (p *CIPoller) findGitLabRepoByPartialIdentity(glRepo string) (*storage.Repo, error) {
	host := strings.ToLower(p.gitlabHost())
	needle := strings.ToLower(strings.TrimSuffix(glRepo, ".git"))

	rows, err := p.db.Query(`SELECT id, root_path, name, created_at, identity FROM repos WHERE identity IS NOT NULL AND identity != ''`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var matches []storage.Repo
	for rows.Next() {
		var repo storage.Repo
		var identity string
		var createdAt string
		if err := rows.Scan(&repo.ID, &repo.RootPath, &repo.Name, &createdAt, &identity); err != nil {
			continue
		}
		if repo.RootPath == identity {
			continue
		}
		id := strings.ToLower(strings.TrimSuffix(identity, ".git"))
		if !strings.Contains(id, host) {
			continue
		}
		if !strings.HasSuffix(id, "/"+needle) && !strings.HasSuffix(id, ":"+needle) {
			continue
		}
		repo.Identity = identity
		matches = append(matches, repo)
	}

	if len(matches) == 0 {
		return nil, fmt.Errorf("%w matching %q (run 'roborev init' in a local checkout)", errLocalRepoNotFound, glRepo)
	}
	if len(matches) == 1 {
		return &matches[0], nil
	}
	canonical := normalizeIdentityKey(matches[0].Identity)
	for _, m := range matches[1:] {
		if normalizeIdentityKey(m.Identity) != canonical {
			return nil, fmt.Errorf("ambiguous repo match for %q: %d local repos with different remotes match (partial identity)", glRepo, len(matches))
		}
	}
	return storage.PreferAutoClone(matches), nil
}

// ensureGitLabClone clones a GitLab project into {DataDir}/clones/{namespace}/{project}.
// Segments containing "/" are preserved (subgroups map to nested folders).
func (p *CIPoller) ensureGitLabClone(ctx context.Context, glRepo string) (*storage.Repo, error) {
	glRepo = strings.Trim(glRepo, "/")
	if !strings.Contains(glRepo, "/") {
		return nil, fmt.Errorf("invalid GitLab project %q: expected group/project", glRepo)
	}
	for seg := range strings.SplitSeq(glRepo, "/") {
		if !isValidRepoSegment(seg) {
			return nil, fmt.Errorf("invalid GitLab project segment %q in %q", seg, glRepo)
		}
	}
	clonePath := filepath.Join(append([]string{config.DataDir(), "clones"}, strings.Split(glRepo, "/")...)...)

	cloneURL, err := glpkg.CloneURLForBase(glRepo, p.gitlabAPIBaseURL())
	if err != nil {
		return nil, fmt.Errorf("clone URL: %w", err)
	}

	needsClone := false
	if _, err := os.Stat(clonePath); os.IsNotExist(err) {
		needsClone = true
	} else if err != nil {
		return nil, fmt.Errorf("stat clone path %s: %w", clonePath, err)
	} else {
		current := gitpkg.GetRemoteURL(clonePath, "origin")
		if !strings.EqualFold(strings.TrimSpace(current), cloneURL) {
			log.Printf("CI poller: clone at %s has remote %q (want %q), replacing",
				clonePath, current, cloneURL)
			if err := os.RemoveAll(clonePath); err != nil {
				return nil, fmt.Errorf("remove invalid clone at %s: %w", clonePath, err)
			}
			needsClone = true
		}
	}

	if needsClone {
		if err := os.MkdirAll(filepath.Dir(clonePath), 0o755); err != nil {
			return nil, fmt.Errorf("create clone parent dir: %w", err)
		}
		env := p.gitlabGitEnvForRepo(glRepo)
		cmd := exec.CommandContext(ctx, "git", "clone", "--quiet", cloneURL, clonePath)
		if env != nil {
			cmd.Env = env
		}
		if out, err := cmd.CombinedOutput(); err != nil {
			return nil, fmt.Errorf("clone %s: %w: %s", glRepo, err, strings.TrimSpace(string(out)))
		}
		log.Printf("CI poller: auto-cloned %s to %s", glRepo, clonePath)
	}

	identity := config.ResolveRepoIdentity(clonePath, nil)
	repo, err := p.db.GetOrCreateRepo(clonePath, identity)
	if err != nil {
		return nil, fmt.Errorf("register cloned repo %s: %w", glRepo, err)
	}
	return repo, nil
}

// --- GitLab-specific HTTP/git helpers -------------------------------------

func (p *CIPoller) gitlabAPIBaseURL() string {
	host := strings.TrimSpace(p.cfgGetter.Config().CI.GitLabHost)
	if host == "" {
		return ""
	}
	// Config holds a hostname; client helpers expect a full URL.
	if !strings.Contains(host, "://") {
		return "https://" + host + "/api/v4/"
	}
	u, err := url.Parse(host)
	if err != nil || u.Host == "" {
		return ""
	}
	return strings.TrimRight(u.String(), "/") + "/api/v4/"
}

func (p *CIPoller) gitlabHost() string {
	host := strings.TrimSpace(p.cfgGetter.Config().CI.GitLabHost)
	if host == "" {
		return glpkg.DefaultGitLabHost()
	}
	if strings.Contains(host, "://") {
		if u, err := url.Parse(host); err == nil && u.Host != "" {
			return u.Host
		}
	}
	return host
}

func (p *CIPoller) gitlabTokenForRepo(_ string) string {
	cfg := p.cfgGetter.Config()
	if tok := strings.TrimSpace(cfg.CI.GitLabToken); tok != "" {
		return tok
	}
	return glpkg.ResolveAuthToken(context.Background(), "", p.gitlabHost())
}

func (p *CIPoller) gitlabGitEnvForRepo(glRepo string) []string {
	token := p.gitlabTokenForRepo(glRepo)
	if token == "" {
		return nil
	}
	return glpkg.GitAuthEnvForBase(os.Environ(), token, p.gitlabAPIBaseURL())
}

func (p *CIPoller) gitlabClient() (*glpkg.Client, error) {
	host := strings.TrimSpace(p.cfgGetter.Config().CI.GitLabHost)
	return glpkg.NewClient(
		p.gitlabTokenForRepo(""),
		glpkg.WithHostname(host),
	)
}

// listOpenMRs is the default production impl behind listOpenMRsFn.
func (p *CIPoller) listOpenMRs(ctx context.Context, glRepo string) ([]glMR, error) {
	client, err := p.gitlabClient()
	if err != nil {
		return nil, err
	}
	mrs, err := client.ListOpenMergeRequests(ctx, glRepo, 100)
	if err != nil {
		return nil, err
	}
	out := make([]glMR, 0, len(mrs))
	for _, mr := range mrs {
		out = append(out, glMR{
			Number:      mr.Number,
			HeadRefOID:  mr.HeadRefOID,
			BaseRefName: mr.BaseRefName,
			HeadRefName: mr.HeadRefName,
			Title:       mr.Title,
			AuthorLogin: mr.AuthorLogin,
		})
	}
	return out, nil
}

func (p *CIPoller) callListOpenMRs(ctx context.Context, glRepo string) ([]glMR, error) {
	if p.listOpenMRsFn != nil {
		return p.listOpenMRsFn(ctx, glRepo)
	}
	return p.listOpenMRs(ctx, glRepo)
}

// isMROpen checks MR state. Fails open (returns true) on transient errors
// so legitimate batches aren't dropped.
func (p *CIPoller) isMROpen(ctx context.Context, glRepo string, mrIID int) bool {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	client, err := p.gitlabClient()
	if err != nil {
		log.Printf("CI poller: gitlab client error checking MR %s!%d: %v", glRepo, mrIID, err)
		return true
	}
	open, err := client.IsMergeRequestOpen(ctx, glRepo, mrIID)
	if err != nil {
		log.Printf("CI poller: error checking MR %s!%d: %v", glRepo, mrIID, err)
		return true
	}
	return open
}

func (p *CIPoller) callIsMROpen(ctx context.Context, glRepo string, mrIID int) bool {
	if p.isMROpenFn != nil {
		return p.isMROpenFn(glRepo, mrIID)
	}
	return p.isMROpen(ctx, glRepo, mrIID)
}

func (p *CIPoller) callGitFetchGitLab(ctx context.Context, glRepo, repoPath string) error {
	env := p.gitlabGitEnvForRepo(glRepo)
	if p.gitFetchFn != nil {
		return p.gitFetchFn(ctx, repoPath, env)
	}
	return gitFetchCtx(ctx, repoPath, env)
}

// callGitFetchMRHead fetches refs/merge-requests/<iid>/head, which is
// GitLab's equivalent of GitHub's refs/pull/<num>/head.
func (p *CIPoller) callGitFetchMRHead(ctx context.Context, glRepo, repoPath string, mrIID int) error {
	env := p.gitlabGitEnvForRepo(glRepo)
	if p.gitFetchMRHeadFn != nil {
		return p.gitFetchMRHeadFn(ctx, repoPath, mrIID, env)
	}
	return gitFetchMRHead(ctx, repoPath, mrIID, env)
}

func gitFetchMRHead(ctx context.Context, repoPath string, mrIID int, env []string) error {
	ref := fmt.Sprintf("merge-requests/%d/head", mrIID)
	cmd := exec.CommandContext(ctx, "git", "-C", repoPath, "fetch", "origin", ref, "--quiet")
	if env != nil {
		cmd.Env = env
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("%s: %s", err, string(out))
	}
	return nil
}

// --- GitLab commit status / note posting ---------------------------------

func (p *CIPoller) setGitLabCommitStatus(glRepo, sha, state, description string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := p.gitlabClient()
	if err != nil {
		return err
	}
	return client.SetCommitStatus(ctx, glRepo, sha, state, description)
}

func (p *CIPoller) callSetGitLabCommitStatus(glRepo, sha, state, description string) error {
	if p.setGitLabCommitStatusFn != nil {
		return p.setGitLabCommitStatusFn(glRepo, sha, state, description)
	}
	return p.setGitLabCommitStatus(glRepo, sha, state, description)
}

func (p *CIPoller) postMRNote(glRepo string, mrIID int, body string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	client, err := p.gitlabClient()
	if err != nil {
		return err
	}
	if p.resolveUpsertComments(storage.CIProviderGitLab, glRepo) {
		return client.UpsertMRNote(ctx, glRepo, mrIID, body)
	}
	return client.CreateMRNote(ctx, glRepo, mrIID, body)
}

func (p *CIPoller) callPostMRNote(glRepo string, mrIID int, body string) error {
	if p.postMRNoteFn != nil {
		return p.postMRNoteFn(glRepo, mrIID, body)
	}
	return p.postMRNote(glRepo, mrIID, body)
}

// --- Discussion context --------------------------------------------------

func (p *CIPoller) listMRDiscussionComments(ctx context.Context, glRepo string, mrIID int) ([]glpkg.MRDiscussionComment, error) {
	client, err := p.gitlabClient()
	if err != nil {
		return nil, err
	}
	return client.ListMRDiscussionComments(ctx, glRepo, mrIID)
}

func (p *CIPoller) callListMRDiscussionComments(ctx context.Context, glRepo string, mrIID int) ([]glpkg.MRDiscussionComment, error) {
	if p.listMRDiscussionFn != nil {
		return p.listMRDiscussionFn(ctx, glRepo, mrIID)
	}
	return p.listMRDiscussionComments(ctx, glRepo, mrIID)
}

func (p *CIPoller) listTrustedGitLabMembers(ctx context.Context, glRepo string) (map[string]struct{}, error) {
	client, err := p.gitlabClient()
	if err != nil {
		return nil, err
	}
	return client.ListTrustedProjectMembers(ctx, glRepo)
}

func (p *CIPoller) callListTrustedGitLabMembers(ctx context.Context, glRepo string) (map[string]struct{}, error) {
	if p.listTrustedGLMembersFn != nil {
		return p.listTrustedGLMembersFn(ctx, glRepo)
	}
	return p.listTrustedGitLabMembers(ctx, glRepo)
}

// buildMRDiscussionContext builds the "previous feedback" context block
// that is passed to review prompts, filtered to comments from trusted
// project members. Mirrors buildPRDiscussionContext for the GitLab side.
// Reuses the GitHub-side XML formatter by converting MR discussion
// comments to the equivalent ghpkg.PRDiscussionComment shape.
func (p *CIPoller) buildMRDiscussionContext(ctx context.Context, glRepo string, mrIID int) (string, error) {
	trusted, err := p.callListTrustedGitLabMembers(ctx, glRepo)
	if err != nil {
		return "", err
	}
	if len(trusted) == 0 {
		return "", nil
	}
	comments, err := p.callListMRDiscussionComments(ctx, glRepo, mrIID)
	if err != nil {
		return "", err
	}
	filtered := make([]ghpkg.PRDiscussionComment, 0, len(comments))
	for _, c := range comments {
		if _, ok := trusted[strings.ToLower(strings.TrimSpace(c.Author))]; !ok {
			continue
		}
		filtered = append(filtered, ghpkg.PRDiscussionComment{
			Author:    c.Author,
			Body:      c.Body,
			Source:    c.Source,
			Path:      c.Path,
			Line:      c.Line,
			CreatedAt: c.CreatedAt,
		})
	}
	return formatPRDiscussionContext(filtered), nil
}
