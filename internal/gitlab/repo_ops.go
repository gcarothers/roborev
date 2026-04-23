package gitlab

import (
	"context"
	"fmt"
	"log"
	"slices"
	"strings"
)

// OpenMergeRequest is the GitLab-side analogue of github.OpenPullRequest.
// Fields follow the same names so callers in the CI poller can stay uniform.
type OpenMergeRequest struct {
	Number      int    // MR IID (project-local; not the global MR ID)
	HeadRefOID  string // sha of the MR's HEAD commit
	BaseRefName string // target branch
	HeadRefName string // source branch
	Title       string
	AuthorLogin string
}

// mrJSON is the subset of the GitLab MR schema we consume.
type mrJSON struct {
	IID          int    `json:"iid"`
	State        string `json:"state"`
	Title        string `json:"title"`
	SourceBranch string `json:"source_branch"`
	TargetBranch string `json:"target_branch"`
	SHA          string `json:"sha"`
	Author       struct {
		Username string `json:"username"`
	} `json:"author"`
}

// ListOpenMergeRequests returns up to limit open merge requests for the
// given "group/project" identifier.
func (c *Client) ListOpenMergeRequests(ctx context.Context, glRepo string, limit int) ([]OpenMergeRequest, error) {
	proj, err := projectPath(glRepo)
	if err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 100 {
		limit = 100
	}
	path := fmt.Sprintf("projects/%s/merge_requests?state=opened&per_page=%d&order_by=updated_at", proj, limit)
	var mrs []mrJSON
	if _, err := c.request(ctx, "GET", path, nil, &mrs); err != nil {
		return nil, fmt.Errorf("list merge requests: %w", err)
	}
	out := make([]OpenMergeRequest, 0, len(mrs))
	for _, mr := range mrs {
		out = append(out, OpenMergeRequest{
			Number:      mr.IID,
			HeadRefOID:  mr.SHA,
			BaseRefName: mr.TargetBranch,
			HeadRefName: mr.SourceBranch,
			Title:       mr.Title,
			AuthorLogin: mr.Author.Username,
		})
	}
	return out, nil
}

// IsMergeRequestOpen reports whether the MR is still in the "opened" state.
func (c *Client) IsMergeRequestOpen(ctx context.Context, glRepo string, mrIID int) (bool, error) {
	proj, err := projectPath(glRepo)
	if err != nil {
		return false, err
	}
	path := fmt.Sprintf("projects/%s/merge_requests/%d", proj, mrIID)
	var mr mrJSON
	if _, err := c.request(ctx, "GET", path, nil, &mr); err != nil {
		return false, fmt.Errorf("get merge request: %w", err)
	}
	return strings.EqualFold(mr.State, "opened"), nil
}

// commitStatusBody maps to GitLab's /projects/:id/statuses/:sha API.
type commitStatusBody struct {
	State       string `json:"state"`
	Description string `json:"description,omitempty"`
	Context     string `json:"name,omitempty"`
}

// SetCommitStatus posts a commit status with name="roborev". GitLab's
// "state" vocabulary differs from GitHub's: we translate "error" →
// "failed" and "failure" → "failed"; "pending" and "success" pass through.
func (c *Client) SetCommitStatus(ctx context.Context, glRepo, sha, state, description string) error {
	proj, err := projectPath(glRepo)
	if err != nil {
		return err
	}
	path := fmt.Sprintf("projects/%s/statuses/%s", proj, sha)
	body := commitStatusBody{
		State:       translateCommitState(state),
		Description: description,
		Context:     "roborev",
	}
	if _, err := c.request(ctx, "POST", path, body, nil); err != nil {
		return fmt.Errorf("create commit status: %w", err)
	}
	return nil
}

// translateCommitState maps the GitHub-style commit status vocabulary
// used by the CI poller ("pending", "success", "failure", "error")
// onto GitLab's allowed values ("pending", "running", "success",
// "failed", "canceled", "skipped"). Unknown inputs are coerced to
// "failed" so GitLab never rejects the POST with a 400 — dropping a
// pipeline status is worse than over-reporting failure.
func translateCommitState(s string) string {
	// Map the GitHub-style vocabulary used by the poller
	// ("pending", "success", "failure", "error") onto GitLab's
	// allowed values ("pending", "running", "success", "failed",
	// "canceled", "skipped"). Unknown inputs are coerced to
	// "failed" so GitLab never rejects the POST with a 400 —
	// dropping a pipeline status is worse than over-reporting
	// failure.
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "error", "failure", "failed":
		return "failed"
	case "pending", "running":
		return "running"
	case "success":
		return "success"
	case "canceled", "cancelled":
		return "canceled"
	case "skipped":
		return "skipped"
	default:
		log.Printf("gitlab: unknown commit status state %q, coercing to 'failed'", s)
		return "failed"
	}
}

// ListOwnerProjects enumerates projects under a namespace (group or user).
// Returns identifiers in "group/project" form. Groups are tried first
// (supports subgroups); if the namespace isn't a group, falls back to user.
func (c *Client) ListOwnerProjects(ctx context.Context, owner string, limit int) ([]string, error) {
	if limit <= 0 {
		limit = 1000
	}
	if repos, err := c.listGroupProjects(ctx, owner, limit); err == nil {
		return repos, nil
	} else if !isGitLabStatus(err, 404) {
		return nil, err
	}
	return c.listUserProjects(ctx, owner, limit)
}

type projectJSON struct {
	PathWithNamespace string `json:"path_with_namespace"`
	Archived          bool   `json:"archived"`
}

func (c *Client) listGroupProjects(ctx context.Context, group string, limit int) ([]string, error) {
	return c.collectProjects(ctx, "groups/"+strings.ReplaceAll(group, "/", "%2F")+"/projects", limit, true)
}

func (c *Client) listUserProjects(ctx context.Context, user string, limit int) ([]string, error) {
	return c.collectProjects(ctx, "users/"+user+"/projects", limit, false)
}

func (c *Client) collectProjects(ctx context.Context, basePath string, limit int, includeSubgroups bool) ([]string, error) {
	var out []string
	page := 1
	for {
		sep := "?"
		if strings.Contains(basePath, "?") {
			sep = "&"
		}
		path := fmt.Sprintf("%s%sper_page=100&page=%d", basePath, sep, page)
		if includeSubgroups {
			path += "&include_subgroups=true"
		}
		var projs []projectJSON
		if _, err := c.request(ctx, "GET", path, nil, &projs); err != nil {
			return nil, fmt.Errorf("list projects: %w", err)
		}
		if len(projs) == 0 {
			break
		}
		for _, p := range projs {
			if p.Archived {
				continue
			}
			out = append(out, p.PathWithNamespace)
			if len(out) >= limit {
				slices.Sort(out)
				return out[:limit], nil
			}
		}
		if len(projs) < 100 {
			break
		}
		page++
	}
	slices.Sort(out)
	return out, nil
}
