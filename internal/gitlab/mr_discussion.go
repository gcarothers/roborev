package gitlab

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"
)

// Mirror the internal/github discussion source constants so calling
// code can be generic across providers.
const (
	MRDiscussionSourceNote   = "note"
	MRDiscussionSourceInline = "inline_note"
)

// MRDiscussionComment represents a human comment on a merge request.
type MRDiscussionComment struct {
	Author    string
	Body      string
	Source    string
	Path      string
	Line      int
	CreatedAt time.Time
}

type discussionJSON struct {
	ID    string `json:"id"`
	Notes []struct {
		ID     int64  `json:"id"`
		Body   string `json:"body"`
		System bool   `json:"system"`
		Author struct {
			Username string `json:"username"`
			Type     string `json:"state"` // GitLab exposes user state; we use it to filter bots
			Bot      bool   `json:"bot"`
		} `json:"author"`
		CreatedAt string `json:"created_at"`
		Position  *struct {
			NewPath string `json:"new_path"`
			OldPath string `json:"old_path"`
			NewLine int    `json:"new_line"`
			OldLine int    `json:"old_line"`
		} `json:"position"`
	} `json:"notes"`
}

// ListMRDiscussionComments returns human-authored discussion comments
// on the merge request, spanning plain notes and inline review notes.
// Results are oldest-first.
func (c *Client) ListMRDiscussionComments(ctx context.Context, glRepo string, mrIID int) ([]MRDiscussionComment, error) {
	proj, err := projectPath(glRepo)
	if err != nil {
		return nil, err
	}
	var out []MRDiscussionComment
	page := 1
	for {
		path := fmt.Sprintf("projects/%s/merge_requests/%d/discussions?per_page=100&page=%d", proj, mrIID, page)
		var discussions []discussionJSON
		if _, err := c.request(ctx, "GET", path, nil, &discussions); err != nil {
			return nil, fmt.Errorf("list MR discussions: %w", err)
		}
		if len(discussions) == 0 {
			break
		}
		for _, d := range discussions {
			for _, n := range d.Notes {
				if n.System || n.Author.Bot || strings.TrimSpace(n.Body) == "" {
					continue
				}
				if isRoborevNoteBody(n.Body) {
					continue
				}
				comment := MRDiscussionComment{
					Author:    n.Author.Username,
					Body:      n.Body,
					Source:    MRDiscussionSourceNote,
					CreatedAt: parseGitLabTime(n.CreatedAt),
				}
				if n.Position != nil {
					comment.Source = MRDiscussionSourceInline
					if n.Position.NewPath != "" {
						comment.Path = n.Position.NewPath
					} else {
						comment.Path = n.Position.OldPath
					}
					if n.Position.NewLine > 0 {
						comment.Line = n.Position.NewLine
					} else if n.Position.OldLine > 0 {
						comment.Line = n.Position.OldLine
					}
				}
				out = append(out, comment)
			}
		}
		if len(discussions) < 100 {
			break
		}
		page++
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].CreatedAt.Before(out[j].CreatedAt) })
	return out, nil
}

type memberJSON struct {
	Username    string `json:"username"`
	AccessLevel int    `json:"access_level"`
}

// ListTrustedProjectMembers returns members with Maintainer (40) or
// Owner (50) access on the project. Usernames are normalized to lower
// case to match the casing pattern used by github.ListTrustedRepoCollaborators.
func (c *Client) ListTrustedProjectMembers(ctx context.Context, glRepo string) (map[string]struct{}, error) {
	proj, err := projectPath(glRepo)
	if err != nil {
		return nil, err
	}
	trusted := make(map[string]struct{})
	page := 1
	for {
		path := fmt.Sprintf("projects/%s/members/all?per_page=100&page=%d", proj, page)
		var members []memberJSON
		if _, err := c.request(ctx, "GET", path, nil, &members); err != nil {
			return nil, fmt.Errorf("list project members: %w", err)
		}
		if len(members) == 0 {
			return trusted, nil
		}
		for _, m := range members {
			// 40 = Maintainer, 50 = Owner.
			if m.AccessLevel >= 40 {
				trusted[strings.ToLower(strings.TrimSpace(m.Username))] = struct{}{}
			}
		}
		if len(members) < 100 {
			return trusted, nil
		}
		page++
	}
}

func isRoborevNoteBody(body string) bool {
	return strings.Contains(body, NoteMarker)
}
