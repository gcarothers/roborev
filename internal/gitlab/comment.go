package gitlab

import (
	"context"
	"fmt"
	"log"
	"strings"

	"github.com/roborev-dev/roborev/internal/review"
)

// NoteMarker is an invisible HTML marker embedded in every roborev MR
// note so subsequent runs can find and update the existing note instead
// of creating duplicates. Mirrors internal/github.CommentMarker.
const NoteMarker = "<!-- roborev-mr-note -->"

type noteJSON struct {
	ID     int64  `json:"id"`
	Body   string `json:"body"`
	System bool   `json:"system"`
	Author struct {
		Username string `json:"username"`
	} `json:"author"`
}

type noteBody struct {
	Body string `json:"body"`
}

// FindExistingNote searches for an existing roborev note on the given
// MR and returns its ID, or 0 if no match exists.
func (c *Client) FindExistingNote(ctx context.Context, glRepo string, mrIID int) (int64, error) {
	proj, err := projectPath(glRepo)
	if err != nil {
		return 0, err
	}
	var last int64
	page := 1
	for {
		path := fmt.Sprintf("projects/%s/merge_requests/%d/notes?per_page=100&page=%d&sort=asc&order_by=created_at", proj, mrIID, page)
		var notes []noteJSON
		if _, err := c.request(ctx, "GET", path, nil, &notes); err != nil {
			return 0, fmt.Errorf("list MR notes: %w", err)
		}
		if len(notes) == 0 {
			return last, nil
		}
		for _, n := range notes {
			if strings.Contains(n.Body, NoteMarker) {
				last = n.ID
			}
		}
		if len(notes) < 100 {
			return last, nil
		}
		page++
	}
}

// prepareBody prepends the NoteMarker and truncates to
// review.MaxCommentLen, preserving UTF-8 safety. Mirrors the GitHub helper.
func prepareBody(body string) string {
	body = NoteMarker + "\n" + body
	const truncSuffix = "\n\n...(truncated — comment exceeded size limit)"
	maxBody := review.MaxCommentLen - len(truncSuffix)
	if len(body) > review.MaxCommentLen {
		body = review.TrimPartialRune(body[:maxBody]) + truncSuffix
	}
	return body
}

// CreateMRNote posts a new roborev note (always creates, no find/patch).
func (c *Client) CreateMRNote(ctx context.Context, glRepo string, mrIID int, body string) error {
	proj, err := projectPath(glRepo)
	if err != nil {
		return err
	}
	path := fmt.Sprintf("projects/%s/merge_requests/%d/notes", proj, mrIID)
	if _, err := c.request(ctx, "POST", path, noteBody{Body: prepareBody(body)}, nil); err != nil {
		return fmt.Errorf("create MR note: %w", err)
	}
	return nil
}

// UpsertMRNote patches an existing roborev note (if one exists) or
// creates a new one. Mirrors internal/github.UpsertPRComment.
func (c *Client) UpsertMRNote(ctx context.Context, glRepo string, mrIID int, body string) error {
	prepared := prepareBody(body)
	existingID, err := c.FindExistingNote(ctx, glRepo, mrIID)
	if err != nil {
		return fmt.Errorf("find existing note: %w", err)
	}
	if existingID > 0 {
		if err := c.patchNote(ctx, glRepo, mrIID, existingID, prepared); err != nil {
			if isGitLabStatus(err, 403, 404) {
				log.Printf("warning: patch MR note %d: %v (falling back to new note)", existingID, err)
			} else {
				return fmt.Errorf("patch MR note %d: %w", existingID, err)
			}
		} else {
			return nil
		}
	}
	proj, err := projectPath(glRepo)
	if err != nil {
		return err
	}
	path := fmt.Sprintf("projects/%s/merge_requests/%d/notes", proj, mrIID)
	if _, err := c.request(ctx, "POST", path, noteBody{Body: prepared}, nil); err != nil {
		return fmt.Errorf("create MR note: %w", err)
	}
	return nil
}

func (c *Client) patchNote(ctx context.Context, glRepo string, mrIID int, noteID int64, body string) error {
	proj, err := projectPath(glRepo)
	if err != nil {
		return err
	}
	path := fmt.Sprintf("projects/%s/merge_requests/%d/notes/%d", proj, mrIID, noteID)
	if _, err := c.request(ctx, "PUT", path, noteBody{Body: body}, nil); err != nil {
		return fmt.Errorf("edit MR note: %w", err)
	}
	return nil
}
