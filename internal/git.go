package internal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"strings"
)

var validSegment = regexp.MustCompile(`^[a-zA-Z0-9._-]+$`)

func isSafeGitHubSegment(s string) bool {
	if s == "" || s == "." || s == ".." {
		return false
	}
	return validSegment.MatchString(s)
}

// RepoInfo holds the parsed and canonicalized parts of a GitHub repository URL.
type RepoInfo struct {
	Owner        string
	Repo         string
	CanonicalURL string
}

// ParseRepoURL validates a GitHub HTTPS repository URL and returns its owner,
// repo name, and canonical URL (without trailing slash or .git suffix).
func ParseRepoURL(uri string) (RepoInfo, error) {
	parsed, err := url.Parse(uri)
	if err != nil {
		return RepoInfo{}, err
	}
	if parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return RepoInfo{}, errors.New("URL must not contain credentials, query parameters, or fragments")
	}
	if parsed.Scheme != "https" {
		return RepoInfo{}, errors.New("not using https scheme")
	}
	if parsed.Host != "github.com" {
		return RepoInfo{}, errors.New("accepting only github links")
	}

	path := parsed.Path
	if !strings.HasPrefix(path, "/") {
		return RepoInfo{}, errors.New("invalid path")
	}

	path = strings.TrimPrefix(path, "/")
	path = strings.TrimSuffix(path, "/")
	path = strings.TrimSuffix(path, ".git")

	owner, repo, found := strings.Cut(path, "/")
	if !found {
		return RepoInfo{}, errors.New("owner and repo not found")
	}
	if !isSafeGitHubSegment(owner) || !isSafeGitHubSegment(repo) {
		return RepoInfo{}, errors.New("invalid owner or repo name")
	}

	return RepoInfo{
		Owner:        owner,
		Repo:         repo,
		CanonicalURL: fmt.Sprintf("https://github.com/%s/%s", owner, repo),
	}, nil
}

func ValidateURL(uri string) (string, bool, error) {
	info, err := ParseRepoURL(uri)
	if err != nil {
		return "", false, err
	}
	return info.Repo, true, nil
}

func Clone(ctx context.Context, repoURL string, logs io.Writer, dstDir string) error {
	if dstDir == "" {
		return errors.New("destination directory is required")
	}

	cmd := exec.CommandContext(
		ctx,
		"git", "clone",
		"--depth", "1",
		"--branch", "main",
		"--single-branch",
		"--progress",
		"--",
		repoURL,
		dstDir,
	)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	cmd.Stdout = logs
	cmd.Stderr = logs

	if err := cmd.Run(); err != nil {
		slog.Error("error cloning repo", "repo_url", repoURL, "err", err)
		return fmt.Errorf("error cloning repo: %w", err)
	}
	return nil
}
