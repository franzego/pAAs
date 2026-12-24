package internal

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestValidateURL(t *testing.T) {
	tests := []struct {
		name     string
		uri      string
		wantRepo string
		wantOK   bool
	}{
		// Valid GitHub URLs
		{"standard https", "https://github.com/franzego/paas", "paas", true},
		{"with .git and trailing slash", "https://github.com/franzego/paas.git/", "paas", true},
		{"hyphens dots underscores", "https://github.com/my-org/my_app.v2", "my_app.v2", true},

		// Scheme rejections
		{"http scheme", "http://github.com/franzego/paas", "", false},
		{"file scheme", "file:///etc/passwd", "", false},
		{"empty string", "", "", false},

		// Host rejections
		{"non-github host", "https://gitlab.com/franzego/paas", "", false},
		{"lookalike host", "https://github.com.evil.com/franzego/paas", "", false},
		{"custom port", "https://github.com:8443/franzego/paas", "", false},

		// Path rejections
		{"owner only", "https://github.com/franzego", "", false},
		{"extra path segments", "https://github.com/franzego/paas/tree/main", "", false},
		{"double slash", "https://github.com/franzego//paas", "", false},
		{"repo named .git", "https://github.com/franzego/.git", "", false},

		// Injection / URL component rejections
		{"embedded credentials", "https://user:secret@github.com/franzego/paas", "", false},
		{"query string", "https://github.com/franzego/paas?foo=bar", "", false},
		{"path traversal", "https://github.com/franzego/..", "", false},
		{"flag injection", "--upload-pack=touch /tmp/pwned", "", false},
		{"spaces in repo", "https://github.com/franzego/my repo", "", false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			repo, ok, err := ValidateURL(tc.uri)

			if tc.wantOK {
				if err != nil || !ok {
					t.Fatalf("ValidateURL(%q) = (repo=%q, ok=%v, err=%v); want valid repo %q", tc.uri, repo, ok, err, tc.wantRepo)
				}
				if repo != tc.wantRepo {
					t.Errorf("ValidateURL(%q) repo = %q; want %q", tc.uri, repo, tc.wantRepo)
				}
				return
			}

			if ok || err == nil {
				t.Fatalf("ValidateURL(%q) = (repo=%q, ok=%v, err=%v); want rejection (ok=false, err!=nil)", tc.uri, repo, ok, err)
			}
			if strings.Contains(err.Error(), "<nil>") {
				t.Errorf("ValidateURL(%q) error message contains literal <nil>: %q", tc.uri, err.Error())
			}
		})
	}
}

// initLocalRepo creates a real local git repository with a single commit on the given branch
// so Clone can be tested offline without touching GitHub.
func initLocalRepo(t *testing.T, branch string) string {
	t.Helper()

	repoDir := filepath.Join(t.TempDir(), "sample-app")
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatalf("mkdir repo: %v", err)
	}

	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = repoDir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=test",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=test",
			"GIT_COMMITTER_EMAIL=test@example.com",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, out)
		}
	}

	runGit("init", "-b", branch)
	if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("hello paas\n"), 0o644); err != nil {
		t.Fatalf("write README: %v", err)
	}
	runGit("add", "README.md")
	runGit("commit", "-m", "initial commit")

	return repoDir
}

func TestClone_SuccessAndStreamsLogs(t *testing.T) {
	remoteRepo := initLocalRepo(t, "main")
	dstDir := t.TempDir()

	var logs bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if err := Clone(ctx, "file://"+remoteRepo, &logs, dstDir); err != nil {
		t.Fatalf("Clone() unexpected error: %v\nlogs:\n%s", err, logs.String())
	}

	if logs.Len() == 0 {
		t.Errorf("expected git progress output to be streamed into logs writer, got empty output")
	}

	// Verify the repo files actually landed in dstDir.
	clonedReadme := filepath.Join(dstDir, "README.md")
	if _, err := os.Stat(clonedReadme); err != nil {
		t.Errorf("expected cloned file %q to exist: %v", clonedReadme, err)
	}
}

func TestClone_MissingMainBranchFails(t *testing.T) {
	// Repo only has "develop", no "main" branch.
	remoteRepo := initLocalRepo(t, "develop")
	dstDir := t.TempDir()

	var logs bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	err := Clone(ctx, "file://"+remoteRepo, &logs, dstDir)
	if err == nil {
		t.Fatal("Clone() succeeded on repo without a main branch; want error")
	}
	// Make sure it failed because git rejected the missing branch, NOT because the git command itself couldn't launch.
	if logs.Len() == 0 {
		t.Errorf("expected git stderr explaining missing branch 'main', got empty logs (err=%v) — did git even execute?", err)
	}
}

func TestClone_RespectsContextCancellation(t *testing.T) {
	remoteRepo := initLocalRepo(t, "main")
	dstDir := t.TempDir()

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // already canceled

	var logs bytes.Buffer
	if err := Clone(ctx, "file://"+remoteRepo, &logs, dstDir); err == nil {
		t.Fatal("Clone() with canceled context returned nil; want error")
	}
}

func TestClone_DoesNotHangOnAuthPrompt(t *testing.T) {
	// Simulates a private repository requesting HTTP Basic auth.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("WWW-Authenticate", `Basic realm="GitHub"`)
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
	}))
	defer srv.Close()

	dstDir := t.TempDir()

	var logs bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := Clone(ctx, srv.URL+"/franzego/private-repo.git", &logs, dstDir)
	if err == nil {
		t.Fatal("Clone() on 401 endpoint succeeded; want error")
	}
	if ctx.Err() == context.DeadlineExceeded {
		t.Fatal("Clone() timed out waiting for interactive credentials — did you set GIT_TERMINAL_PROMPT=0?")
	}
	if logs.Len() == 0 {
		t.Errorf("expected git auth failure output in logs, got empty logs (err=%v) — did git even execute?", err)
	}
}
