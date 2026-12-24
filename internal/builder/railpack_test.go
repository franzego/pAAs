package builder

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeFakeRailpack(t *testing.T, script string) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "railpack")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\n"+script), 0o755); err != nil {
		t.Fatalf("write fake railpack: %v", err)
	}
	return bin
}

func TestRailpackBuilder_Validation(t *testing.T) {
	b := NewRailpackBuilder("docker-container://test-bk")
	var logs bytes.Buffer

	cases := []struct {
		name     string
		srcDir   string
		imageTag string
	}{
		{"empty srcDir", "", "paas/app:123"},
		{"empty imageTag", "/tmp/src", ""},
		{"flag-like imageTag", "/tmp/src", "--output=evil"},
		{"whitespace in imageTag", "/tmp/src", "paas/app:1 2"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := b.Build(context.Background(), tc.srcDir, tc.imageTag, &logs); err == nil {
				t.Fatalf("Build(%q, %q) = nil, want error", tc.srcDir, tc.imageTag)
			}
		})
	}
}

func TestRailpackBuilder_BuildSuccessAndArgs(t *testing.T) {
	srcDir := t.TempDir()
	fakeBin := writeFakeRailpack(t, `
echo "ARGS:$*"
echo "BK:$BUILDKIT_HOST"
echo "stderr line" >&2
`)

	t.Setenv("BUILDKIT_HOST", "docker-container://old-value")

	b := NewRailpackBuilder("docker-container://paas-buildkit")
	b.binary = fakeBin

	var logs bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := b.Build(ctx, srcDir, "paas/my-app:dep-123", &logs)
	if err != nil {
		t.Fatalf("Build() unexpected error: %v\nlogs:\n%s", err, logs.String())
	}

	out := logs.String()
	wantArgs := "ARGS:build --name paas/my-app:dep-123 --progress plain --show-plan " + srcDir
	if !strings.Contains(out, wantArgs) {
		t.Errorf("logs missing expected args %q\ngot:\n%s", wantArgs, out)
	}
	if !strings.Contains(out, "BK:docker-container://paas-buildkit") {
		t.Errorf("logs missing expected BUILDKIT_HOST\ngot:\n%s", out)
	}
	if !strings.Contains(out, "stderr line") {
		t.Errorf("logs missing stderr output\ngot:\n%s", out)
	}
}

func TestRailpackBuilder_BuildFailure(t *testing.T) {
	fakeBin := writeFakeRailpack(t, `
echo "no provider detected" >&2
exit 1
`)
	b := NewRailpackBuilder("")
	b.binary = fakeBin

	var logs bytes.Buffer
	err := b.Build(context.Background(), t.TempDir(), "paas/app:1", &logs)
	if err == nil {
		t.Fatal("Build() succeeded on exit 1; want error")
	}
	if !strings.Contains(logs.String(), "no provider detected") {
		t.Errorf("expected error output in logs, got %q", logs.String())
	}
}

func TestRailpackBuilder_RespectsContextCancellation(t *testing.T) {
	fakeBin := writeFakeRailpack(t, `sleep 10`)
	b := NewRailpackBuilder("")
	b.binary = fakeBin

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var logs bytes.Buffer
	if err := b.Build(ctx, t.TempDir(), "paas/app:1", &logs); err == nil {
		t.Fatal("Build() with canceled context returned nil; want error")
	}
}

func TestNewRailpackBuilder_DefaultAndEnvHost(t *testing.T) {
	t.Setenv("BUILDKIT_HOST", "")
	b := NewRailpackBuilder("")
	if b.buildkitHost != DefaultBuildkitHost {
		t.Fatalf("buildkitHost = %q, want %q", b.buildkitHost, DefaultBuildkitHost)
	}

	t.Setenv("BUILDKIT_HOST", "tcp://127.0.0.1:1234")
	b = NewRailpackBuilder("")
	if b.buildkitHost != "tcp://127.0.0.1:1234" {
		t.Fatalf("buildkitHost = %q, want %q", b.buildkitHost, "tcp://127.0.0.1:1234")
	}
}
