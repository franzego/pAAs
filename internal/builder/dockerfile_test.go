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

func writeFakeBinary(t *testing.T, name, script string) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(bin, []byte("#!/bin/sh\n"+script), 0o755); err != nil {
		t.Fatalf("write fake %s: %v", name, err)
	}
	return bin
}

func TestAutoBuilder_UsesDockerfileWhenPresent(t *testing.T) {
	srcDir := t.TempDir()
	dockerfilePath := filepath.Join(srcDir, "Dockerfile")
	if err := os.WriteFile(dockerfilePath, []byte("FROM scratch\n"), 0o644); err != nil {
		t.Fatalf("write Dockerfile: %v", err)
	}

	ab := NewAutoBuilder("docker-container://paas-buildkit")
	ab.dockerfile.binary = writeFakeBinary(t, "docker", `
echo "DOCKER_ARGS:$*"
echo "DOCKER_BUILDKIT:$DOCKER_BUILDKIT"
`)
	ab.railpack.binary = writeFakeBinary(t, "railpack", `
echo "RAILPACK_SHOULD_NOT_RUN" >&2
exit 99
`)

	var logs bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := ab.Build(ctx, srcDir, "paas/my-app:dep-1", &logs); err != nil {
		t.Fatalf("Build() unexpected error: %v\nlogs:\n%s", err, logs.String())
	}

	out := logs.String()
	wantArgs := "DOCKER_ARGS:build --progress plain -t paas/my-app:dep-1 -f " + dockerfilePath + " " + srcDir
	if !strings.Contains(out, "Dockerfile detected") {
		t.Errorf("logs missing Dockerfile detection message\ngot:\n%s", out)
	}
	if !strings.Contains(out, wantArgs) {
		t.Errorf("logs missing expected args %q\ngot:\n%s", wantArgs, out)
	}
	if !strings.Contains(out, "DOCKER_BUILDKIT:1") {
		t.Errorf("logs missing DOCKER_BUILDKIT=1\ngot:\n%s", out)
	}
	if strings.Contains(out, "RAILPACK_SHOULD_NOT_RUN") {
		t.Errorf("railpack should not have been invoked when Dockerfile exists\ngot:\n%s", out)
	}
}

func TestAutoBuilder_UsesRailpackWithoutDockerfile(t *testing.T) {
	srcDir := t.TempDir()
	// A directory named Dockerfile must not trigger Dockerfile builds.
	if err := os.Mkdir(filepath.Join(srcDir, "Dockerfile"), 0o755); err != nil {
		t.Fatalf("mkdir Dockerfile: %v", err)
	}

	ab := NewAutoBuilder("docker-container://paas-buildkit")
	ab.dockerfile.binary = writeFakeBinary(t, "docker", `
echo "DOCKER_SHOULD_NOT_RUN" >&2
exit 99
`)
	ab.railpack.binary = writeFakeBinary(t, "railpack", `
echo "RAILPACK_ARGS:$*"
`)

	var logs bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := ab.Build(ctx, srcDir, "paas/my-app:dep-2", &logs); err != nil {
		t.Fatalf("Build() unexpected error: %v\nlogs:\n%s", err, logs.String())
	}

	out := logs.String()
	if !strings.Contains(out, "No Dockerfile detected") {
		t.Errorf("logs missing Railpack fallback message\ngot:\n%s", out)
	}
	if !strings.Contains(out, "RAILPACK_ARGS:build --name paas/my-app:dep-2 --progress plain --show-plan "+srcDir) {
		t.Errorf("logs missing expected railpack args\ngot:\n%s", out)
	}
	if strings.Contains(out, "DOCKER_SHOULD_NOT_RUN") {
		t.Errorf("docker should not have been invoked without a Dockerfile\ngot:\n%s", out)
	}
}

func TestDockerfileBuilder_ValidationAndFailure(t *testing.T) {
	b := NewDockerfileBuilder()
	var logs bytes.Buffer

	if err := b.Build(context.Background(), "/tmp/src", "--tag=evil", &logs); err == nil {
		t.Fatal("expected error for flag-like imageTag, got nil")
	}

	b.binary = writeFakeBinary(t, "docker", `
echo "syntax error in Dockerfile" >&2
exit 1
`)
	logs.Reset()
	if err := b.Build(context.Background(), t.TempDir(), "paas/app:1", &logs); err == nil {
		t.Fatal("expected error on non-zero docker exit, got nil")
	}
	if !strings.Contains(logs.String(), "syntax error in Dockerfile") {
		t.Errorf("expected stderr output in logs, got %q", logs.String())
	}
}
