package builder

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strings"
)

const DefaultBuildkitHost = "docker-container://paas-buildkit"

type RailpackBuilder struct {
	buildkitHost string
	binary       string
}

func NewRailpackBuilder(buildkitHost string) *RailpackBuilder {
	if buildkitHost == "" {
		buildkitHost = os.Getenv("BUILDKIT_HOST")
	}
	if buildkitHost == "" {
		buildkitHost = DefaultBuildkitHost
	}
	return &RailpackBuilder{
		buildkitHost: buildkitHost,
		binary:       "railpack",
	}
}

// Build invokes `railpack build` on srcDir and loads the resulting image into
// the local Docker daemon tagged as imageTag, streaming stdout/stderr to logs.
func (b *RailpackBuilder) Build(ctx context.Context, srcDir, imageTag string, logs io.Writer) error {
	if err := validateBuildArgs(srcDir, imageTag); err != nil {
		return err
	}

	cmd := exec.CommandContext(
		ctx,
		b.binary,
		"build",
		"--name", imageTag,
		"--progress", "plain",
		"--show-plan",
		srcDir,
	)
	cmd.Env = setEnv(os.Environ(), "BUILDKIT_HOST", b.buildkitHost)
	cmd.Stdout = logs
	cmd.Stderr = logs

	if err := cmd.Run(); err != nil {
		slog.Error("railpack build failed", "image_tag", imageTag, "src_dir", srcDir, "err", err)
		return fmt.Errorf("railpack build failed: %w", err)
	}
	return nil
}

// setEnv returns a copy of env with key=val set, replacing any existing entry for key.
func setEnv(env []string, key, val string) []string {
	prefix := key + "="
	out := make([]string, 0, len(env)+1)
	for _, entry := range env {
		if !strings.HasPrefix(entry, prefix) {
			out = append(out, entry)
		}
	}
	return append(out, prefix+val)
}
