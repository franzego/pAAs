package builder

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
)

// DockerfileBuilder builds container images from a root Dockerfile using Docker BuildKit.
type DockerfileBuilder struct {
	binary string
}

// NewDockerfileBuilder creates a DockerfileBuilder targeting the local docker CLI.
func NewDockerfileBuilder() *DockerfileBuilder {
	return &DockerfileBuilder{binary: "docker"}
}

// Build invokes `docker build` (with BuildKit enabled) on srcDir/Dockerfile and
// tags the resulting image as imageTag, streaming stdout/stderr to logs.
func (b *DockerfileBuilder) Build(ctx context.Context, srcDir, imageTag string, logs io.Writer) error {
	if err := validateBuildArgs(srcDir, imageTag); err != nil {
		return err
	}

	dockerfilePath := filepath.Join(srcDir, "Dockerfile")
	cmd := exec.CommandContext(
		ctx,
		b.binary,
		"build",
		"--progress", "plain",
		"-t", imageTag,
		"-f", dockerfilePath,
		srcDir,
	)
	cmd.Env = setEnv(os.Environ(), "DOCKER_BUILDKIT", "1")
	cmd.Stdout = logs
	cmd.Stderr = logs

	if err := cmd.Run(); err != nil {
		slog.Error("docker build failed", "image_tag", imageTag, "src_dir", srcDir, "err", err)
		return fmt.Errorf("docker build failed: %w", err)
	}
	return nil
}
