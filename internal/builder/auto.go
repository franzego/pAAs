package builder

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// AutoBuilder builds images using a root Dockerfile when present, falling back to Railpack otherwise.
type AutoBuilder struct {
	railpack   *RailpackBuilder
	dockerfile *DockerfileBuilder
}

// NewAutoBuilder creates an AutoBuilder backed by RailpackBuilder and DockerfileBuilder.
func NewAutoBuilder(buildkitHost string) *AutoBuilder {
	return &AutoBuilder{
		railpack:   NewRailpackBuilder(buildkitHost),
		dockerfile: NewDockerfileBuilder(),
	}
}

// HasDockerfile reports whether srcDir contains a regular file named Dockerfile at its root.
func HasDockerfile(srcDir string) bool {
	if srcDir == "" {
		return false
	}
	info, err := os.Stat(filepath.Join(srcDir, "Dockerfile"))
	return err == nil && !info.IsDir()
}

// Build detects whether srcDir contains a root Dockerfile and delegates to the matching builder.
func (a *AutoBuilder) Build(ctx context.Context, srcDir, imageTag string, logs io.Writer) error {
	if srcDir == "" {
		return errors.New("source directory is required")
	}

	if HasDockerfile(srcDir) {
		if logs != nil {
			_, _ = io.WriteString(logs, "Dockerfile detected; building with docker build\n")
		}
		return a.dockerfile.Build(ctx, srcDir, imageTag, logs)
	}

	if logs != nil {
		_, _ = io.WriteString(logs, "No Dockerfile detected; building with Railpack\n")
	}
	return a.railpack.Build(ctx, srcDir, imageTag, logs)
}

func validateBuildArgs(srcDir, imageTag string) error {
	if srcDir == "" {
		return errors.New("source directory is required")
	}
	if imageTag == "" || strings.HasPrefix(imageTag, "-") || strings.ContainsAny(imageTag, " \t\r\n") {
		return fmt.Errorf("invalid image tag %q", imageTag)
	}
	return nil
}
