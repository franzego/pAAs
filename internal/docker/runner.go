package docker

import (
	"context"
	"fmt"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
)

const (
	DefaultNetworkName   = "paas-net"
	DefaultContainerPort = 8080
)

// ContainerInfo describes a started container and its host-accessible loopback health port.
type ContainerInfo struct {
	ID       string
	Name     string
	HostPort int
}

// Runner manages the container lifecycle for deployments.
type Runner interface {
	Start(ctx context.Context, imageTag, containerName string, env []string) (ContainerInfo, error)
	IsRunning(ctx context.Context, containerID string) (running bool, exitCode int, err error)
	StopAndRemove(ctx context.Context, containerID string, graceTimeout time.Duration) error
}

type DockerRunner struct {
	cli         *client.Client
	networkName string
}

// NewDockerRunner creates a DockerRunner connected via Docker's standard environment settings.
func NewDockerRunner(networkName string) (*DockerRunner, error) {
	if networkName == "" {
		networkName = os.Getenv("PAAS_DOCKER_NETWORK")
	}
	if networkName == "" {
		networkName = DefaultNetworkName
	}

	cli, err := client.New(client.FromEnv)
	if err != nil {
		return nil, fmt.Errorf("create docker client: %w", err)
	}
	return &DockerRunner{
		cli:         cli,
		networkName: networkName,
	}, nil
}

// Close releases the underlying Docker client resources.
func (r *DockerRunner) Close() error {
	return r.cli.Close()
}

// Start creates and starts a container from imageTag attached to the PaaS bridge network
// and bound to an ephemeral 127.0.0.1 host port for host-side health checks.
func (r *DockerRunner) Start(ctx context.Context, imageTag, containerName string, env []string) (ContainerInfo, error) {
	if imageTag == "" {
		return ContainerInfo{}, fmt.Errorf("image tag is required")
	}
	if containerName == "" {
		return ContainerInfo{}, fmt.Errorf("container name is required")
	}

	containerPort, err := network.ParsePort(fmt.Sprintf("%d/tcp", DefaultContainerPort))
	if err != nil {
		return ContainerInfo{}, fmt.Errorf("parse container port: %w", err)
	}

	containerEnv := ensurePortEnv(env, DefaultContainerPort)

	createRes, err := r.cli.ContainerCreate(ctx, client.ContainerCreateOptions{
		Name: containerName,
		Config: &container.Config{
			Image:        imageTag,
			Env:          containerEnv,
			ExposedPorts: network.PortSet{containerPort: struct{}{}},
			Labels: map[string]string{
				"paas.managed": "true",
			},
		},
		HostConfig: &container.HostConfig{
			PortBindings: network.PortMap{
				containerPort: []network.PortBinding{
					{
						HostIP:   netip.MustParseAddr("127.0.0.1"),
						HostPort: "", // let Docker pick a free ephemeral loopback port
					},
				},
			},
			RestartPolicy: container.RestartPolicy{Name: container.RestartPolicyDisabled},
		},
		NetworkingConfig: &network.NetworkingConfig{
			EndpointsConfig: map[string]*network.EndpointSettings{
				r.networkName: {},
			},
		},
	})
	if err != nil {
		return ContainerInfo{}, fmt.Errorf("create container %q: %w", containerName, err)
	}

	containerID := createRes.ID
	cleanup := func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = r.cli.ContainerRemove(cleanupCtx, containerID, client.ContainerRemoveOptions{
			Force:         true,
			RemoveVolumes: true,
		})
	}

	if _, err := r.cli.ContainerStart(ctx, containerID, client.ContainerStartOptions{}); err != nil {
		cleanup()
		return ContainerInfo{}, fmt.Errorf("start container %q: %w", containerName, err)
	}

	inspectRes, err := r.cli.ContainerInspect(ctx, containerID, client.ContainerInspectOptions{})
	if err != nil {
		cleanup()
		return ContainerInfo{}, fmt.Errorf("inspect container %q: %w", containerName, err)
	}

	hostPort, err := extractHostPort(inspectRes.Container.NetworkSettings, containerPort)
	if err != nil {
		cleanup()
		return ContainerInfo{}, fmt.Errorf("resolve host port for %q: %w", containerName, err)
	}

	return ContainerInfo{
		ID:       containerID,
		Name:     containerName,
		HostPort: hostPort,
	}, nil
}

// IsRunning reports whether the container is currently running and its last exit code.
func (r *DockerRunner) IsRunning(ctx context.Context, containerID string) (bool, int, error) {
	inspectRes, err := r.cli.ContainerInspect(ctx, containerID, client.ContainerInspectOptions{})
	if err != nil {
		if errdefs.IsNotFound(err) {
			return false, -1, nil
		}
		return false, 0, fmt.Errorf("inspect container %s: %w", containerID, err)
	}
	if inspectRes.Container.State == nil {
		return false, 0, nil
	}
	return inspectRes.Container.State.Running, inspectRes.Container.State.ExitCode, nil
}

// StopAndRemove sends SIGTERM to the container, waits up to graceTimeout for a
// graceful shutdown (before Docker falls back to SIGKILL), and removes it.
func (r *DockerRunner) StopAndRemove(ctx context.Context, containerID string, graceTimeout time.Duration) error {
	if containerID == "" {
		return nil
	}

	secs := int(graceTimeout.Seconds())
	if secs < 1 {
		secs = 1
	}

	if _, err := r.cli.ContainerStop(ctx, containerID, client.ContainerStopOptions{
		Signal:  "SIGTERM",
		Timeout: &secs,
	}); err != nil && !errdefs.IsNotFound(err) {
		return fmt.Errorf("stop container %s: %w", containerID, err)
	}

	if _, err := r.cli.ContainerRemove(ctx, containerID, client.ContainerRemoveOptions{
		Force:         true,
		RemoveVolumes: true,
	}); err != nil && !errdefs.IsNotFound(err) {
		return fmt.Errorf("remove container %s: %w", containerID, err)
	}
	return nil
}

func ensurePortEnv(env []string, port int) []string {
	out := make([]string, 0, len(env)+1)
	hasPort := false
	for _, entry := range env {
		if strings.HasPrefix(entry, "PORT=") {
			hasPort = true
		}
		out = append(out, entry)
	}
	if !hasPort {
		out = append(out, fmt.Sprintf("PORT=%d", port))
	}
	return out
}

func extractHostPort(ns *container.NetworkSettings, port network.Port) (int, error) {
	if ns == nil {
		return 0, fmt.Errorf("missing network settings")
	}
	bindings := ns.Ports[port]
	if len(bindings) == 0 {
		return 0, fmt.Errorf("no host port binding for %s", port)
	}
	p, err := strconv.Atoi(bindings[0].HostPort)
	if err != nil {
		return 0, fmt.Errorf("parse host port %q: %w", bindings[0].HostPort, err)
	}
	return p, nil
}
