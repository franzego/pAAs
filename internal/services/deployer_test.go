package services

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/franzego/paas/internal/db"
	"github.com/franzego/paas/internal/docker"
	"github.com/franzego/paas/internal/repo"
)

type fakeContainer struct {
	id        string
	name      string
	hostPort  int
	running   bool
	exitCode  int
	stoppedAt time.Time
}

type fakeDockerRunner struct {
	mu           sync.Mutex
	nextPort     int
	containers   map[string]*fakeContainer
	stoppedOrder []string
}

func newFakeDockerRunner() *fakeDockerRunner {
	return &fakeDockerRunner{
		nextPort:   30000,
		containers: make(map[string]*fakeContainer),
	}
}

func (f *fakeDockerRunner) Start(ctx context.Context, imageTag, containerName string, env []string) (docker.ContainerInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextPort++
	id := fmt.Sprintf("cid-%d", f.nextPort)
	fc := &fakeContainer{
		id:       id,
		name:     containerName,
		hostPort: f.nextPort,
		running:  true,
	}
	f.containers[id] = fc
	return docker.ContainerInfo{
		ID:       id,
		Name:     containerName,
		HostPort: fc.hostPort,
	}, nil
}

func (f *fakeDockerRunner) IsRunning(ctx context.Context, containerID string) (bool, int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fc, ok := f.containers[containerID]
	if !ok {
		return false, -1, nil
	}
	return fc.running, fc.exitCode, nil
}

func (f *fakeDockerRunner) StopAndRemove(ctx context.Context, containerID string, graceTimeout time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if fc, ok := f.containers[containerID]; ok {
		fc.running = false
		fc.stoppedAt = time.Now()
	}
	f.stoppedOrder = append(f.stoppedOrder, containerID)
	return nil
}

func (f *fakeDockerRunner) crash(containerID string, exitCode int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if fc, ok := f.containers[containerID]; ok {
		fc.running = false
		fc.exitCode = exitCode
	}
}

func (f *fakeDockerRunner) wasStopped(containerID string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, id := range f.stoppedOrder {
		if id == containerID {
			return true
		}
	}
	return false
}

func (f *fakeDockerRunner) stoppedAt(containerID string) time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	if fc, ok := f.containers[containerID]; ok {
		return fc.stoppedAt
	}
	return time.Time{}
}

type fakeRouter struct {
	mu      sync.Mutex
	routes  map[string]string
	history []string
}

func newFakeRouter() *fakeRouter {
	return &fakeRouter{routes: make(map[string]string)}
}

func (r *fakeRouter) SetRoute(ctx context.Context, domain, upstream string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.routes[domain] = upstream
	r.history = append(r.history, upstream)
	return nil
}

func (r *fakeRouter) currentUpstream(domain string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.routes[domain]
}

func newTestDeployer(t *testing.T, timings Timings) (*Deployer, *repo.Store, *fakeDockerRunner, *fakeRouter) {
	t.Helper()
	conn, err := db.Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	store := repo.NewStore(conn)
	runner := newFakeDockerRunner()
	router := newFakeRouter()

	d := NewDeployer(store, "localhost").
		WithCloneFunc(func(ctx context.Context, repoURL string, logs io.Writer, dstDir string) error {
			return nil
		}).
		WithBuildFunc(func(ctx context.Context, srcDir, imageTag string, logs io.Writer) error {
			return nil
		}).
		WithDockerRunner(runner).
		WithIngressRouter(router).
		WithHealthCheckFunc(func(ctx context.Context, hostPort int) error {
			return nil
		}).
		WithTimings(timings)

	t.Cleanup(d.Shutdown)
	return d, store, runner, router
}

func waitDepStatus(t *testing.T, store *repo.Store, id, want string) repo.Deployment {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		dep, err := store.GetDeployment(context.Background(), id)
		if err == nil && dep.Status == want {
			return dep
		}
		time.Sleep(10 * time.Millisecond)
	}
	dep, _ := store.GetDeployment(context.Background(), id)
	t.Fatalf("timed out waiting for deployment %s to reach %q (got %q, err=%q)", id, want, dep.Status, dep.ErrorMessage)
	return repo.Deployment{}
}

func waitCondition(t *testing.T, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for condition: %s", desc)
}

func TestDeployer_HealthCheckTimeoutPreservesOldLive(t *testing.T) {
	d, store, runner, router := newTestDeployer(t, Timings{
		HealthTimeout:     120 * time.Millisecond,
		HealthInterval:    20 * time.Millisecond,
		DrainFloor:        20 * time.Millisecond,
		StopGraceTimeout:  time.Second,
		SoakDuration:      500 * time.Millisecond,
		SoakInterval:      20 * time.Millisecond,
		SoakFailThreshold: 2,
	})

	// Deploy v1 cleanly.
	res1, err := d.StartDeploy(context.Background(), "https://github.com/franzego/myapp")
	if err != nil {
		t.Fatalf("StartDeploy v1: %v", err)
	}
	dep1 := waitDepStatus(t, store, res1.DeploymentID, "live")
	v1Upstream := fmt.Sprintf("%s:8080", dep1.ContainerName)
	if got := router.currentUpstream(res1.Domain); got != v1Upstream {
		t.Fatalf("caddy upstream = %q, want %q", got, v1Upstream)
	}

	// Make health check fail for v2 (different hostPort than v1).
	d.WithHealthCheckFunc(func(ctx context.Context, hostPort int) error {
		if hostPort == dep1.HostPort {
			return nil
		}
		return errors.New("connection refused")
	})

	res2, err := d.StartDeploy(context.Background(), "https://github.com/franzego/myapp")
	if err != nil {
		t.Fatalf("StartDeploy v2: %v", err)
	}
	dep2 := waitDepStatus(t, store, res2.DeploymentID, "failed")

	// v2's unhealthy container must be cleaned up.
	waitCondition(t, "v2 container stopped", func() bool { return runner.wasStopped(dep2.ContainerID) })

	// v1 must remain live and Caddy must still route to v1!
	dep1Now, err := store.GetDeployment(context.Background(), dep1.ID)
	if err != nil {
		t.Fatalf("GetDeployment v1: %v", err)
	}
	if dep1Now.Status != "live" {
		t.Fatalf("v1 status = %q, want live", dep1Now.Status)
	}
	if got := router.currentUpstream(res1.Domain); got != v1Upstream {
		t.Fatalf("caddy upstream = %q, want %q (v1 untouched)", got, v1Upstream)
	}
	if runner.wasStopped(dep1.ContainerID) {
		t.Fatal("v1 container was stopped despite v2 failing health check")
	}
}

func TestDeployer_ContainerCrashFailsHealthCheckFast(t *testing.T) {
	d, store, runner, _ := newTestDeployer(t, Timings{
		HealthTimeout:  5 * time.Second, // intentionally long; crash must abort fast
		HealthInterval: 20 * time.Millisecond,
	})

	d.WithHealthCheckFunc(func(ctx context.Context, hostPort int) error {
		// Crash the container immediately on first probe attempt.
		runner.mu.Lock()
		for id, c := range runner.containers {
			if c.hostPort == hostPort {
				c.running = false
				c.exitCode = 1
				_ = id
			}
		}
		runner.mu.Unlock()
		return errors.New("connection refused")
	})

	start := time.Now()
	res, err := d.StartDeploy(context.Background(), "https://github.com/franzego/crashy")
	if err != nil {
		t.Fatalf("StartDeploy: %v", err)
	}
	dep := waitDepStatus(t, store, res.DeploymentID, "failed")
	if time.Since(start) > 2*time.Second {
		t.Fatalf("crash detection took %s; expected fast fail well under 5s HealthTimeout", time.Since(start))
	}
	if dep.ErrorMessage == "" {
		t.Fatal("expected error message explaining container exit")
	}
}

func TestDeployer_SoakPeriodKeepsStandbyThenTerminatesAfterDrain(t *testing.T) {
	d, store, runner, router := newTestDeployer(t, Timings{
		HealthTimeout:     time.Second,
		HealthInterval:    15 * time.Millisecond,
		DrainFloor:        40 * time.Millisecond,
		StopGraceTimeout:  time.Second,
		SoakDuration:      150 * time.Millisecond,
		SoakInterval:      25 * time.Millisecond,
		SoakFailThreshold: 3,
	})

	// Deploy v1.
	res1, err := d.StartDeploy(context.Background(), "https://github.com/franzego/soakapp")
	if err != nil {
		t.Fatalf("StartDeploy v1: %v", err)
	}
	dep1 := waitDepStatus(t, store, res1.DeploymentID, "live")

	// Deploy v2 -> cuts over to v2, moves v1 to standby.
	res2, err := d.StartDeploy(context.Background(), "https://github.com/franzego/soakapp")
	if err != nil {
		t.Fatalf("StartDeploy v2: %v", err)
	}
	dep2 := waitDepStatus(t, store, res2.DeploymentID, "live")

	// Immediately after cutover, v1 should be in standby and NOT yet terminated.
	dep1Standby, err := store.GetDeployment(context.Background(), dep1.ID)
	if err != nil {
		t.Fatalf("GetDeployment v1: %v", err)
	}
	if dep1Standby.Status != "standby" {
		t.Fatalf("v1 status after cutover = %q, want standby", dep1Standby.Status)
	}
	if runner.wasStopped(dep1.ContainerID) {
		t.Fatal("v1 container was stopped immediately before soak period completed")
	}
	if got := router.currentUpstream(res1.Domain); got != fmt.Sprintf("%s:8080", dep2.ContainerName) {
		t.Fatalf("caddy upstream = %q, want v2", got)
	}

	// After soak finishes, v1 must transition to stopped and be SIGTERM'd.
	waitDepStatus(t, store, dep1.ID, "stopped")
	waitCondition(t, "v1 stopped after soak", func() bool { return runner.wasStopped(dep1.ContainerID) })
}

func TestDeployer_AutoRollbackDuringSoak(t *testing.T) {
	t.Run("container crash", func(t *testing.T) {
		d, store, runner, router := newTestDeployer(t, Timings{
			HealthTimeout:     time.Second,
			HealthInterval:    15 * time.Millisecond,
			DrainFloor:        20 * time.Millisecond,
			StopGraceTimeout:  time.Second,
			SoakDuration:      5 * time.Second,
			SoakInterval:      25 * time.Millisecond,
			SoakFailThreshold: 3,
		})

		res1, _ := d.StartDeploy(context.Background(), "https://github.com/franzego/rollbackapp")
		dep1 := waitDepStatus(t, store, res1.DeploymentID, "live")

		res2, _ := d.StartDeploy(context.Background(), "https://github.com/franzego/rollbackapp")
		dep2 := waitDepStatus(t, store, res2.DeploymentID, "live")
		waitDepStatus(t, store, dep1.ID, "standby")

		runner.crash(dep2.ContainerID, 137)

		waitDepStatus(t, store, dep2.ID, "failed")
		waitDepStatus(t, store, dep1.ID, "live")
		waitCondition(t, "caddy rolled back to v1", func() bool {
			return router.currentUpstream(res1.Domain) == fmt.Sprintf("%s:8080", dep1.ContainerName)
		})
		waitCondition(t, "crashed v2 cleaned up", func() bool { return runner.wasStopped(dep2.ContainerID) })
		if runner.wasStopped(dep1.ContainerID) {
			t.Fatal("v1 container should still be running after rollback")
		}
	})

	t.Run("consecutive health failures", func(t *testing.T) {
		d, store, runner, router := newTestDeployer(t, Timings{
			HealthTimeout:     time.Second,
			HealthInterval:    15 * time.Millisecond,
			DrainFloor:        20 * time.Millisecond,
			StopGraceTimeout:  time.Second,
			SoakDuration:      5 * time.Second,
			SoakInterval:      20 * time.Millisecond,
			SoakFailThreshold: 2,
		})

		var failV2 atomic.Bool
		var v2Port atomic.Int64
		d.WithHealthCheckFunc(func(ctx context.Context, hostPort int) error {
			if failV2.Load() && int64(hostPort) == v2Port.Load() {
				return errors.New("unhealthy HTTP status 503")
			}
			return nil
		})

		res1, _ := d.StartDeploy(context.Background(), "https://github.com/franzego/flakyapp")
		dep1 := waitDepStatus(t, store, res1.DeploymentID, "live")

		res2, _ := d.StartDeploy(context.Background(), "https://github.com/franzego/flakyapp")
		dep2 := waitDepStatus(t, store, res2.DeploymentID, "live")
		v2Port.Store(int64(dep2.HostPort))

		failV2.Store(true)

		waitDepStatus(t, store, dep2.ID, "failed")
		waitDepStatus(t, store, dep1.ID, "live")
		waitCondition(t, "caddy rolled back to v1", func() bool {
			return router.currentUpstream(res1.Domain) == fmt.Sprintf("%s:8080", dep1.ContainerName)
		})
		waitCondition(t, "unhealthy v2 stopped", func() bool { return runner.wasStopped(dep2.ContainerID) })
	})
}

func TestDeployer_ThirdPushEvictsOldStandbyAfterDrain(t *testing.T) {
	drainFloor := 80 * time.Millisecond
	d, store, runner, router := newTestDeployer(t, Timings{
		HealthTimeout:     time.Second,
		HealthInterval:    15 * time.Millisecond,
		DrainFloor:        drainFloor,
		StopGraceTimeout:  time.Second,
		SoakDuration:      5 * time.Second, // long soak so v3 arrives during v1's soak
		SoakInterval:      50 * time.Millisecond,
		SoakFailThreshold: 3,
	})

	res1, _ := d.StartDeploy(context.Background(), "https://github.com/franzego/evictapp")
	dep1 := waitDepStatus(t, store, res1.DeploymentID, "live")

	res2, _ := d.StartDeploy(context.Background(), "https://github.com/franzego/evictapp")
	dep2 := waitDepStatus(t, store, res2.DeploymentID, "live")
	dep1Standby := waitDepStatus(t, store, dep1.ID, "standby")
	cutoverTime := dep1Standby.CutoverAt

	// Immediately deploy v3 during v1's soak period.
	res3, _ := d.StartDeploy(context.Background(), "https://github.com/franzego/evictapp")
	dep3 := waitDepStatus(t, store, res3.DeploymentID, "live")

	// v2 becomes new standby, v1 is marked stopped and terminated only after drainFloor.
	waitDepStatus(t, store, dep2.ID, "standby")
	waitDepStatus(t, store, dep1.ID, "stopped")
	waitCondition(t, "evicted v1 stopped", func() bool { return runner.wasStopped(dep1.ContainerID) })

	if stoppedAt := runner.stoppedAt(dep1.ContainerID); !cutoverTime.IsZero() && stoppedAt.Before(cutoverTime.Add(drainFloor-25*time.Millisecond)) {
		t.Fatalf("v1 stopped too early (cutover=%v, stopped=%v, drainFloor=%v)", cutoverTime, stoppedAt, drainFloor)
	}
	if got := router.currentUpstream(res1.Domain); got != fmt.Sprintf("%s:8080", dep3.ContainerName) {
		t.Fatalf("caddy upstream = %q, want v3", got)
	}
}
