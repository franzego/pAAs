package services

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/franzego/paas/internal"
	"github.com/franzego/paas/internal/builder"
	"github.com/franzego/paas/internal/docker"
	"github.com/franzego/paas/internal/ingress"
	"github.com/franzego/paas/internal/logs"
	"github.com/franzego/paas/internal/repo"
)

var (
	ErrInvalidRepoURL = errors.New("invalid repo_url")

	nonDNSChars = regexp.MustCompile(`[^a-z0-9-]+`)
	multiDash   = regexp.MustCompile(`-+`)
)

// Timings configures timeouts and intervals for the deploy, health check, drain, and soak phases. It could probably be cleaner.
type Timings struct {
	DeployTimeout     time.Duration
	HealthTimeout     time.Duration
	HealthInterval    time.Duration
	DrainFloor        time.Duration
	StopGraceTimeout  time.Duration
	SoakDuration      time.Duration
	SoakInterval      time.Duration
	SoakFailThreshold int
}

// DefaultTimings returns the production defaults (30s health check, 15s drain, 2m soak).
func DefaultTimings() Timings {
	return Timings{
		DeployTimeout:     10 * time.Minute,
		HealthTimeout:     30 * time.Second,
		HealthInterval:    500 * time.Millisecond,
		DrainFloor:        15 * time.Second,
		StopGraceTimeout:  15 * time.Second,
		SoakDuration:      2 * time.Minute,
		SoakInterval:      5 * time.Second,
		SoakFailThreshold: 3,
	}
}

type (
	CloneFunc       func(ctx context.Context, repoURL string, logs io.Writer, dstDir string) error
	BuildFunc       func(ctx context.Context, srcDir, imageTag string, logs io.Writer) error
	HealthCheckFunc func(ctx context.Context, hostPort int) error
)

type DeployResult struct {
	DeploymentID string
	ServiceID    string
	Domain       string
	Status       string
}

type serviceState struct {
	workerRunning bool
	dirty         bool

	cutoverMu  sync.Mutex
	soakMu     sync.Mutex
	soakCancel context.CancelFunc
}

type Deployer struct {
	store      *repo.Store
	baseDomain string
	timings    Timings
	logHub     *logs.Hub

	cloneFn       CloneFunc
	buildFn       BuildFunc
	runner        docker.Runner
	router        ingress.Router
	healthCheckFn HealthCheckFunc

	rootCtx    context.Context
	rootCancel context.CancelFunc
	wg         sync.WaitGroup

	mu       sync.Mutex
	services map[string]*serviceState
}

func NewDeployer(store *repo.Store, baseDomain string) *Deployer {
	if baseDomain == "" {
		baseDomain = "localhost"
	}
	ab := builder.NewAutoBuilder("")
	rootCtx, rootCancel := context.WithCancel(context.Background())

	return &Deployer{
		store:         store,
		baseDomain:    baseDomain,
		timings:       DefaultTimings(),
		logHub:        logs.NewHub(),
		cloneFn:       internal.Clone,
		buildFn:       ab.Build,
		healthCheckFn: defaultHTTPHealthCheck,
		rootCtx:       rootCtx,
		rootCancel:    rootCancel,
		services:      make(map[string]*serviceState),
	}
}

// LogHub returns the deployment log hub used for SSE streaming.
func (d *Deployer) LogHub() *logs.Hub {
	return d.logHub
}

// GetDeployment fetches a deployment record by ID.
func (d *Deployer) GetDeployment(ctx context.Context, deploymentID string) (repo.Deployment, error) {
	return d.store.GetDeployment(ctx, deploymentID)
}

// WithCloneFunc overrides the git clone implementation (useful for testing).
func (d *Deployer) WithCloneFunc(fn CloneFunc) *Deployer {
	d.cloneFn = fn
	return d
}

// WithBuildFunc overrides the image build implementation (useful for testing).
func (d *Deployer) WithBuildFunc(fn BuildFunc) *Deployer {
	d.buildFn = fn
	return d
}

// WithDockerRunner sets the container lifecycle runner.
func (d *Deployer) WithDockerRunner(r docker.Runner) *Deployer {
	d.runner = r
	return d
}

// WithIngressRouter sets the ingress router (Caddy Admin API client).
func (d *Deployer) WithIngressRouter(r ingress.Router) *Deployer {
	d.router = r
	return d
}

// WithHealthCheckFunc overrides the HTTP health check probe (useful for testing).
func (d *Deployer) WithHealthCheckFunc(fn HealthCheckFunc) *Deployer {
	d.healthCheckFn = fn
	return d
}

// WithTimings overrides any non-zero timing fields.
func (d *Deployer) WithTimings(t Timings) *Deployer {
	if t.DeployTimeout > 0 {
		d.timings.DeployTimeout = t.DeployTimeout
	}
	if t.HealthTimeout > 0 {
		d.timings.HealthTimeout = t.HealthTimeout
	}
	if t.HealthInterval > 0 {
		d.timings.HealthInterval = t.HealthInterval
	}
	if t.DrainFloor > 0 {
		d.timings.DrainFloor = t.DrainFloor
	}
	if t.StopGraceTimeout > 0 {
		d.timings.StopGraceTimeout = t.StopGraceTimeout
	}
	if t.SoakDuration > 0 {
		d.timings.SoakDuration = t.SoakDuration
	}
	if t.SoakInterval > 0 {
		d.timings.SoakInterval = t.SoakInterval
	}
	if t.SoakFailThreshold > 0 {
		d.timings.SoakFailThreshold = t.SoakFailThreshold
	}
	return d
}

// Shutdown cancels background workers and soak watchers and waits for them to exit.
func (d *Deployer) Shutdown() {
	d.rootCancel()
	d.wg.Wait()
}

// StartDeploy validates the repo URL, resolves or creates its service,
// enqueues a deployment (coalescing any unstarted queued deploy), and wakes the
// per-service worker so deployments execute strictly one at a time. It is bascically the engine of the whole thing.
func (d *Deployer) StartDeploy(ctx context.Context, rawRepoURL string) (DeployResult, error) {
	info, err := internal.ParseRepoURL(rawRepoURL)
	if err != nil {
		return DeployResult{}, &ServiceError{
			Status:  http.StatusBadRequest,
			Message: fmt.Sprintf("%v: %v", ErrInvalidRepoURL, err),
			Err:     ErrInvalidRepoURL,
		}
	}

	slug := sanitizeDNSLabel(info.Repo)
	domain := fmt.Sprintf("%s.%s", slug, d.baseDomain)

	svc, err := d.store.FindOrCreateService(ctx, slug, info.CanonicalURL, domain)
	if err != nil {
		if errors.Is(err, repo.ErrServiceConflict) {
			return DeployResult{}, &ServiceError{
				Status:  http.StatusConflict,
				Message: err.Error(),
				Err:     err,
			}
		}
		return DeployResult{}, &ServiceError{
			Status:  http.StatusInternalServerError,
			Message: "failed to start deployment",
			Err:     err,
		}
	}

	dep, supersededID, err := d.store.EnqueueDeployment(ctx, svc.ID)
	if err != nil {
		if errors.Is(err, repo.ErrDeploymentInFlight) {
			return DeployResult{}, &ServiceError{
				Status:  http.StatusConflict,
				Message: err.Error(),
				Err:     err,
			}
		}
		return DeployResult{}, &ServiceError{
			Status:  http.StatusInternalServerError,
			Message: "failed to start deployment",
			Err:     err,
		}
	}
	if supersededID != "" {
		d.logHub.Close(supersededID, "superseded", svc.Domain, "superseded by newer deployment")
	}
	d.logHub.PublishStatus(dep.ID, "queue", "queued", svc.Domain, "deployment queued")

	d.wakeServiceWorker(svc.ID)

	return DeployResult{
		DeploymentID: dep.ID,
		ServiceID:    svc.ID,
		Domain:       svc.Domain,
		Status:       dep.Status,
	}, nil
}

func (d *Deployer) getServiceState(serviceID string) *serviceState {
	d.mu.Lock()
	defer d.mu.Unlock()
	st, ok := d.services[serviceID]
	if !ok {
		st = &serviceState{}
		d.services[serviceID] = st
	}
	return st
}

func (d *Deployer) wakeServiceWorker(serviceID string) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.rootCtx.Err() != nil {
		return
	}

	st, ok := d.services[serviceID]
	if !ok {
		st = &serviceState{}
		d.services[serviceID] = st
	}
	st.dirty = true
	if st.workerRunning {
		return
	}
	st.workerRunning = true
	d.wg.Add(1)
	go d.runServiceWorker(serviceID, st)
}

func (d *Deployer) runServiceWorker(serviceID string, st *serviceState) {
	defer d.wg.Done()

	for {
		if d.rootCtx.Err() != nil {
			d.mu.Lock()
			st.workerRunning = false
			d.mu.Unlock()
			return
		}

		d.mu.Lock()
		st.dirty = false
		d.mu.Unlock()

		dep, found, err := d.store.ClaimNextQueuedDeployment(d.rootCtx, serviceID)
		if err != nil {
			if d.rootCtx.Err() == nil {
				slog.Error("failed to claim queued deployment", "service_id", serviceID, "err", err)
			}
			d.mu.Lock()
			st.workerRunning = false
			d.mu.Unlock()
			return
		}

		if !found {
			d.mu.Lock()
			if st.dirty && d.rootCtx.Err() == nil {
				d.mu.Unlock()
				continue
			}
			st.workerRunning = false
			d.mu.Unlock()
			return
		}

		svc, err := d.store.GetService(d.rootCtx, serviceID)
		if err != nil {
			if d.rootCtx.Err() == nil {
				d.fail(context.Background(), dep.ID, fmt.Errorf("load service: %w", err))
			}
			continue
		}

		d.executeDeployment(st, svc, dep)
	}
}

func (d *Deployer) executeDeployment(st *serviceState, svc repo.Service, dep repo.Deployment) {
	ctx, cancel := context.WithTimeout(d.rootCtx, d.timings.DeployTimeout)
	defer cancel()

	// 1. Clone repo into an isolated temp directory.
	d.logHub.PublishStatus(dep.ID, "clone", "building", svc.Domain, "cloning "+svc.RepoURL+" (main)")
	buildDir, err := os.MkdirTemp("", "paas-build-*")
	if err != nil {
		d.fail(ctx, dep.ID, fmt.Errorf("create temp build dir: %w", err))
		return
	}
	defer os.RemoveAll(buildDir)

	cloneWriter := d.logHub.Writer(dep.ID, "clone")
	if err := d.cloneFn(ctx, svc.RepoURL, cloneWriter, buildDir); err != nil {
		cloneWriter.Flush()
		d.fail(ctx, dep.ID, err)
		return
	}
	cloneWriter.Flush()

	// 2. Build container image (Dockerfile when present, otherwise Railpack).
	imageTag := fmt.Sprintf("paas/%s:%s", svc.Name, dep.ID)
	d.logHub.PublishLog(dep.ID, "build", "starting image build for "+imageTag)
	buildWriter := d.logHub.Writer(dep.ID, "build")
	if err := d.buildFn(ctx, buildDir, imageTag, buildWriter); err != nil {
		buildWriter.Flush()
		d.fail(ctx, dep.ID, err)
		return
	}
	buildWriter.Flush()
	if err := d.store.SetDeploymentImage(ctx, dep.ID, imageTag); err != nil {
		d.fail(ctx, dep.ID, fmt.Errorf("record image tag: %w", err))
		return
	}

	if d.runner == nil || d.router == nil {
		d.fail(ctx, dep.ID, errors.New("docker runner and ingress router must be configured"))
		return
	}

	// 3. Start new container alongside the existing live container (blue-green).
	containerName := makeContainerName(svc.Name, dep.ID)
	d.logHub.PublishStatus(dep.ID, "start", "starting", svc.Domain, "starting container "+containerName)
	info, err := d.runner.Start(ctx, imageTag, containerName, nil)
	if err != nil {
		d.fail(ctx, dep.ID, fmt.Errorf("start container: %w", err))
		return
	}

	if err := d.store.SetDeploymentContainer(ctx, dep.ID, info.ID, info.Name, info.HostPort); err != nil {
		d.stopContainerBestEffort(info.ID)
		d.fail(ctx, dep.ID, fmt.Errorf("record container: %w", err))
		return
	}

	// 4. Wait for the new container to pass its health check within HealthTimeout (30s).
	d.logHub.PublishLog(dep.ID, "health", fmt.Sprintf("waiting for health check (timeout %s)", d.timings.HealthTimeout))
	if err := d.waitForHealthy(ctx, info.ID, info.HostPort); err != nil {
		d.stopContainerBestEffort(info.ID)
		d.fail(ctx, dep.ID, err)
		return
	}

	// 5. Cut over Caddy to the new container and atomically swap DB state.
	//    The previous live container moves to 'standby' (warm rollback candidate).
	upstream := fmt.Sprintf("%s:%d", info.Name, docker.DefaultContainerPort)
	d.logHub.PublishLog(dep.ID, "cutover", fmt.Sprintf("health check passed; routing %s -> %s", svc.Domain, upstream))

	st.cutoverMu.Lock()
	d.cancelSoak(st)

	if err := d.router.SetRoute(ctx, svc.Domain, upstream); err != nil {
		st.cutoverMu.Unlock()
		d.stopContainerBestEffort(info.ID)
		d.fail(ctx, dep.ID, fmt.Errorf("configure caddy route: %w", err))
		return
	}

	evictedStandby, newStandby, err := d.store.PromoteDeployment(ctx, svc.ID, dep.ID)
	st.cutoverMu.Unlock()
	if err != nil {
		d.stopContainerBestEffort(info.ID)
		d.fail(ctx, dep.ID, fmt.Errorf("promote deployment: %w", err))
		return
	}

	d.logHub.PublishStatus(dep.ID, "cutover", "live", svc.Domain, "deployment is live at http://"+svc.Domain)
	d.logHub.Close(dep.ID, "live", svc.Domain, "")

	slog.Info(
		"deployment live",
		"deployment_id", dep.ID,
		"service_id", svc.ID,
		"domain", svc.Domain,
		"container", info.Name,
		"image_tag", imageTag,
	)

	// 6. If an older standby container was displaced, ensure it finishes draining then SIGTERM it.
	if evictedStandby != nil && evictedStandby.ContainerID != "" {
		d.wg.Add(1)
		go func(old repo.Deployment) {
			defer d.wg.Done()
			d.drainAndStopContainer(old.ContainerID, old.CutoverAt)
		}(*evictedStandby)
	}

	// 7. Keep the previous live container warm in 'standby' for the soak period,
	//    monitoring the new live container and automatically rolling back if it fails.
	if newStandby != nil && newStandby.ContainerID != "" {
		liveDep := dep
		liveDep.Status = "live"
		liveDep.ImageTag = imageTag
		liveDep.ContainerID = info.ID
		liveDep.ContainerName = info.Name
		liveDep.HostPort = info.HostPort

		d.startSoakWatcher(st, svc, liveDep, *newStandby)
	}
}

func (d *Deployer) waitForHealthy(parentCtx context.Context, containerID string, hostPort int) error {
	ctx, cancel := context.WithTimeout(parentCtx, d.timings.HealthTimeout)
	defer cancel()

	var lastErr error
	ticker := time.NewTicker(d.timings.HealthInterval)
	defer ticker.Stop()

	for {
		running, exitCode, err := d.runner.IsRunning(ctx, containerID)
		if err != nil {
			lastErr = err
		} else if !running {
			return fmt.Errorf("container exited with code %d before passing health check", exitCode)
		} else {
			if err := d.healthCheckFn(ctx, hostPort); err == nil {
				return nil
			} else {
				lastErr = err
			}
		}

		select {
		case <-ctx.Done():
			if lastErr != nil {
				return fmt.Errorf("health check timed out after %s: %w", d.timings.HealthTimeout, lastErr)
			}
			return fmt.Errorf("health check timed out after %s: %w", d.timings.HealthTimeout, ctx.Err())
		case <-ticker.C:
		}
	}
}

func (d *Deployer) cancelSoak(st *serviceState) {
	st.soakMu.Lock()
	if st.soakCancel != nil {
		st.soakCancel()
		st.soakCancel = nil
	}
	st.soakMu.Unlock()
}

func (d *Deployer) startSoakWatcher(st *serviceState, svc repo.Service, liveDep, standbyDep repo.Deployment) {
	soakCtx, soakCancel := context.WithCancel(d.rootCtx)
	st.soakMu.Lock()
	if st.soakCancel != nil {
		st.soakCancel()
	}
	st.soakCancel = soakCancel
	st.soakMu.Unlock()

	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		defer soakCancel()

		soakTimer := time.NewTimer(d.timings.SoakDuration)
		defer soakTimer.Stop()

		checkTicker := time.NewTicker(d.timings.SoakInterval)
		defer checkTicker.Stop()

		consecutiveFailures := 0

		for {
			select {
			case <-soakCtx.Done():
				return

			case <-checkTicker.C:
				checkCtx, cancel := context.WithTimeout(soakCtx, 5*time.Second)
				running, exitCode, inspectErr := d.runner.IsRunning(checkCtx, liveDep.ContainerID)
				if inspectErr == nil && !running {
					cancel()
					reason := fmt.Sprintf("container exited during soak period with code %d", exitCode)
					d.rollbackToStandby(st, soakCtx, svc, liveDep, standbyDep, reason)
					return
				}

				healthErr := inspectErr
				if healthErr == nil {
					healthErr = d.healthCheckFn(checkCtx, liveDep.HostPort)
				}
				cancel()

				if healthErr == nil {
					consecutiveFailures = 0
					continue
				}

				consecutiveFailures++
				slog.Warn(
					"live deployment health probe failed during soak",
					"deployment_id", liveDep.ID,
					"failures", consecutiveFailures,
					"threshold", d.timings.SoakFailThreshold,
					"err", healthErr,
				)
				if consecutiveFailures >= d.timings.SoakFailThreshold {
					reason := fmt.Sprintf("failed %d consecutive health checks during soak: %v", consecutiveFailures, healthErr)
					d.rollbackToStandby(st, soakCtx, svc, liveDep, standbyDep, reason)
					return
				}

			case <-soakTimer.C:
				// Soak period passed: ensure standby has finished draining, then SIGTERM & remove it.
				if !d.waitRemainingDrain(soakCtx, standbyDep.CutoverAt) {
					return
				}

				st.cutoverMu.Lock()
				if soakCtx.Err() != nil {
					st.cutoverMu.Unlock()
					return
				}
				stopped, err := d.store.MarkStandbyStopped(context.Background(), standbyDep.ID)
				st.cutoverMu.Unlock()

				if err != nil {
					slog.Error("failed to mark standby deployment stopped after soak", "deployment_id", standbyDep.ID, "err", err)
					return
				}
				if !stopped {
					// Already rolled back or evicted by a newer deployment.
					return
				}

				slog.Info(
					"soak period completed; terminating standby container",
					"service_id", svc.ID,
					"live_deployment_id", liveDep.ID,
					"standby_deployment_id", standbyDep.ID,
					"standby_container", standbyDep.ContainerName,
				)
				d.stopContainerBestEffort(standbyDep.ContainerID)
				return
			}
		}
	}()
}

func (d *Deployer) rollbackToStandby(
	st *serviceState,
	soakCtx context.Context,
	svc repo.Service,
	liveDep, standbyDep repo.Deployment,
	reason string,
) {
	st.cutoverMu.Lock()
	if soakCtx.Err() != nil {
		st.cutoverMu.Unlock()
		return
	}

	opCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	standbyUpstream := fmt.Sprintf("%s:%d", standbyDep.ContainerName, docker.DefaultContainerPort)
	if err := d.router.SetRoute(opCtx, svc.Domain, standbyUpstream); err != nil {
		st.cutoverMu.Unlock()
		slog.Error(
			"auto-rollback failed to restore caddy route",
			"service_id", svc.ID,
			"standby_deployment_id", standbyDep.ID,
			"err", err,
		)
		return
	}

	if err := d.store.RollbackToStandby(opCtx, svc.ID, liveDep.ID, standbyDep.ID, reason); err != nil {
		st.cutoverMu.Unlock()
		slog.Error(
			"auto-rollback failed to update db state",
			"service_id", svc.ID,
			"live_deployment_id", liveDep.ID,
			"standby_deployment_id", standbyDep.ID,
			"err", err,
		)
		return
	}
	st.cutoverMu.Unlock()

	slog.Warn(
		"rolled back to standby deployment during soak",
		"service_id", svc.ID,
		"domain", svc.Domain,
		"failed_deployment_id", liveDep.ID,
		"restored_deployment_id", standbyDep.ID,
		"reason", reason,
	)

	d.stopContainerBestEffort(liveDep.ContainerID)
}

func (d *Deployer) waitRemainingDrain(ctx context.Context, cutoverAt time.Time) bool {
	if cutoverAt.IsZero() {
		return true
	}
	remaining := d.timings.DrainFloor - time.Since(cutoverAt)
	if remaining <= 0 {
		return true
	}
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (d *Deployer) drainAndStopContainer(containerID string, cutoverAt time.Time) {
	if !d.waitRemainingDrain(d.rootCtx, cutoverAt) {
		return
	}
	d.stopContainerBestEffort(containerID)
}

func (d *Deployer) stopContainerBestEffort(containerID string) {
	if d.runner == nil || containerID == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), d.timings.StopGraceTimeout+15*time.Second)
	defer cancel()
	if err := d.runner.StopAndRemove(ctx, containerID, d.timings.StopGraceTimeout); err != nil {
		slog.Error("failed to stop/remove container", "container_id", containerID, "err", err)
	}
}

func (d *Deployer) fail(ctx context.Context, deploymentID string, deployErr error) {
	slog.Error("deployment failed", "deployment_id", deploymentID, "err", deployErr)
	d.logHub.Close(deploymentID, "failed", "", deployErr.Error())
	// Use a detached context so failure is still persisted even if the deploy ctx timed out.
	dbCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := d.store.MarkDeploymentFailed(dbCtx, deploymentID, deployErr.Error()); err != nil {
		slog.Error("failed to record deployment failure", "deployment_id", deploymentID, "err", err)
	}
}

func defaultHTTPHealthCheck(ctx context.Context, hostPort int) error {
	if hostPort <= 0 {
		return errors.New("invalid host port")
	}
	probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, fmt.Sprintf("http://127.0.0.1:%d/", hostPort), nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	if resp.StatusCode >= 500 {
		return fmt.Errorf("unhealthy HTTP status %d", resp.StatusCode)
	}
	return nil
}

func makeContainerName(serviceName, deploymentID string) string {
	shortID := deploymentID
	if len(shortID) > 8 {
		shortID = shortID[:8]
	}
	return fmt.Sprintf("paas-%s-%s", serviceName, shortID)
}

func sanitizeDNSLabel(name string) string {
	s := strings.ToLower(name)
	s = nonDNSChars.ReplaceAllString(s, "-")
	s = multiDash.ReplaceAllString(s, "-")
	s = strings.Trim(s, "-")
	if len(s) > 63 {
		s = strings.TrimRight(s[:63], "-")
	}
	if s == "" {
		return "app"
	}
	return s
}
