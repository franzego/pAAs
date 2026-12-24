package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/franzego/paas/internal/db"
	"github.com/franzego/paas/internal/docker"
	"github.com/franzego/paas/internal/repo"
	"github.com/franzego/paas/internal/services"
	"github.com/go-chi/chi/v5"
)

type stubRunner struct {
	mu      sync.Mutex
	counter int
}

func (s *stubRunner) Start(ctx context.Context, imageTag, containerName string, env []string) (docker.ContainerInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.counter++
	return docker.ContainerInfo{
		ID:       fmt.Sprintf("ctr-%d", s.counter),
		Name:     containerName,
		HostPort: 31000 + s.counter,
	}, nil
}

func (s *stubRunner) IsRunning(ctx context.Context, containerID string) (bool, int, error) {
	return true, 0, nil
}

func (s *stubRunner) StopAndRemove(ctx context.Context, containerID string, graceTimeout time.Duration) error {
	return nil
}

type stubRouter struct{}

func (stubRouter) SetRoute(ctx context.Context, domain, upstream string) error { return nil }

func newTestHandler(t *testing.T, cloneFn services.CloneFunc, buildFn services.BuildFunc) (*Handler, *repo.Store) {
	t.Helper()
	conn, err := db.Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	store := repo.NewStore(conn)
	deployer := services.NewDeployer(store, "localhost").
		WithDockerRunner(&stubRunner{}).
		WithIngressRouter(stubRouter{}).
		WithHealthCheckFunc(func(ctx context.Context, hostPort int) error { return nil }).
		WithTimings(services.Timings{
			HealthTimeout:     time.Second,
			HealthInterval:    10 * time.Millisecond,
			DrainFloor:        20 * time.Millisecond,
			StopGraceTimeout:  time.Second,
			SoakDuration:      60 * time.Millisecond,
			SoakInterval:      15 * time.Millisecond,
			SoakFailThreshold: 2,
		})
	t.Cleanup(deployer.Shutdown)

	if cloneFn != nil {
		deployer.WithCloneFunc(cloneFn)
	}
	if buildFn != nil {
		deployer.WithBuildFunc(buildFn)
	} else {
		deployer.WithBuildFunc(func(ctx context.Context, srcDir, imageTag string, logs io.Writer) error {
			return nil
		})
	}
	return NewHandler(deployer), store
}

func postDeploy(h *Handler, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/deploy", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.Deploy(rec, req)
	return rec
}

func waitForStatus(t *testing.T, store *repo.Store, deploymentID, want string) repo.Deployment {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		dep, err := store.GetDeployment(context.Background(), deploymentID)
		if err == nil && dep.Status == want {
			return dep
		}
		time.Sleep(10 * time.Millisecond)
	}
	dep, _ := store.GetDeployment(context.Background(), deploymentID)
	t.Fatalf("timed out waiting for deployment %s to reach status %q (got %q)", deploymentID, want, dep.Status)
	return repo.Deployment{}
}

func TestDeploy_BadRequests(t *testing.T) {
	h, _ := newTestHandler(t, func(ctx context.Context, repoURL string, logs io.Writer, dstDir string) error {
		t.Error("clone should not be called for invalid requests")
		return nil
	}, nil)

	cases := []struct {
		name string
		body string
	}{
		{"malformed json", `{not-json`},
		{"unknown field", `{"repo_url":"https://github.com/a/b","extra":1}`},
		{"non-github url", `{"repo_url":"https://gitlab.com/a/b"}`},
		{"empty url", `{"repo_url":""}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := postDeploy(h, tc.body)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d; body = %s", rec.Code, http.StatusBadRequest, rec.Body.String())
			}
		})
	}
}

func TestDeploy_SuccessAndRedeploySameDomain(t *testing.T) {
	h, store := newTestHandler(t, func(ctx context.Context, repoURL string, logs io.Writer, dstDir string) error {
		return nil
	}, nil)

	// First deploy reaches live.
	rec1 := postDeploy(h, `{"repo_url":"https://github.com/franzego/my_app.v2"}`)
	if rec1.Code != http.StatusAccepted {
		t.Fatalf("first deploy status = %d, want 202; body = %s", rec1.Code, rec1.Body.String())
	}
	var resp1 Response
	if err := json.NewDecoder(rec1.Body).Decode(&resp1); err != nil {
		t.Fatalf("decode resp1: %v", err)
	}
	if resp1.Domain != "my-app-v2.localhost" {
		t.Fatalf("domain = %q, want %q", resp1.Domain, "my-app-v2.localhost")
	}
	dep1 := waitForStatus(t, store, resp1.DeploymentID, "live")
	wantTag1 := "paas/my-app-v2:" + resp1.DeploymentID
	if dep1.ImageTag != wantTag1 {
		t.Fatalf("dep1 image_tag = %q, want %q", dep1.ImageTag, wantTag1)
	}

	// Second deploy with .git/ suffix variant must reuse the exact same service & domain.
	rec2 := postDeploy(h, `{"repo_url":"https://github.com/franzego/my_app.v2.git/"}`)
	if rec2.Code != http.StatusAccepted {
		t.Fatalf("second deploy status = %d, want 202; body = %s", rec2.Code, rec2.Body.String())
	}
	var resp2 Response
	if err := json.NewDecoder(rec2.Body).Decode(&resp2); err != nil {
		t.Fatalf("decode resp2: %v", err)
	}
	if resp2.ServiceID != resp1.ServiceID {
		t.Fatalf("redeploy created new service_id %q, want %q", resp2.ServiceID, resp1.ServiceID)
	}
	if resp2.Domain != resp1.Domain {
		t.Fatalf("redeploy changed domain to %q, want %q", resp2.Domain, resp1.Domain)
	}
	if resp2.DeploymentID == resp1.DeploymentID {
		t.Fatal("redeploy reused deployment_id; want a new deployment")
	}
	waitForStatus(t, store, resp2.DeploymentID, "live")
}

func TestDeploy_QueuesAndCoalescesRapidPushes(t *testing.T) {
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	var cloneCount atomic.Int32

	h, store := newTestHandler(t, func(ctx context.Context, repoURL string, logs io.Writer, dstDir string) error {
		n := cloneCount.Add(1)
		if n == 1 {
			close(firstStarted)
			<-releaseFirst
		}
		return nil
	}, nil)

	// Push #1 starts building.
	rec1 := postDeploy(h, `{"repo_url":"https://github.com/franzego/paas"}`)
	if rec1.Code != http.StatusAccepted {
		t.Fatalf("push #1 status = %d, want 202", rec1.Code)
	}
	var resp1 Response
	_ = json.NewDecoder(rec1.Body).Decode(&resp1)
	<-firstStarted

	// Push #2 arrives while #1 is building -> queued (202, not 409).
	rec2 := postDeploy(h, `{"repo_url":"https://github.com/franzego/paas"}`)
	if rec2.Code != http.StatusAccepted {
		t.Fatalf("push #2 status = %d, want 202; body = %s", rec2.Code, rec2.Body.String())
	}
	var resp2 Response
	_ = json.NewDecoder(rec2.Body).Decode(&resp2)

	// Push #3 arrives while #1 is STILL building -> supersedes #2 and takes the queued slot.
	rec3 := postDeploy(h, `{"repo_url":"https://github.com/franzego/paas"}`)
	if rec3.Code != http.StatusAccepted {
		t.Fatalf("push #3 status = %d, want 202; body = %s", rec3.Code, rec3.Body.String())
	}
	var resp3 Response
	_ = json.NewDecoder(rec3.Body).Decode(&resp3)

	// Confirm #2 was superseded and #3 is still waiting in queued while #1 builds.
	dep2, _ := store.GetDeployment(context.Background(), resp2.DeploymentID)
	if dep2.Status != "superseded" {
		t.Fatalf("push #2 status = %q, want superseded", dep2.Status)
	}
	dep3, _ := store.GetDeployment(context.Background(), resp3.DeploymentID)
	if dep3.Status != "queued" {
		t.Fatalf("push #3 status = %q, want queued while #1 is building", dep3.Status)
	}
	if cloneCount.Load() != 1 {
		t.Fatalf("cloneCount = %d while #1 still in flight, want 1", cloneCount.Load())
	}

	// Release #1 -> #1 goes live, then #3 automatically runs and replaces #1.
	close(releaseFirst)
	waitForStatus(t, store, resp3.DeploymentID, "live")
	waitForStatus(t, store, resp1.DeploymentID, "stopped")

	if cloneCount.Load() != 2 {
		t.Fatalf("cloneCount = %d, want 2 (#1 and #3 only; #2 was superseded)", cloneCount.Load())
	}
}

func TestDeploy_BuildFailureMarksFailed(t *testing.T) {
	h, store := newTestHandler(t,
		func(ctx context.Context, repoURL string, logs io.Writer, dstDir string) error {
			return nil
		},
		func(ctx context.Context, srcDir, imageTag string, logs io.Writer) error {
			return errors.New("railpack build failed: no provider detected")
		},
	)

	rec := postDeploy(h, `{"repo_url":"https://github.com/franzego/unbuildable"}`)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", rec.Code)
	}
	var resp Response
	_ = json.NewDecoder(rec.Body).Decode(&resp)

	dep := waitForStatus(t, store, resp.DeploymentID, "failed")
	if dep.ErrorMessage != "railpack build failed: no provider detected" {
		t.Fatalf("error_message = %q, want %q", dep.ErrorMessage, "railpack build failed: no provider detected")
	}
	if dep.ImageTag != "" {
		t.Fatalf("image_tag = %q, want empty on failed build", dep.ImageTag)
	}
}

func TestDeploy_ServiceConflictReturns409(t *testing.T) {
	h, store := newTestHandler(t, func(ctx context.Context, repoURL string, logs io.Writer, dstDir string) error {
		return nil
	}, nil)

	rec1 := postDeploy(h, `{"repo_url":"https://github.com/org-a/my_app"}`)
	if rec1.Code != http.StatusAccepted {
		t.Fatalf("first deploy status = %d, want 202; body = %s", rec1.Code, rec1.Body.String())
	}
	var resp1 Response
	_ = json.NewDecoder(rec1.Body).Decode(&resp1)
	waitForStatus(t, store, resp1.DeploymentID, "live")

	rec2 := postDeploy(h, `{"repo_url":"https://github.com/org-b/my-app"}`)
	if rec2.Code != http.StatusConflict {
		t.Fatalf("conflicting deploy status = %d, want 409; body = %s", rec2.Code, rec2.Body.String())
	}
}

func TestStreamLogs_NotFound(t *testing.T) {
	h, _ := newTestHandler(t, nil, nil)
	r := chi.NewRouter()
	r.Get("/deployments/{id}/logs", h.StreamLogs)

	req := httptest.NewRequest(http.MethodGet, "/deployments/nonexistent/logs", nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404; body = %s", rec.Code, rec.Body.String())
	}
}

func TestStreamLogs_StreamsLiveAndReplaysLastEventID(t *testing.T) {
	releaseClone := make(chan struct{})
	h, _ := newTestHandler(t,
		func(ctx context.Context, repoURL string, logs io.Writer, dstDir string) error {
			_, _ = fmt.Fprintln(logs, "Cloning repository...")
			<-releaseClone
			return nil
		},
		func(ctx context.Context, srcDir, imageTag string, logs io.Writer) error {
			_, _ = fmt.Fprintln(logs, "Railpack detected Go app")
			return nil
		},
	)

	r := chi.NewRouter()
	r.Post("/deploy", h.Deploy)
	r.Get("/deployments/{id}/logs", h.StreamLogs)

	srv := httptest.NewServer(r)
	defer srv.Close()

	// Kick off deploy.
	postResp, err := http.Post(srv.URL+"/deploy", "application/json", strings.NewReader(`{"repo_url":"https://github.com/franzego/sse-app"}`))
	if err != nil {
		t.Fatalf("POST /deploy: %v", err)
	}
	var deployResp Response
	_ = json.NewDecoder(postResp.Body).Decode(&deployResp)
	postResp.Body.Close()

	// Connect SSE client while deploy is in progress, then release clone so it finishes.
	streamDone := make(chan string, 1)
	go func() {
		resp, err := http.Get(srv.URL + "/deployments/" + deployResp.DeploymentID + "/logs")
		if err != nil {
			streamDone <- "ERR:" + err.Error()
			return
		}
		defer resp.Body.Close()
		if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
			streamDone <- "BAD_CT:" + ct
			return
		}
		raw, _ := io.ReadAll(resp.Body)
		streamDone <- string(raw)
	}()

	time.Sleep(30 * time.Millisecond)
	close(releaseClone)

	body := <-streamDone
	for _, want := range []string{
		"Cloning repository...",
		"Railpack detected Go app",
		"event: status",
		"event: done",
		`"status":"live"`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("SSE stream missing %q\ngot:\n%s", want, body)
		}
	}

	// Reconnecting with Last-Event-ID=2 should skip id: 1 and id: 2 and still return done.
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/deployments/"+deployResp.DeploymentID+"/logs", nil)
	req.Header.Set("Last-Event-ID", "2")
	resp2, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("reconnect GET: %v", err)
	}
	raw2, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	body2 := string(raw2)

	if strings.Contains(body2, "id: 1\n") || strings.Contains(body2, "id: 2\n") {
		t.Errorf("reconnect replayed already-seen events:\n%s", body2)
	}
	if !strings.Contains(body2, "event: done") {
		t.Errorf("reconnect missing done event:\n%s", body2)
	}
}
