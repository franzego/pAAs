package ingress

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestCaddyClient_InitCreateAndPatchRoute(t *testing.T) {
	var (
		mu          sync.Mutex
		initialized bool
		routes      = map[string]caddyRoute{}
		graceSeen   string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/config/apps/http/servers/paas":
			if !initialized {
				http.Error(w, `{"error":"invalid traversal path at: config/apps"}`, http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"listen":[":80"]}`))

		case r.Method == http.MethodGet && r.URL.Path == "/config/apps":
			if !initialized {
				http.Error(w, `{"error":"invalid traversal path at: config/apps"}`, http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"http":{}}`))

		case r.Method == http.MethodPost && r.URL.Path == "/config/":
			var body struct {
				Apps struct {
					HTTP struct {
						GracePeriod string `json:"grace_period"`
					} `json:"http"`
				} `json:"apps"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			graceSeen = body.Apps.HTTP.GracePeriod
			initialized = true
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodPatch && strings.HasPrefix(r.URL.Path, "/id/"):
			id := strings.TrimPrefix(r.URL.Path, "/id/")
			if _, ok := routes[id]; !ok {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			var rt caddyRoute
			if err := json.NewDecoder(r.Body).Decode(&rt); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			routes[id] = rt
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodPost && r.URL.Path == "/config/apps/http/servers/paas/routes":
			var rt caddyRoute
			if err := json.NewDecoder(r.Body).Decode(&rt); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			routes[rt.ID] = rt
			w.WriteHeader(http.StatusOK)

		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			http.Error(w, "unexpected", http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewCaddyClient(srv.URL, 15*time.Second)

	// 1. First deploy initializes Caddy http app and creates route.
	if err := c.SetRoute(context.Background(), "myapp.localhost", "paas-myapp-v1:8080"); err != nil {
		t.Fatalf("first SetRoute failed: %v", err)
	}
	if graceSeen != "15s" {
		t.Fatalf("grace_period = %q, want %q", graceSeen, "15s")
	}
	rt := routes["route-myapp.localhost"]
	if len(rt.Handle) != 1 || rt.Handle[0].Upstreams[0].Dial != "paas-myapp-v1:8080" {
		t.Fatalf("unexpected v1 route: %+v", rt)
	}

	// 2. Cutover updates the same route in place via PATCH /id/...
	if err := c.SetRoute(context.Background(), "myapp.localhost", "paas-myapp-v2:8080"); err != nil {
		t.Fatalf("second SetRoute failed: %v", err)
	}
	rt = routes["route-myapp.localhost"]
	if rt.Handle[0].Upstreams[0].Dial != "paas-myapp-v2:8080" {
		t.Fatalf("upstream after cutover = %q, want paas-myapp-v2:8080", rt.Handle[0].Upstreams[0].Dial)
	}

	// 3. Rollback flips it right back to v1.
	if err := c.SetRoute(context.Background(), "myapp.localhost", "paas-myapp-v1:8080"); err != nil {
		t.Fatalf("rollback SetRoute failed: %v", err)
	}
	rt = routes["route-myapp.localhost"]
	if rt.Handle[0].Upstreams[0].Dial != "paas-myapp-v1:8080" {
		t.Fatalf("upstream after rollback = %q, want paas-myapp-v1:8080", rt.Handle[0].Upstreams[0].Dial)
	}
}
