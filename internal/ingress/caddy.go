package ingress

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

const (
	DefaultCaddyAdminURL = "http://127.0.0.1:2019"
	DefaultGracePeriod   = 15 * time.Second
	caddyServerName      = "paas"
)

// Router configures ingress routing from a service's domain to a container upstream.
type Router interface {
	SetRoute(ctx context.Context, domain, upstream string) error
}

// CaddyClient dynamically manages reverse-proxy routes via Caddy's HTTP Admin API.
type CaddyClient struct {
	adminURL    string
	gracePeriod time.Duration
	httpClient  *http.Client
	mu          sync.Mutex
}

// NewCaddyClient creates a CaddyClient. If adminURL is empty it reads CADDY_ADMIN_URL
// and falls back to DefaultCaddyAdminURL.
func NewCaddyClient(adminURL string, gracePeriod time.Duration) *CaddyClient {
	if adminURL == "" {
		adminURL = os.Getenv("CADDY_ADMIN_URL")
	}
	if adminURL == "" {
		adminURL = DefaultCaddyAdminURL
	}
	if gracePeriod <= 0 {
		gracePeriod = DefaultGracePeriod
	}
	return &CaddyClient{
		adminURL:    strings.TrimRight(adminURL, "/"),
		gracePeriod: gracePeriod,
		httpClient:  &http.Client{Timeout: 10 * time.Second},
	}
}

// SetRoute creates or atomically updates the reverse_proxy route for domain to dial upstream.
// Caddy drains in-flight requests to the previous upstream for up to gracePeriod while
// immediately directing new traffic to the new upstream.
func (c *CaddyClient) SetRoute(ctx context.Context, domain, upstream string) error {
	if domain == "" || upstream == "" {
		return fmt.Errorf("domain and upstream are required")
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if err := c.ensureServer(ctx); err != nil {
		return fmt.Errorf("ensure caddy server: %w", err)
	}

	routeID := routeIDForDomain(domain)
	route := caddyRoute{
		ID:    routeID,
		Match: []caddyMatch{{Host: []string{domain}}},
		Handle: []caddyHandler{
			{
				Handler:   "reverse_proxy",
				Upstreams: []caddyUpstream{{Dial: upstream}},
			},
		},
	}

	// Try updating the existing route in place first (zero-downtime atomic reload).
	status, body, err := c.doJSON(ctx, http.MethodPatch, "/id/"+url.PathEscape(routeID), route)
	if err != nil {
		return fmt.Errorf("patch caddy route %q: %w", domain, err)
	}
	if status >= 200 && status < 300 {
		return nil
	}
	if status != http.StatusNotFound {
		return fmt.Errorf("patch caddy route %q: unexpected status %d: %s", domain, status, body)
	}

	// Route does not exist yet; append it to the paas server's route list.
	status, body, err = c.doJSON(ctx, http.MethodPost, "/config/apps/http/servers/"+caddyServerName+"/routes", route)
	if err != nil {
		return fmt.Errorf("create caddy route %q: %w", domain, err)
	}
	if status < 200 || status >= 300 {
		return fmt.Errorf("create caddy route %q: unexpected status %d: %s", domain, status, body)
	}
	return nil
}

func (c *CaddyClient) ensureServer(ctx context.Context) error {
	status, body, err := c.doJSON(ctx, http.MethodGet, "/config/apps/http/servers/"+caddyServerName, nil)
	if err != nil {
		return err
	}
	if status == http.StatusOK && body != "" && body != "null" {
		return nil
	}

	httpApp := map[string]any{
		"grace_period": c.gracePeriod.String(),
		"servers": map[string]any{
			caddyServerName: map[string]any{
				"listen": []string{":80"},
				"automatic_https": map[string]any{
					"disable": true,
				},
				"routes": []any{},
			},
		},
	}

	// Check whether /config/apps exists yet (fresh `caddy run` starts with null config
	// where traversing /config/apps returns 400 invalid traversal path).
	appsStatus, appsBody, err := c.doJSON(ctx, http.MethodGet, "/config/apps", nil)
	if err != nil {
		return err
	}
	if appsStatus == http.StatusOK && appsBody != "" && appsBody != "null" {
		status, body, err = c.doJSON(ctx, http.MethodPost, "/config/apps/http", httpApp)
	} else {
		status, body, err = c.doJSON(ctx, http.MethodPost, "/config/", map[string]any{
			"apps": map[string]any{
				"http": httpApp,
			},
		})
	}
	if err != nil {
		return err
	}
	if status < 200 || status >= 300 {
		return fmt.Errorf("init caddy http app: status %d: %s", status, body)
	}
	return nil
}

func (c *CaddyClient) doJSON(ctx context.Context, method, path string, payload any) (int, string, error) {
	var bodyReader io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return 0, "", err
		}
		bodyReader = bytes.NewReader(raw)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.adminURL+path, bodyReader)
	if err != nil {
		return 0, "", err
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return resp.StatusCode, "", err
	}
	return resp.StatusCode, strings.TrimSpace(string(respBody)), nil
}

func routeIDForDomain(domain string) string {
	return "route-" + domain
}

type caddyRoute struct {
	ID     string         `json:"@id"`
	Match  []caddyMatch   `json:"match"`
	Handle []caddyHandler `json:"handle"`
}

type caddyMatch struct {
	Host []string `json:"host"`
}

type caddyHandler struct {
	Handler   string          `json:"handler"`
	Upstreams []caddyUpstream `json:"upstreams"`
}

type caddyUpstream struct {
	Dial string `json:"dial"`
}
