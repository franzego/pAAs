package repo

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

var (
	ErrServiceConflict    = errors.New("a different repository already uses this service name or domain")
	ErrDeploymentInFlight = errors.New("a deployment is already in progress for this service")
	ErrInvalidTransition  = errors.New("invalid deployment state transition")
)

type Service struct {
	ID      string
	Name    string
	RepoURL string
	Domain  string
}

type Deployment struct {
	ID            string
	ServiceID     string
	Status        string
	ImageTag      string
	ContainerID   string
	ContainerName string
	HostPort      int
	CutoverAt     time.Time
	ErrorMessage  string
}

type Store struct {
	db *sql.DB
}

func NewStore(db *sql.DB) *Store {
	return &Store{db: db}
}

// FindOrCreateService returns the existing service for repoURL, or creates one
// with the given name and domain if it does not exist yet.
func (s *Store) FindOrCreateService(ctx context.Context, name, repoURL, domain string) (Service, error) {
	var svc Service
	err := s.db.QueryRowContext(
		ctx,
		`SELECT id, name, repo_url, domain FROM services WHERE repo_url = ?`,
		repoURL,
	).Scan(&svc.ID, &svc.Name, &svc.RepoURL, &svc.Domain)
	if err == nil {
		return svc, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Service{}, err
	}

	id := uuid.NewString()
	_, err = s.db.ExecContext(
		ctx,
		`INSERT INTO services (id, name, repo_url, domain) VALUES (?, ?, ?, ?)
		 ON CONFLICT(repo_url) DO NOTHING`,
		id, name, repoURL, domain,
	)
	if err != nil {
		if isUniqueConstraintErr(err) {
			return Service{}, ErrServiceConflict
		}
		return Service{}, err
	}

	// Re-select in case a concurrent request inserted the same repo_url first.
	err = s.db.QueryRowContext(
		ctx,
		`SELECT id, name, repo_url, domain FROM services WHERE repo_url = ?`,
		repoURL,
	).Scan(&svc.ID, &svc.Name, &svc.RepoURL, &svc.Domain)
	if err != nil {
		return Service{}, err
	}
	return svc, nil
}

// GetService fetches a service by ID.
func (s *Store) GetService(ctx context.Context, serviceID string) (Service, error) {
	var svc Service
	err := s.db.QueryRowContext(
		ctx,
		`SELECT id, name, repo_url, domain FROM services WHERE id = ?`,
		serviceID,
	).Scan(&svc.ID, &svc.Name, &svc.RepoURL, &svc.Domain)
	if err != nil {
		return Service{}, err
	}
	return svc, nil
}

// EnqueueDeployment inserts a new queued deployment for serviceID.
// If another unstarted queued deployment already exists for the service, it is
// atomically marked 'superseded' (latest-wins coalescing) and its ID is returned.
func (s *Store) EnqueueDeployment(ctx context.Context, serviceID string) (Deployment, string, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Deployment{}, "", err
	}
	defer func() { _ = tx.Rollback() }()

	var supersededID string
	err = tx.QueryRowContext(
		ctx,
		`SELECT id FROM deployments WHERE service_id = ? AND status = 'queued' LIMIT 1`,
		serviceID,
	).Scan(&supersededID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return Deployment{}, "", err
	}

	if supersededID != "" {
		if _, err := tx.ExecContext(
			ctx,
			`UPDATE deployments
			 SET status = 'superseded',
			     updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
			 WHERE id = ? AND status = 'queued'`,
			supersededID,
		); err != nil {
			return Deployment{}, "", err
		}
	}

	dep := Deployment{
		ID:        uuid.NewString(),
		ServiceID: serviceID,
		Status:    "queued",
	}
	if _, err := tx.ExecContext(
		ctx,
		`INSERT INTO deployments (id, service_id, status) VALUES (?, ?, ?)`,
		dep.ID, dep.ServiceID, dep.Status,
	); err != nil {
		return Deployment{}, "", err
	}

	if err := tx.Commit(); err != nil {
		return Deployment{}, "", err
	}
	return dep, supersededID, nil
}

// ClaimNextQueuedDeployment atomically transitions the queued deployment for
// serviceID to 'building' if no deployment is currently building or starting.
// Returns (dep, true, nil) when a deployment was claimed, or (zero, false, nil)
// when nothing is queued or a deployment is already active.
func (s *Store) ClaimNextQueuedDeployment(ctx context.Context, serviceID string) (Deployment, bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Deployment{}, false, err
	}
	defer func() { _ = tx.Rollback() }()

	var activeCount int
	if err := tx.QueryRowContext(
		ctx,
		`SELECT COUNT(*) FROM deployments WHERE service_id = ? AND status IN ('building', 'starting')`,
		serviceID,
	).Scan(&activeCount); err != nil {
		return Deployment{}, false, err
	}
	if activeCount > 0 {
		return Deployment{}, false, nil
	}

	var id string
	err = tx.QueryRowContext(
		ctx,
		`SELECT id FROM deployments WHERE service_id = ? AND status = 'queued' ORDER BY created_at ASC LIMIT 1`,
		serviceID,
	).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return Deployment{}, false, nil
	}
	if err != nil {
		return Deployment{}, false, err
	}

	res, err := tx.ExecContext(
		ctx,
		`UPDATE deployments
		 SET status = 'building',
		     updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
		 WHERE id = ? AND status = 'queued'`,
		id,
	)
	if err != nil {
		return Deployment{}, false, err
	}
	n, err := res.RowsAffected()
	if err != nil || n != 1 {
		return Deployment{}, false, err
	}

	if err := tx.Commit(); err != nil {
		return Deployment{}, false, err
	}

	dep, err := s.GetDeployment(ctx, id)
	if err != nil {
		return Deployment{}, false, err
	}
	return dep, true, nil
}

// TransitionDeployment atomically moves a deployment from fromStatus to toStatus.
func (s *Store) TransitionDeployment(ctx context.Context, deploymentID, fromStatus, toStatus string) error {
	res, err := s.db.ExecContext(
		ctx,
		`UPDATE deployments
		 SET status = ?, updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
		 WHERE id = ? AND status = ?`,
		toStatus, deploymentID, fromStatus,
	)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("%w: %s -> %s for deployment %s", ErrInvalidTransition, fromStatus, toStatus, deploymentID)
	}
	return nil
}

// SetDeploymentImage records the built Docker image tag on the deployment.
func (s *Store) SetDeploymentImage(ctx context.Context, deploymentID, imageTag string) error {
	_, err := s.db.ExecContext(
		ctx,
		`UPDATE deployments
		 SET image_tag = ?,
		     updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
		 WHERE id = ?`,
		imageTag, deploymentID,
	)
	return err
}

// SetDeploymentContainer records the started container metadata and transitions
// the deployment from 'building' to 'starting'.
func (s *Store) SetDeploymentContainer(ctx context.Context, deploymentID, containerID, containerName string, hostPort int) error {
	res, err := s.db.ExecContext(
		ctx,
		`UPDATE deployments
		 SET container_id = ?,
		     container_name = ?,
		     host_port = ?,
		     status = 'starting',
		     updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
		 WHERE id = ? AND status = 'building'`,
		containerID, containerName, hostPort, deploymentID,
	)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("%w: building -> starting for deployment %s", ErrInvalidTransition, deploymentID)
	}
	return nil
}

// PromoteDeployment atomically swaps deploymentID from 'starting' to 'live':
//   - Any existing 'standby' deployment is marked 'stopped' and returned as evictedStandby
//     so the caller can drain (if needed) and SIGTERM/remove its container.
//   - Any existing 'live' deployment is moved to 'standby' with cutover_at = now and
//     returned as newStandby (warm rollback target during soak).
//   - deploymentID is moved from 'starting' to 'live'.
func (s *Store) PromoteDeployment(ctx context.Context, serviceID, deploymentID string) (evictedStandby *Deployment, newStandby *Deployment, err error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = tx.Rollback() }()

	// 1. Evict any existing standby deployment so the standby slot is free.
	oldStandby, found, err := queryDeploymentByStatusTx(ctx, tx, serviceID, "standby")
	if err != nil {
		return nil, nil, err
	}
	if found {
		if _, err := tx.ExecContext(
			ctx,
			`UPDATE deployments
			 SET status = 'stopped',
			     updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
			 WHERE id = ? AND status = 'standby'`,
			oldStandby.ID,
		); err != nil {
			return nil, nil, err
		}
		oldStandby.Status = "stopped"
		evictedStandby = &oldStandby
	}

	// 2. Move current live deployment (if any) to standby with cutover timestamp.
	now := time.Now().UTC()
	nowStr := now.Format(time.RFC3339)

	oldLive, found, err := queryDeploymentByStatusTx(ctx, tx, serviceID, "live")
	if err != nil {
		return nil, nil, err
	}
	if found {
		if _, err := tx.ExecContext(
			ctx,
			`UPDATE deployments
			 SET status = 'standby',
			     cutover_at = ?,
			     updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
			 WHERE id = ? AND status = 'live'`,
			nowStr, oldLive.ID,
		); err != nil {
			return nil, nil, err
		}
		oldLive.Status = "standby"
		oldLive.CutoverAt = now
		newStandby = &oldLive
	}

	// 3. Promote the new deployment to live.
	res, err := tx.ExecContext(
		ctx,
		`UPDATE deployments
		 SET status = 'live',
		     updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
		 WHERE id = ? AND service_id = ? AND status = 'starting'`,
		deploymentID, serviceID,
	)
	if err != nil {
		return nil, nil, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return nil, nil, err
	}
	if n != 1 {
		return nil, nil, fmt.Errorf("%w: starting -> live for deployment %s", ErrInvalidTransition, deploymentID)
	}

	if err := tx.Commit(); err != nil {
		return nil, nil, err
	}
	return evictedStandby, newStandby, nil
}

// RollbackToStandby atomically moves failedLiveID from 'live' -> 'failed' and
// restores standbyID from 'standby' -> 'live'.
func (s *Store) RollbackToStandby(ctx context.Context, serviceID, failedLiveID, standbyID, reason string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(
		ctx,
		`UPDATE deployments
		 SET status = 'failed',
		     error_message = ?,
		     updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
		 WHERE id = ? AND service_id = ? AND status = 'live'`,
		reason, failedLiveID, serviceID,
	)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("%w: rollback live -> failed for deployment %s", ErrInvalidTransition, failedLiveID)
	}

	res, err = tx.ExecContext(
		ctx,
		`UPDATE deployments
		 SET status = 'live',
		     cutover_at = NULL,
		     updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
		 WHERE id = ? AND service_id = ? AND status = 'standby'`,
		standbyID, serviceID,
	)
	if err != nil {
		return err
	}
	n, err = res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("%w: rollback standby -> live for deployment %s", ErrInvalidTransition, standbyID)
	}

	return tx.Commit()
}

// MarkStandbyStopped transitions deploymentID from 'standby' to 'stopped'.
// Returns true if the transition occurred, or false if the deployment is no
// longer in 'standby' (e.g. it was rolled back to live or already evicted).
func (s *Store) MarkStandbyStopped(ctx context.Context, deploymentID string) (bool, error) {
	res, err := s.db.ExecContext(
		ctx,
		`UPDATE deployments
		 SET status = 'stopped',
		     updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
		 WHERE id = ? AND status = 'standby'`,
		deploymentID,
	)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

// MarkDeploymentFailed records a terminal failure and its error message.
func (s *Store) MarkDeploymentFailed(ctx context.Context, deploymentID, errMsg string) error {
	_, err := s.db.ExecContext(
		ctx,
		`UPDATE deployments
		 SET status = 'failed',
		     error_message = ?,
		     updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
		 WHERE id = ?`,
		errMsg, deploymentID,
	)
	return err
}

// GetDeployment fetches a deployment by ID.
func (s *Store) GetDeployment(ctx context.Context, deploymentID string) (Deployment, error) {
	row := s.db.QueryRowContext(
		ctx,
		`SELECT id, service_id, status, image_tag, container_id, container_name, host_port, cutover_at, error_message
		 FROM deployments WHERE id = ?`,
		deploymentID,
	)
	return scanDeployment(row)
}

func queryDeploymentByStatusTx(ctx context.Context, tx *sql.Tx, serviceID, status string) (Deployment, bool, error) {
	row := tx.QueryRowContext(
		ctx,
		`SELECT id, service_id, status, image_tag, container_id, container_name, host_port, cutover_at, error_message
		 FROM deployments WHERE service_id = ? AND status = ?`,
		serviceID, status,
	)
	dep, err := scanDeployment(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Deployment{}, false, nil
	}
	if err != nil {
		return Deployment{}, false, err
	}
	return dep, true, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanDeployment(row rowScanner) (Deployment, error) {
	var dep Deployment
	var imageTag, containerID, containerName, cutoverAt, errMsg sql.NullString
	var hostPort sql.NullInt64

	err := row.Scan(
		&dep.ID,
		&dep.ServiceID,
		&dep.Status,
		&imageTag,
		&containerID,
		&containerName,
		&hostPort,
		&cutoverAt,
		&errMsg,
	)
	if err != nil {
		return Deployment{}, err
	}

	dep.ImageTag = imageTag.String
	dep.ContainerID = containerID.String
	dep.ContainerName = containerName.String
	if hostPort.Valid {
		dep.HostPort = int(hostPort.Int64)
	}
	if cutoverAt.Valid && cutoverAt.String != "" {
		if t, parseErr := time.Parse(time.RFC3339, cutoverAt.String); parseErr == nil {
			dep.CutoverAt = t
		}
	}
	dep.ErrorMessage = errMsg.String
	return dep, nil
}

func isUniqueConstraintErr(err error) bool {
	return err != nil && strings.Contains(err.Error(), "UNIQUE constraint failed")
}
