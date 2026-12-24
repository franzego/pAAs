package services

import "net/http"

// ServiceError represents a structured error returned by Deployer carrying an
// HTTP status code, a client-safe message, and the underlying cause.
type ServiceError struct {
	Status  int
	Message string
	Err     error
}

func (e *ServiceError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	if e.Err != nil {
		return e.Err.Error()
	}
	return http.StatusText(e.Status)
}

func (e *ServiceError) Unwrap() error {
	return e.Err
}

// IsInternal reports whether the error is a server-side failure (5xx) whose
// underlying cause should be logged rather than returned verbatim to clients.
func (e *ServiceError) IsInternal() bool {
	return e.Status >= http.StatusInternalServerError
}
