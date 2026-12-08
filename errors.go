package foldstream

import (
	"fmt"
	"net/http"
)

// ErrorCode classifies an Error.
type ErrorCode string

const (
	// CodeNetwork is a request that got no answer: a transport failure, or a context that ended first.
	CodeNetwork ErrorCode = "network"
	// CodeConfig is a client that cannot do what was asked as it is configured, such as one with no backend key.
	CodeConfig ErrorCode = "config"
	// CodeBadRequest is a request the API could not read (400).
	CodeBadRequest ErrorCode = "bad_request"
	// CodeUnauthorized is a missing, unknown or revoked key (401).
	CodeUnauthorized ErrorCode = "unauthorized"
	// CodeForbidden is a key that does not allow this, or a plan that allows no more of what is being created (403).
	CodeForbidden ErrorCode = "forbidden"
	// CodeNotFound names something the project does not have (404).
	CodeNotFound ErrorCode = "not_found"
	// CodeConflict is a request that cannot be carried out as things stand (409).
	CodeConflict ErrorCode = "conflict"
	// CodeInvalid is input that cannot be used (422), refused by the API or by the client before sending.
	CodeInvalid ErrorCode = "invalid"
	// CodeServer is a failure of Foldstream itself (5xx).
	CodeServer ErrorCode = "server"
)

// Error is what every method of this package returns when it fails.
type Error struct {
	Code ErrorCode
	// Status is the HTTP status of the answer, or 0 when there was none.
	Status int
	// Message says what went wrong, for a developer to read.
	Message string
	// Fields holds a message per part of the input, when the API refuses it as invalid.
	Fields map[string]string
	// Err is the underlying error, if any; errors.Is and errors.As see through to it.
	Err error
}

// The sentinels match any Error of their code: errors.Is(err, foldstream.ErrConflict).
var (
	ErrNetwork      = &Error{Code: CodeNetwork}
	ErrConfig       = &Error{Code: CodeConfig}
	ErrBadRequest   = &Error{Code: CodeBadRequest}
	ErrUnauthorized = &Error{Code: CodeUnauthorized}
	ErrForbidden    = &Error{Code: CodeForbidden}
	ErrNotFound     = &Error{Code: CodeNotFound}
	ErrConflict     = &Error{Code: CodeConflict}
	ErrInvalid      = &Error{Code: CodeInvalid}
	ErrServer       = &Error{Code: CodeServer}
)

func (e *Error) Error() string {
	msg := e.Message
	if msg == "" && e.Err != nil {
		msg = e.Err.Error()
	}
	if msg == "" {
		msg = string(e.Code)
	}
	if e.Status != 0 {
		return fmt.Sprintf("foldstream: %s (%d %s)", msg, e.Status, e.Code)
	}
	return "foldstream: " + msg
}

func (e *Error) Unwrap() error { return e.Err }

// Is reports whether target is the sentinel of e's code.
func (e *Error) Is(target error) bool {
	t, ok := target.(*Error)
	if !ok {
		return false
	}
	return t == e || (t.Code == e.Code && t.Status == 0 && t.Message == "" && t.Err == nil && t.Fields == nil)
}

// temporary reports whether asking again might succeed.
func (e *Error) temporary() bool {
	switch {
	case e.Code == CodeNetwork || e.Code == CodeServer:
		return true
	case e.Status == http.StatusRequestTimeout || e.Status == http.StatusTooManyRequests:
		return true
	}
	return false
}

func configError(format string, args ...any) *Error {
	return &Error{Code: CodeConfig, Message: fmt.Sprintf(format, args...)}
}

func invalidError(format string, args ...any) *Error {
	return &Error{Code: CodeInvalid, Message: fmt.Sprintf(format, args...)}
}

func networkError(err error) *Error { return &Error{Code: CodeNetwork, Err: err} }

func codeForStatus(status int) ErrorCode {
	switch status {
	case http.StatusUnauthorized:
		return CodeUnauthorized
	case http.StatusForbidden:
		return CodeForbidden
	case http.StatusNotFound:
		return CodeNotFound
	case http.StatusConflict:
		return CodeConflict
	case http.StatusUnprocessableEntity:
		return CodeInvalid
	}
	if status >= 500 {
		return CodeServer
	}
	return CodeBadRequest
}
