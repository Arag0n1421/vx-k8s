package virtax

import (
	"context"
	"errors"
	"fmt"
	"strings"

	commonpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/common"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Sentinel errors returned (wrapped) by Client calls and helpers so callers can
// branch reliably with errors.Is regardless of underlying gRPC transport details.
var (
	ErrNotFound           = errors.New("virtax: not found")
	ErrAlreadyExists      = errors.New("virtax: already exists")
	ErrUnavailable        = errors.New("virtax: unavailable")
	ErrPreconditionFailed = errors.New("virtax: failed precondition")
	ErrPermissionDenied   = errors.New("virtax: permission denied")
	ErrUnauthenticated    = errors.New("virtax: unauthenticated")
	ErrInvalidArgument    = errors.New("virtax: invalid argument")
	ErrResourceExhausted  = errors.New("virtax: resource exhausted")
	ErrDeadlineExceeded   = errors.New("virtax: deadline exceeded")
	ErrCanceled           = errors.New("virtax: canceled")
	ErrLayerDepthExceeded = errors.New("virtax: copy-on-write layer depth exceeded")
	ErrNotGiven           = errors.New("virtax: required field not given")
	ErrInvalidPhase       = errors.New("virtax: invalid machine phase")
	ErrEmptyToken         = errors.New("virtax: bearer token must not be empty")
	ErrMissingTarget      = errors.New("virtax: target address must not be empty")
	ErrConflictingTLS     = errors.New("virtax: WithInsecure and WithTLSConfig cannot both be set")
	ErrStreamClosed       = errors.New("virtax: stream closed unexpectedly")
)

// Error captures a Virtax RPC failure along with its gRPC status code, RPC
// method name, decoded status details, and mapped sentinel error.
type Error struct {
	Method   string
	Code     codes.Code
	Message  string
	Details  []any
	Sentinel error
	Cause    error
}

// Error implements the error interface.
func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Method != "" {
		return fmt.Sprintf("virtax %s: %s (%s)", e.Method, e.Message, e.Code)
	}
	return fmt.Sprintf("virtax: %s (%s)", e.Message, e.Code)
}

// Unwrap returns the underlying sentinel error so errors.Is matches sentinel
// categories cleanly.
func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	if e.Sentinel != nil {
		return e.Sentinel
	}
	return e.Cause
}

// Is allows specialized Virtax sentinels (ErrLayerDepthExceeded, ErrNotGiven)
// to also match their parent gRPC-derived sentinel categories.
func (e *Error) Is(target error) bool {
	if e == nil {
		return false
	}
	switch target {
	case ErrPreconditionFailed:
		return e.Code == codes.FailedPrecondition || e.Sentinel == ErrPreconditionFailed || e.Sentinel == ErrLayerDepthExceeded
	case ErrInvalidArgument:
		return e.Code == codes.InvalidArgument || e.Sentinel == ErrInvalidArgument || e.Sentinel == ErrNotGiven
	}
	return false
}

// GRPCStatus exposes the underlying gRPC status code for interoperability with
// google.golang.org/grpc/status.FromError.
func (e *Error) GRPCStatus() *status.Status {
	if e == nil {
		return status.New(codes.OK, "")
	}
	if st, ok := status.FromError(e.Cause); ok {
		return st
	}
	return status.New(e.Code, e.Message)
}

// WrapError maps a gRPC or context error returned by method into a *Error
// carrying the corresponding sentinel. A nil error returns nil.
func WrapError(method string, err error) error {
	if err == nil {
		return nil
	}
	var existing *Error
	if errors.As(err, &existing) {
		return err
	}
	if errors.Is(err, context.Canceled) {
		return &Error{
			Method:   method,
			Code:     codes.Canceled,
			Message:  err.Error(),
			Sentinel: ErrCanceled,
			Cause:    err,
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return &Error{
			Method:   method,
			Code:     codes.DeadlineExceeded,
			Message:  err.Error(),
			Sentinel: ErrDeadlineExceeded,
			Cause:    err,
		}
	}
	st, ok := status.FromError(err)
	if !ok {
		return &Error{
			Method:  method,
			Code:    codes.Unknown,
			Message: err.Error(),
			Cause:   err,
		}
	}
	details := st.Details()
	sentinel := codeToSentinel(st.Code())
	if st.Code() == codes.FailedPrecondition && strings.Contains(strings.ToLower(st.Message()), "layer depth") {
		sentinel = ErrLayerDepthExceeded
	}
	for _, d := range details {
		if _, isNotGiven := d.(*commonpb.NotGiven); isNotGiven {
			sentinel = ErrNotGiven
			break
		}
	}
	return &Error{
		Method:   method,
		Code:     st.Code(),
		Message:  st.Message(),
		Details:  details,
		Sentinel: sentinel,
		Cause:    err,
	}
}

func codeToSentinel(code codes.Code) error {
	switch code {
	case codes.NotFound:
		return ErrNotFound
	case codes.AlreadyExists:
		return ErrAlreadyExists
	case codes.Unavailable:
		return ErrUnavailable
	case codes.FailedPrecondition:
		return ErrPreconditionFailed
	case codes.PermissionDenied:
		return ErrPermissionDenied
	case codes.Unauthenticated:
		return ErrUnauthenticated
	case codes.InvalidArgument:
		return ErrInvalidArgument
	case codes.ResourceExhausted:
		return ErrResourceExhausted
	case codes.DeadlineExceeded:
		return ErrDeadlineExceeded
	case codes.Canceled:
		return ErrCanceled
	default:
		return nil
	}
}

// StatusCode returns the gRPC status code associated with err, or codes.OK if
// err is nil and codes.Unknown if err carries no gRPC status.
func StatusCode(err error) codes.Code {
	if err == nil {
		return codes.OK
	}
	var vxErr *Error
	if errors.As(err, &vxErr) {
		return vxErr.Code
	}
	if errors.Is(err, context.Canceled) {
		return codes.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return codes.DeadlineExceeded
	}
	if st, ok := status.FromError(err); ok {
		return st.Code()
	}
	return codes.Unknown
}

// IsNotFound reports whether err represents a missing Virtax resource.
func IsNotFound(err error) bool {
	return errors.Is(err, ErrNotFound) || StatusCode(err) == codes.NotFound
}

// IsAlreadyExists reports whether err represents a resource conflict.
func IsAlreadyExists(err error) bool {
	return errors.Is(err, ErrAlreadyExists) || StatusCode(err) == codes.AlreadyExists
}

// IsUnavailable reports whether err represents a transient control-plane or
// transport unavailability.
func IsUnavailable(err error) bool {
	return errors.Is(err, ErrUnavailable) || StatusCode(err) == codes.Unavailable
}

// IsPreconditionFailed reports whether err represents a state precondition
// failure (such as wrong machine phase, unready point, or layer depth limit).
func IsPreconditionFailed(err error) bool {
	return errors.Is(err, ErrPreconditionFailed) || StatusCode(err) == codes.FailedPrecondition
}

// IsLayerDepthExceeded reports whether err indicates the copy-on-write snapshot
// chain depth limit was reached.
func IsLayerDepthExceeded(err error) bool {
	if errors.Is(err, ErrLayerDepthExceeded) {
		return true
	}
	if IsPreconditionFailed(err) {
		return strings.Contains(strings.ToLower(err.Error()), "layer depth")
	}
	return false
}

// IsNotGiven reports whether err indicates a required proto field was omitted
// per virtax.NotGiven semantics.
func IsNotGiven(err error) bool {
	return errors.Is(err, ErrNotGiven)
}

// IsPermissionDenied reports whether err represents an authorization denial.
func IsPermissionDenied(err error) bool {
	return errors.Is(err, ErrPermissionDenied) || StatusCode(err) == codes.PermissionDenied
}

// IsUnauthenticated reports whether err represents a missing or invalid token.
func IsUnauthenticated(err error) bool {
	return errors.Is(err, ErrUnauthenticated) || StatusCode(err) == codes.Unauthenticated
}

// IsResourceExhausted reports whether err represents worker capacity or quota
// exhaustion.
func IsResourceExhausted(err error) bool {
	return errors.Is(err, ErrResourceExhausted) || StatusCode(err) == codes.ResourceExhausted
}

// IsRetryable reports whether err carries a transient status code eligible for
// bounded retry on idempotent operations.
func IsRetryable(err error) bool {
	switch StatusCode(err) {
	case codes.Unavailable, codes.ResourceExhausted, codes.DeadlineExceeded:
		return true
	default:
		return false
	}
}
