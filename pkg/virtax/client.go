package virtax

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"net"
	"strings"
	"time"

	accesspb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/access"
	clustercontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/cluster"
	diskpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/disk"
	fspb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/fs"
	gatewaypb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/gateway"
	guestservicepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/guest_service"
	hostpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/host"
	hostservicepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/host_service"
	insidepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/inside"
	machinecontrolpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/machine"
	networkpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/network"
	pointpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/point"
	portpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/port"
	rangepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/range"
	secretpb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/secret"
	zonepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/zone"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
)

// DefaultKeepaliveParams returns HTTP/2 keepalive settings tuned for long-lived
// Virtax Cluster/Events watch streams and idle control-plane connections.
func DefaultKeepaliveParams() keepalive.ClientParameters {
	return keepalive.ClientParameters{
		Time:                30 * time.Second,
		Timeout:             10 * time.Second,
		PermitWithoutStream: true,
	}
}

// RetryPolicy controls bounded exponential backoff with full jitter for unary
// idempotent RPCs.
type RetryPolicy struct {
	// MaxAttempts is the total number of attempts including the initial call.
	// Values <= 1 disable retries.
	MaxAttempts int
	// InitialBackoff is the base upper bound for the first retry sleep.
	InitialBackoff time.Duration
	// MaxBackoff caps the exponential backoff upper bound.
	MaxBackoff time.Duration
	// Multiplier scales the backoff upper bound on each subsequent retry.
	Multiplier float64
	// RetryCodes lists gRPC codes eligible for retry. When empty, Unavailable,
	// ResourceExhausted, and server-originated DeadlineExceeded are retried.
	RetryCodes []codes.Code
	// ExtraIdempotentMethods opts in additional full gRPC method names
	// (e.g. "/virtax.control.machine.Machine/Start") to automatic retry.
	ExtraIdempotentMethods map[string]bool
	// JitterFn optionally overrides jitter sampling for deterministic tests.
	// Given max >= 0, it must return a duration in [0, max].
	JitterFn func(max time.Duration) time.Duration
}

// DefaultRetryPolicy returns the SDK's default bounded full-jitter retry policy.
func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{
		MaxAttempts:    4,
		InitialBackoff: 50 * time.Millisecond,
		MaxBackoff:     2 * time.Second,
		Multiplier:     2.0,
		RetryCodes: []codes.Code{
			codes.Unavailable,
			codes.ResourceExhausted,
			codes.DeadlineExceeded,
		},
	}
}

func (p RetryPolicy) normalize() RetryPolicy {
	if p.MaxAttempts <= 0 {
		p.MaxAttempts = 1
	}
	if p.InitialBackoff <= 0 {
		p.InitialBackoff = 50 * time.Millisecond
	}
	if p.MaxBackoff <= 0 {
		p.MaxBackoff = 2 * time.Second
	}
	if p.MaxBackoff < p.InitialBackoff {
		p.MaxBackoff = p.InitialBackoff
	}
	if p.Multiplier < 1.0 {
		p.Multiplier = 2.0
	}
	if len(p.RetryCodes) == 0 {
		p.RetryCodes = []codes.Code{
			codes.Unavailable,
			codes.ResourceExhausted,
			codes.DeadlineExceeded,
		}
	}
	if p.JitterFn == nil {
		p.JitterFn = fullJitter
	}
	return p
}

func (p RetryPolicy) shouldRetryCode(code codes.Code) bool {
	for _, c := range p.RetryCodes {
		if c == code {
			return true
		}
	}
	return false
}

func (p RetryPolicy) backoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	scaled := float64(p.InitialBackoff) * math.Pow(p.Multiplier, float64(attempt-1))
	maxWait := time.Duration(scaled)
	if scaled >= float64(p.MaxBackoff) || maxWait <= 0 {
		maxWait = p.MaxBackoff
	}
	return p.JitterFn(maxWait)
}

func fullJitter(max time.Duration) time.Duration {
	if max <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(int64(max) + 1))
}

// idempotentCallOption marks a single RPC invocation as safe to retry under
// the client's RetryPolicy even if it is not in the default read-only allowlist.
type idempotentCallOption struct {
	grpc.EmptyCallOption
}

// WithIdempotentCall explicitly marks a single RPC call as safe to retry on
// transient errors.
func WithIdempotentCall() grpc.CallOption {
	return idempotentCallOption{}
}

func hasIdempotentCallOption(opts []grpc.CallOption) bool {
	for _, o := range opts {
		if _, ok := o.(idempotentCallOption); ok {
			return true
		}
	}
	return false
}

// defaultIdempotentMethods enumerates read-only / inherently idempotent Virtax
// v0.1.19 unary RPCs. Mutating non-idempotent RPCs (Create, Copy, Capture,
// Remove, Move, Back, Resize, Plug, Unplug, Set, SetAll, Join, Leave, etc.)
// are intentionally excluded unless the caller opts in.
var defaultIdempotentMethods = map[string]bool{
	"/virtax.control.machine.Machine/Get":         true,
	"/virtax.control.machine.Machine/List":        true,
	"/virtax.control.disk.Disk/Get":               true,
	"/virtax.control.disk.Disk/List":              true,
	"/virtax.control.disk.Disk/Ready":             true,
	"/virtax.control.point.Point/Get":             true,
	"/virtax.control.point.Point/List":            true,
	"/virtax.control.point.Point/Ready":           true,
	"/virtax.control.network.Network/Get":         true,
	"/virtax.control.network.Network/List":        true,
	"/virtax.control.host.Host/Get":               true,
	"/virtax.control.host.Host/List":              true,
	"/virtax.control.host.Host/Ready":             true,
	"/virtax.control.cluster.Cluster/Nodes":       true,
	"/virtax.control.cluster.Cluster/Node":        true,
	"/virtax.control.cluster.Cluster/Version":     true,
	"/virtax.control.cluster.Cluster/Pool":        true,
	"/virtax.control.cluster.Cluster/Totals":      true,
	"/virtax.control.host_service.HostService/Get":   true,
	"/virtax.control.host_service.HostService/List":  true,
	"/virtax.control.guest_service.GuestService/Get": true,
	"/virtax.control.guest_service.GuestService/List": true,
	"/virtax.control.secret.Secret/GetStore":      true,
	"/virtax.control.secret.Secret/ListStores":    true,
	"/virtax.control.secret.Secret/Get":           true,
	"/virtax.control.secret.Secret/List":          true,
	"/virtax.control.fs.Fs/Stat":                  true,
	"/virtax.control.fs.Fs/Realpath":              true,
}

func (p RetryPolicy) isIdempotent(method string, opts []grpc.CallOption) bool {
	if hasIdempotentCallOption(opts) {
		return true
	}
	if defaultIdempotentMethods[method] {
		return true
	}
	if p.ExtraIdempotentMethods != nil && p.ExtraIdempotentMethods[method] {
		return true
	}
	return false
}

type bearerCredentials struct {
	headerValue   string
	allowInsecure bool
}

func (c bearerCredentials) GetRequestMetadata(_ context.Context, _ ...string) (map[string]string, error) {
	return map[string]string{
		"authorization": c.headerValue,
	}, nil
}

func (c bearerCredentials) RequireTransportSecurity() bool {
	return !c.allowInsecure
}

type clientConfig struct {
	token              string
	tokenSet           bool
	tlsConfig          *tls.Config
	insecure           bool
	logger             *slog.Logger
	retryPolicy        RetryPolicy
	keepalive          keepalive.ClientParameters
	dialOpts           []grpc.DialOption
	defaultCallTimeout time.Duration
	contextDialer      func(context.Context, string) (net.Conn, error)
}

// Option configures a Virtax Client created with New.
type Option func(*clientConfig)

// WithToken configures bearer token authentication ("authorization: Bearer <token>").
// By default RequireTransportSecurity is enforced; pair with WithInsecure only
// for explicit intra-cluster plaintext connections or local mock tests.
func WithToken(token string) Option {
	return func(c *clientConfig) {
		c.token = token
		c.tokenSet = true
	}
}

// WithTLSConfig configures TLS (including optional custom CAs or mTLS client
// certificates). The provided config is cloned to prevent shared mutation races.
func WithTLSConfig(cfg *tls.Config) Option {
	return func(c *clientConfig) {
		if cfg != nil {
			c.tlsConfig = cfg.Clone()
		} else {
			c.tlsConfig = nil
		}
	}
}

// WithInsecure explicitly opts in to plaintext gRPC (for intra-cluster port 7400
// or in-process test servers) and allows bearer tokens without TLS.
func WithInsecure() Option {
	return func(c *clientConfig) {
		c.insecure = true
	}
}

// WithLogger sets a structured slog logger for retry and watch observability.
// When nil, logging is discarded.
func WithLogger(logger *slog.Logger) Option {
	return func(c *clientConfig) {
		c.logger = logger
	}
}

// WithRetryPolicy overrides the default bounded full-jitter retry policy.
func WithRetryPolicy(policy RetryPolicy) Option {
	return func(c *clientConfig) {
		c.retryPolicy = policy
	}
}

// WithKeepalive overrides the default HTTP/2 keepalive parameters.
func WithKeepalive(params keepalive.ClientParameters) Option {
	return func(c *clientConfig) {
		c.keepalive = params
	}
}

// WithDialOptions appends extra google.golang.org/grpc dial options.
func WithDialOptions(opts ...grpc.DialOption) Option {
	return func(c *clientConfig) {
		c.dialOpts = append(c.dialOpts, opts...)
	}
}

// WithDefaultCallTimeout applies a per-attempt deadline when the caller context
// does not already carry an earlier deadline.
func WithDefaultCallTimeout(d time.Duration) Option {
	return func(c *clientConfig) {
		c.defaultCallTimeout = d
	}
}

// WithContextDialer overrides the underlying network dialer (for example,
// google.golang.org/grpc/test/bufconn in tests or Unix domain sockets).
func WithContextDialer(dialer func(context.Context, string) (net.Conn, error)) Option {
	return func(c *clientConfig) {
		c.contextDialer = dialer
	}
}

// Client is a concurrency-safe gRPC client for the Virtax v0.1.19 control API.
// Service fields expose generated gRPC client interfaces so callers can both
// issue raw RPCs and substitute mocks in unit tests.
type Client struct {
	conn   *grpc.ClientConn
	target string
	logger *slog.Logger
	retry  RetryPolicy

	Machines      machinecontrolpb.MachineClient
	Disks         diskpb.DiskClient
	Points        pointpb.PointClient
	Networks      networkpb.NetworkClient
	Hosts         hostpb.HostClient
	Inside        insidepb.InsideClient
	Cluster       clustercontrolpb.ClusterClient
	HostServices  hostservicepb.HostServiceClient
	GuestServices guestservicepb.GuestServiceClient
	Secrets       secretpb.SecretClient
	Fs            fspb.FsClient
	Access        accesspb.AccessClient
	Ports         portpb.PortClient
	Gateways      gatewaypb.GatewayClient
	Zones         zonepb.ZoneClient
	Ranges        rangepb.RangeClient
}

// New constructs a Virtax control-plane Client targeting addr (e.g.
// "10.0.0.10:7400", "api.virtax.example:443", or "passthrough:///bufnet").
// It uses grpc.NewClient (non-blocking lazy connection) and attaches bearer
// auth, keepalive, retry, and error-wrapping interceptors.
func New(target string, opts ...Option) (*Client, error) {
	if strings.TrimSpace(target) == "" {
		return nil, ErrMissingTarget
	}

	cfg := &clientConfig{
		logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		retryPolicy: DefaultRetryPolicy(),
		keepalive:   DefaultKeepaliveParams(),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}
	if cfg.logger == nil {
		cfg.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if cfg.insecure && cfg.tlsConfig != nil {
		return nil, ErrConflictingTLS
	}
	if cfg.tokenSet && strings.TrimSpace(cfg.token) == "" {
		return nil, ErrEmptyToken
	}

	policy := cfg.retryPolicy.normalize()

	var dialOpts []grpc.DialOption
	if cfg.insecure {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	} else if cfg.tlsConfig != nil {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(cfg.tlsConfig)))
	} else {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			MinVersion: tls.VersionTLS12,
		})))
	}

	if cfg.tokenSet {
		dialOpts = append(dialOpts, grpc.WithPerRPCCredentials(bearerCredentials{
			headerValue:   "Bearer " + cfg.token,
			allowInsecure: cfg.insecure,
		}))
	}

	dialOpts = append(dialOpts,
		grpc.WithKeepaliveParams(cfg.keepalive),
		grpc.WithChainUnaryInterceptor(unaryRetryInterceptor(policy, cfg.defaultCallTimeout, cfg.logger)),
		grpc.WithChainStreamInterceptor(streamWrapInterceptor()),
	)
	if cfg.contextDialer != nil {
		dialOpts = append(dialOpts, grpc.WithContextDialer(cfg.contextDialer))
	}
	dialOpts = append(dialOpts, cfg.dialOpts...)

	conn, err := grpc.NewClient(target, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("virtax: dial %q: %w", target, err)
	}

	return &Client{
		conn:          conn,
		target:        target,
		logger:        cfg.logger,
		retry:         policy,
		Machines:      machinecontrolpb.NewMachineClient(conn),
		Disks:         diskpb.NewDiskClient(conn),
		Points:        pointpb.NewPointClient(conn),
		Networks:      networkpb.NewNetworkClient(conn),
		Hosts:         hostpb.NewHostClient(conn),
		Inside:        insidepb.NewInsideClient(conn),
		Cluster:       clustercontrolpb.NewClusterClient(conn),
		HostServices:  hostservicepb.NewHostServiceClient(conn),
		GuestServices: guestservicepb.NewGuestServiceClient(conn),
		Secrets:       secretpb.NewSecretClient(conn),
		Fs:            fspb.NewFsClient(conn),
		Access:        accesspb.NewAccessClient(conn),
		Ports:         portpb.NewPortClient(conn),
		Gateways:      gatewaypb.NewGatewayClient(conn),
		Zones:         zonepb.NewZoneClient(conn),
		Ranges:        rangepb.NewRangeClient(conn),
	}, nil
}

// Conn returns the underlying gRPC client connection for advanced integrations
// such as health checks or custom interceptors.
func (c *Client) Conn() *grpc.ClientConn {
	if c == nil {
		return nil
	}
	return c.conn
}

// Target returns the target address passed to New.
func (c *Client) Target() string {
	if c == nil {
		return ""
	}
	return c.target
}

// Close closes the underlying gRPC connection. It is nil-safe.
func (c *Client) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

func unaryRetryInterceptor(policy RetryPolicy, defaultTimeout time.Duration, logger *slog.Logger) grpc.UnaryClientInterceptor {
	return func(
		ctx context.Context,
		method string,
		req, reply any,
		cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker,
		opts ...grpc.CallOption,
	) error {
		idempotent := policy.isIdempotent(method, opts)
		maxAttempts := 1
		if idempotent {
			maxAttempts = policy.MaxAttempts
		}

		var lastErr error
		for attempt := 1; attempt <= maxAttempts; attempt++ {
			if err := ctx.Err(); err != nil {
				return WrapError(method, err)
			}

			callCtx := ctx
			var cancel context.CancelFunc
			if defaultTimeout > 0 {
				if deadline, hasDeadline := ctx.Deadline(); !hasDeadline || time.Until(deadline) > defaultTimeout {
					callCtx, cancel = context.WithTimeout(ctx, defaultTimeout)
				}
			}

			err := invoker(callCtx, method, req, reply, cc, opts...)
			if cancel != nil {
				cancel()
			}
			if err == nil {
				return nil
			}
			lastErr = err

			if attempt == maxAttempts {
				break
			}

			// Never retry if the caller's own context has already expired or been canceled.
			if ctx.Err() != nil {
				return WrapError(method, ctx.Err())
			}

			st, ok := status.FromError(err)
			if !ok || !policy.shouldRetryCode(st.Code()) {
				break
			}

			sleep := policy.backoff(attempt)
			logger.Debug("retrying virtax unary rpc",
				slog.String("method", method),
				slog.Int("attempt", attempt),
				slog.Int("max_attempts", maxAttempts),
				slog.String("code", st.Code().String()),
				slog.Duration("backoff", sleep),
			)
			if err := sleepWithContext(ctx, sleep); err != nil {
				return WrapError(method, err)
			}
		}
		return WrapError(method, lastErr)
	}
}

func streamWrapInterceptor() grpc.StreamClientInterceptor {
	return func(
		ctx context.Context,
		desc *grpc.StreamDesc,
		cc *grpc.ClientConn,
		method string,
		streamer grpc.Streamer,
		opts ...grpc.CallOption,
	) (grpc.ClientStream, error) {
		cs, err := streamer(ctx, desc, cc, method, opts...)
		if err != nil {
			return nil, WrapError(method, err)
		}
		return &wrappingClientStream{
			ClientStream: cs,
			method:       method,
		}, nil
	}
}

type wrappingClientStream struct {
	grpc.ClientStream
	method string
}

func (w *wrappingClientStream) SendMsg(m any) error {
	err := w.ClientStream.SendMsg(m)
	if err == nil || errors.Is(err, io.EOF) {
		return err
	}
	return WrapError(w.method, err)
}

func (w *wrappingClientStream) RecvMsg(m any) error {
	err := w.ClientStream.RecvMsg(m)
	if err == nil || errors.Is(err, io.EOF) {
		return err
	}
	return WrapError(w.method, err)
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
