// Package probes executes Kubernetes StartupProbe, ReadinessProbe, and
// LivenessProbe handlers (Exec via Virtax Inside.Exec, TCPSocket, and HTTPGet)
// with faithful InitialDelaySeconds, PeriodSeconds, TimeoutSeconds,
// SuccessThreshold, and FailureThreshold semantics.
package probes

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/Arag0n1421/vx-k8s/pkg/virtax"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

const (
	defaultPeriodSeconds     = 10
	defaultTimeoutSeconds    = 1
	defaultSuccessThreshold  = 1
	defaultFailureThreshold  = 3
	maxDrainBodyBytes        = 4096
)

// DialFunc matches net.Dialer.DialContext so TCPSocket probes are cleanly
// testable without opening external network sockets.
type DialFunc func(ctx context.Context, network, addr string) (net.Conn, error)

// Config configures a probe Runner.
type Config struct {
	Client     *virtax.Client
	DialFunc   DialFunc
	HTTPClient *http.Client
	Logger     *slog.Logger
}

// Target identifies the running microVM and container being probed.
type Target struct {
	MachineID string
	PodIP     string
	Container corev1.Container
	ProbeName string // "startup", "readiness", or "liveness"
}

// Result reports the outcome of a single probe execution.
type Result struct {
	Success bool
	Message string
	Err     error
}

// Spec holds normalized probe timing parameters converted from corev1.Probe.
type Spec struct {
	Handler          corev1.ProbeHandler
	InitialDelay     time.Duration
	Period           time.Duration
	Timeout          time.Duration
	SuccessThreshold int32
	FailureThreshold int32
}

// NormalizeSpec converts a Kubernetes corev1.Probe into a Spec applying
// canonical Kubernetes defaults (period=10s, timeout=1s, success=1, failure=3).
func NormalizeSpec(p *corev1.Probe) Spec {
	if p == nil {
		return Spec{}
	}
	period := p.PeriodSeconds
	if period <= 0 {
		period = defaultPeriodSeconds
	}
	timeout := p.TimeoutSeconds
	if timeout <= 0 {
		timeout = defaultTimeoutSeconds
	}
	success := p.SuccessThreshold
	if success <= 0 {
		success = defaultSuccessThreshold
	}
	failure := p.FailureThreshold
	if failure <= 0 {
		failure = defaultFailureThreshold
	}
	delay := p.InitialDelaySeconds
	if delay < 0 {
		delay = 0
	}
	return Spec{
		Handler:          p.ProbeHandler,
		InitialDelay:     time.Duration(delay) * time.Second,
		Period:           time.Duration(period) * time.Second,
		Timeout:          time.Duration(timeout) * time.Second,
		SuccessThreshold: success,
		FailureThreshold: failure,
	}
}

// Runner executes Kubernetes probes against Virtax microVMs.
type Runner struct {
	client     *virtax.Client
	dialFunc   DialFunc
	httpClient *http.Client
	logger     *slog.Logger
}

// NewRunner constructs a Runner with safe defaults (no keep-alive pooling,
// no automatic HTTP redirects to match Kubernetes 3xx=pass semantics and avoid
// SSRF redirect hopping).
func NewRunner(cfg Config) *Runner {
	dial := cfg.DialFunc
	if dial == nil {
		d := &net.Dialer{}
		dial = d.DialContext
	}
	hc := cfg.HTTPClient
	if hc == nil {
		tr := &http.Transport{
			DisableKeepAlives: true,
			DialContext:       dial,
		}
		hc = &http.Client{
			Transport: tr,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &Runner{
		client:     cfg.Client,
		dialFunc:   dial,
		httpClient: hc,
		logger:     logger,
	}
}

// CheckOnce runs a single probe attempt against target honoring spec.Timeout.
func (r *Runner) CheckOnce(ctx context.Context, target Target, spec Spec) Result {
	timeout := spec.Timeout
	if timeout <= 0 {
		timeout = defaultTimeoutSeconds * time.Second
	}
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	switch {
	case spec.Handler.Exec != nil:
		return r.runExec(probeCtx, target, spec.Handler.Exec, timeout)
	case spec.Handler.TCPSocket != nil:
		return r.runTCP(probeCtx, target, spec.Handler.TCPSocket)
	case spec.Handler.HTTPGet != nil:
		return r.runHTTP(probeCtx, target, spec.Handler.HTTPGet)
	case spec.Handler.GRPC != nil:
		return Result{Success: false, Message: "gRPC probe handler is not supported", Err: errors.New("grpc probe handler not supported")}
	default:
		return Result{Success: false, Message: "probe handler is empty", Err: errors.New("empty probe handler")}
	}
}

// WaitForSuccess runs probe repeatedly after InitialDelaySeconds until it
// achieves SuccessThreshold consecutive successes, exhausts FailureThreshold
// consecutive failures, or ctx is canceled.
func (r *Runner) WaitForSuccess(ctx context.Context, target Target, probe *corev1.Probe) error {
	if probe == nil {
		return nil
	}
	return r.waitForSuccessSpec(ctx, target, NormalizeSpec(probe))
}

func (r *Runner) waitForSuccessSpec(ctx context.Context, target Target, spec Spec) error {
	if spec.InitialDelay > 0 {
		if err := sleepCtx(ctx, spec.InitialDelay); err != nil {
			return err
		}
	}
	var (
		okStreak   int32
		failStreak int32
		lastMsg    string
	)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		res := r.CheckOnce(ctx, target, spec)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if res.Success {
			okStreak++
			failStreak = 0
			if okStreak >= spec.SuccessThreshold {
				return nil
			}
		} else {
			failStreak++
			okStreak = 0
			lastMsg = res.Message
			if lastMsg == "" && res.Err != nil {
				lastMsg = res.Err.Error()
			}
			if failStreak >= spec.FailureThreshold {
				return fmt.Errorf("%s probe for container %q failed %d consecutive times: %s",
					probeLabel(target.ProbeName), target.Container.Name, failStreak, lastMsg)
			}
		}
		if err := sleepCtx(ctx, spec.Period); err != nil {
			return err
		}
	}
}

// WatchCallbacks receives asynchronous events from WatchLiveness.
type WatchCallbacks struct {
	// OnResult is called after every probe check (optional).
	OnResult func(res Result)
	// OnFailureThreshold is called once consecutive failures reach
	// FailureThreshold; after it returns, the failure counter resets so the
	// next restart cycle starts clean.
	OnFailureThreshold func(ctx context.Context, last Result)
}

// WatchLiveness runs probe in a loop until ctx is canceled, triggering
// callbacks.OnFailureThreshold after FailureThreshold consecutive failures.
func (r *Runner) WatchLiveness(ctx context.Context, target Target, probe *corev1.Probe, cb WatchCallbacks) {
	if probe == nil {
		return
	}
	r.watchLivenessSpec(ctx, target, NormalizeSpec(probe), cb)
}

func (r *Runner) watchLivenessSpec(ctx context.Context, target Target, spec Spec, cb WatchCallbacks) {
	if spec.InitialDelay > 0 {
		if err := sleepCtx(ctx, spec.InitialDelay); err != nil {
			return
		}
	}
	var failStreak int32
	for {
		if ctx.Err() != nil {
			return
		}
		res := r.CheckOnce(ctx, target, spec)
		if ctx.Err() != nil {
			return
		}
		if cb.OnResult != nil {
			cb.OnResult(res)
		}
		if res.Success {
			failStreak = 0
		} else {
			failStreak++
			if failStreak >= spec.FailureThreshold {
				failStreak = 0
				if cb.OnFailureThreshold != nil {
					cb.OnFailureThreshold(ctx, res)
				}
			}
		}
		if err := sleepCtx(ctx, spec.Period); err != nil {
			return
		}
	}
}

func (r *Runner) runExec(ctx context.Context, target Target, action *corev1.ExecAction, timeout time.Duration) Result {
	if r.client == nil {
		err := errors.New("virtax client not configured for exec probe")
		return Result{Success: false, Message: err.Error(), Err: err}
	}
	if len(action.Command) == 0 {
		err := errors.New("exec probe command is empty")
		return Result{Success: false, Message: err.Error(), Err: err}
	}
	res, err := r.client.ExecInMachine(ctx, target.MachineID, action.Command, virtax.ExecOptions{
		Timeout: timeout,
	})
	if err != nil {
		return Result{Success: false, Message: fmt.Sprintf("exec error: %v", err), Err: err}
	}
	if res.ExitCode != 0 {
		msg := strings.TrimSpace(string(res.Stderr))
		if msg == "" {
			msg = strings.TrimSpace(string(res.Stdout))
		}
		if msg == "" {
			msg = fmt.Sprintf("exit code %d", res.ExitCode)
		} else {
			msg = fmt.Sprintf("exit code %d: %s", res.ExitCode, msg)
		}
		return Result{Success: false, Message: msg}
	}
	return Result{Success: true, Message: "exec probe succeeded"}
}

func (r *Runner) runTCP(ctx context.Context, target Target, action *corev1.TCPSocketAction) Result {
	host := strings.TrimSpace(action.Host)
	if host == "" {
		host = strings.TrimSpace(target.PodIP)
	}
	if host == "" {
		err := errors.New("pod IP not assigned for tcpSocket probe")
		return Result{Success: false, Message: err.Error(), Err: err}
	}
	port, err := resolvePort(action.Port, target.Container)
	if err != nil {
		return Result{Success: false, Message: err.Error(), Err: err}
	}
	addr := net.JoinHostPort(host, strconv.Itoa(port))
	conn, err := r.dialFunc(ctx, "tcp", addr)
	if err != nil {
		return Result{Success: false, Message: fmt.Sprintf("tcp dial %s failed: %v", addr, err), Err: err}
	}
	_ = conn.Close()
	return Result{Success: true, Message: fmt.Sprintf("tcp dial %s succeeded", addr)}
}

func (r *Runner) runHTTP(ctx context.Context, target Target, action *corev1.HTTPGetAction) Result {
	host := strings.TrimSpace(action.Host)
	if host == "" {
		host = strings.TrimSpace(target.PodIP)
	}
	if host == "" {
		err := errors.New("pod IP not assigned for httpGet probe")
		return Result{Success: false, Message: err.Error(), Err: err}
	}
	port, err := resolvePort(action.Port, target.Container)
	if err != nil {
		return Result{Success: false, Message: err.Error(), Err: err}
	}
	scheme := "http"
	if action.Scheme == corev1.URISchemeHTTPS {
		scheme = "https"
	}
	rawPath := action.Path
	if rawPath == "" {
		rawPath = "/"
	} else if !strings.HasPrefix(rawPath, "/") {
		rawPath = "/" + rawPath
	}
	pathPart, rawQuery := rawPath, ""
	if idx := strings.IndexByte(rawPath, '?'); idx >= 0 {
		pathPart = rawPath[:idx]
		rawQuery = rawPath[idx+1:]
	}
	u := &url.URL{
		Scheme:   scheme,
		Host:     net.JoinHostPort(host, strconv.Itoa(port)),
		Path:     pathPart,
		RawQuery: rawQuery,
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return Result{Success: false, Message: fmt.Sprintf("build http probe request: %v", err), Err: err}
	}
	for _, h := range action.HTTPHeaders {
		if h.Name == "" {
			continue
		}
		if strings.EqualFold(h.Name, "Host") {
			req.Host = h.Value
			continue
		}
		req.Header.Add(h.Name, h.Value)
	}
	resp, err := r.httpClient.Do(req)
	if err != nil {
		return Result{Success: false, Message: fmt.Sprintf("http GET %s failed: %v", u.String(), err), Err: err}
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxDrainBodyBytes))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode >= 200 && resp.StatusCode < 400 {
		return Result{Success: true, Message: fmt.Sprintf("http status %d", resp.StatusCode)}
	}
	return Result{Success: false, Message: fmt.Sprintf("http probe returned status %d", resp.StatusCode)}
}

func resolvePort(p intstr.IntOrString, c corev1.Container) (int, error) {
	switch p.Type {
	case intstr.Int:
		if p.IntVal < 1 || p.IntVal > 65535 {
			return 0, fmt.Errorf("invalid numeric probe port %d", p.IntVal)
		}
		return int(p.IntVal), nil
	case intstr.String:
		name := strings.TrimSpace(p.StrVal)
		if name == "" {
			return 0, errors.New("probe port name is empty")
		}
		for _, cp := range c.Ports {
			if cp.Name == name && cp.ContainerPort >= 1 && cp.ContainerPort <= 65535 {
				return int(cp.ContainerPort), nil
			}
		}
		if num, err := strconv.Atoi(name); err == nil && num >= 1 && num <= 65535 {
			return num, nil
		}
		return 0, fmt.Errorf("named probe port %q not found on container %q", name, c.Name)
	default:
		return 0, fmt.Errorf("unsupported probe port type %d", p.Type)
	}
}

func probeLabel(name string) string {
	if name == "" {
		return "probe"
	}
	return name
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
