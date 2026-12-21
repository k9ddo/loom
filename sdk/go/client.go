// Package loom calls Loom operations over HTTP.
//
// Every operation is POST /v1/<op> with a JSON body. A Client binds the org,
// namespace and agent once and uses them for operations that accept caller identity.
package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
)

// Version is the SDK version sent in User-Agent and X-Loom-SDK.
const Version = "0.2.0"

const sdkIdent = "loom-go/" + Version

// DefaultBaseURL is the server used when neither Config.BaseURL nor LOOM_BASE_URL is set.
const DefaultBaseURL = "http://localhost:7777"

// Config describes the server and the identity a Client acts as.
type Config struct {
	// BaseURL is the server, an http or https URL with a host and no "@"; blank reads
	// LOOM_BASE_URL, then DefaultBaseURL. On any other address every call returns an
	// error before a request is sent, which names this option and holds no part of
	// the address.
	BaseURL string
	// APIKey is the bearer token; blank reads LOOM_API_KEY, then a matching
	// loom login session. Legacy CLI tokens must be supplied explicitly.
	APIKey string
	// Profile uses a loom login session and its server. It cannot be combined
	// with an explicit APIKey or a BaseURL for a different server.
	Profile string

	Org       string
	Namespace string
	Agent     string

	// HTTPClient sends the requests; nil uses http.DefaultClient. The Client
	// uses a copy that answers a redirect with an *Error instead of following
	// it, unless this client sets its own CheckRedirect.
	HTTPClient *http.Client
	// Retry is copied when the client is built; nil uses DefaultRetryPolicy.
	// An invalid policy is rejected before the first request.
	Retry *RetryPolicy
	// DisablePacing disables proactive waits and automatic 429 waiting.
	DisablePacing bool
	// SessionProtection is the conversation's store. With one, the client checks every
	// answer for the mirrored mark before returning it and refuses a call marked
	// WithAutomaticCapture once the store reads anything but clean. Nil observes nothing.
	SessionProtection SessionProtectionStore
	// DeclareSessionProtection sends X-Loom-Session-Protection: v1 on every request.
	// It needs SessionProtection: without a store every call fails before a request is sent.
	DeclareSessionProtection bool
}

type clientTransport struct {
	baseURL       string
	apiKey        string
	auth          *storedSession
	authErr       error
	identity      identity
	http          *http.Client
	retry         RetryPolicy
	retryErr      error
	disablePacing bool
	// A pointer, so a client bound to a run shares its parent's pacing state.
	rateMu *sync.Mutex
	rates  map[string]rateObservation
	now    func() time.Time
	// runID is sent as X-Loom-Run-Id on every attempt; empty sends no header.
	runID string
	// A pointer, so a client bound to a run shares its parent's latch; nil without a store.
	protection        *sessionProtection
	declareProtection bool
	protectionErr     error
}

type identity struct {
	Org       string `json:"org,omitempty"`
	Namespace string `json:"namespace,omitempty"`
	Agent     string `json:"agent,omitempty"`
}

// New returns a Client for cfg.
func New(cfg Config) *Client {
	baseURL := firstNonBlank(cfg.BaseURL, os.Getenv("LOOM_BASE_URL"), DefaultBaseURL)
	home, homeErr := os.UserHomeDir()
	apiKey := firstNonBlank(cfg.APIKey, os.Getenv("LOOM_API_KEY"))
	var auth *storedSession
	var authErr error
	if homeErr != nil || !filepath.IsAbs(home) {
		if strings.TrimSpace(cfg.Profile) != "" {
			authErr = authInvalid("cannot locate credentials directory")
		}
	} else {
		baseURL, apiKey, auth, authErr = resolveCredentials(cfg, baseURL, filepath.Join(home, ".loom", "credentials"))
	}
	httpClient := http.DefaultClient
	if cfg.HTTPClient != nil {
		httpClient = cfg.HTTPClient
	}
	// A copy, so the caller's client and http.DefaultClient keep their own redirect policy.
	client := *httpClient
	if client.CheckRedirect == nil {
		// Following one would resend the memory body and the bearer token to wherever it points.
		client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	}
	checkRedirect := client.CheckRedirect
	client.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		state, _ := via[0].Context().Value(redirectStateKey{}).(*redirectState)
		err := checkRedirect(req, via)
		if state != nil {
			if err == nil {
				state.followed = true
			} else if err != http.ErrUseLastResponse {
				state.rejected = true
			}
		}
		return err
	}
	transport := client.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	client.Transport = singleAttemptTransport{transport}
	if auth != nil {
		oauthClient := *httpClient
		// Renewal has its own deadlines so an API timeout cannot lose a rotated token.
		oauthClient.Timeout = 0
		oauthClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		oauthClient.Transport = singleAttemptTransport{transport}
		auth.http = &oauthClient
		_, auth.standardTransport = transport.(*http.Transport)
		client.Transport = sessionOriginTransport{base: client.Transport, server: auth.server}
	}
	retry := DefaultRetryPolicy()
	if cfg.Retry != nil {
		retry = cfg.Retry.clone()
	}
	var protection *sessionProtection
	var protectionErr error
	if cfg.SessionProtection != nil {
		protection = &sessionProtection{store: cfg.SessionProtection}
	} else if cfg.DeclareSessionProtection {
		protectionErr = errDeclareNeedsStore
	}
	c := &Client{
		clientTransport: &clientTransport{
			baseURL:       strings.TrimRight(baseURL, "/"),
			apiKey:        apiKey,
			auth:          auth,
			authErr:       authErr,
			identity:      identity{Org: cfg.Org, Namespace: cfg.Namespace, Agent: cfg.Agent},
			http:          &client,
			retry:         retry,
			retryErr:      retry.validate(),
			disablePacing: cfg.DisablePacing,
			rateMu:        &sync.Mutex{},
			rates:         make(map[string]rateObservation),
			now:           time.Now,
			protection:    protection,
			// Declared only with a store: the header promises what the store keeps.
			declareProtection: cfg.DeclareSessionProtection && protection != nil,
			protectionErr:     protectionErr,
		},
	}
	c.initServices()
	return c
}

// WithRun returns a client that labels every call it makes with a run: each request,
// every attempt of a retried call included, carries X-Loom-Run-Id, and the server
// lists the call under that run. The label adds nothing to a request body, so a read
// is not filtered by it. The returned client shares c's HTTP client, settings,
// pacing state and session protection; c stays unlabelled.
//
// runID is trimmed with strings.TrimSpace. An id that is then empty, or that holds a
// character outside printable ASCII, cannot be a header value: the returned client
// sends no header and its calls are made unlabelled.
func (c *Client) WithRun(runID string) *Client {
	transport := *c.clientTransport
	transport.runID = runLabel(runID)
	bound := &Client{clientTransport: &transport}
	bound.initServices()
	return bound
}

// runLabel is runID as an X-Loom-Run-Id value, or "" when it cannot be one.
func runLabel(runID string) string {
	label := strings.TrimSpace(runID)
	for i := 0; i < len(label); i++ {
		if label[i] < 0x20 || label[i] > 0x7e {
			return ""
		}
	}
	return label
}

func firstNonBlank(values ...string) string {
	for _, v := range values {
		if v = strings.TrimSpace(v); v != "" {
			return v
		}
	}
	return ""
}

// call posts in to /v1/<op> and decodes a 2xx answer into out.
func (c *clientTransport) call(ctx context.Context, op string, in, out any) error {
	capture := responseCapture(ctx)
	capture.store(nil)
	retry, err := c.requestRetryPolicy(ctx)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}
	policy := operationPolicies[op]
	key, err := requestIdempotencyKey(ctx, policy)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}
	body, err := json.Marshal(in)
	if err != nil {
		return fmt.Errorf("%s: encode request: %w", op, err)
	}
	requestID, err := requestIDFor(ctx)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}
	if err := c.pace(ctx, op); err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}
	if err := c.callWithRetry(ctx, op, body, out, policy, retry, requestID, key); err != nil {
		return err
	}
	return requireCoverage(op, body, out, requestID)
}

// pastTimeOperation names the request fields that ask an operation for another time
// and the answer field that holds its coverage block.
type pastTimeOperation struct {
	fields []string
	block  string
}

// CodePastTimeNotAnswered is the Code of the Error a call returns when its request
// asked for another time and the answer carries no coverage block for that time.
const CodePastTimeNotAnswered = "PAST_TIME_NOT_ANSWERED"

// requireCoverage returns an Error when the request asked op for another time and the
// answer has no past-time coverage block, one whose clock is set: a server that did not
// read the time field served today's state. An operation whose answer never carries the
// block is not checked.
func requireCoverage(op string, body []byte, out any, requestID string) error {
	asked, ok := pastTimeOperations[op]
	if !ok {
		return nil
	}
	var request map[string]json.RawMessage
	if err := json.Unmarshal(body, &request); err != nil {
		return nil
	}
	var sent []string
	for _, field := range asked.fields {
		if present(request[field]) {
			sent = append(sent, field)
		}
	}
	if len(sent) == 0 {
		return nil
	}
	var answer map[string]json.RawMessage
	if raw, err := json.Marshal(out); err == nil {
		_ = json.Unmarshal(raw, &answer)
	}
	// Some ops answer a present-time block on every request, so the block alone proves nothing.
	var block map[string]json.RawMessage
	if present(answer[asked.block]) && json.Unmarshal(answer[asked.block], &block) == nil && present(block["clock"]) {
		return nil
	}
	return &Error{
		Op: op, Status: http.StatusOK, Code: CodePastTimeNotAnswered,
		Message: fmt.Sprintf("was sent %s and its answer carries no %s for that time: the server that answered did not read "+
			"the time field and served today's state. Send the request again; during a rolling upgrade "+
			"an older build answers this way.", strings.Join(sent, ", "), asked.block),
		Category: CategoryDependency, Retryable: true, RequestID: requestID,
	}
}

// present reports whether a JSON member was sent with a value other than null.
func present(raw json.RawMessage) bool {
	return len(raw) > 0 && string(bytes.TrimSpace(raw)) != "null"
}

func newRequestID() (string, error) {
	value, err := uuid.NewRandom()
	if err != nil {
		return "", err
	}
	return value.String(), nil
}

func (c *clientTransport) callWithRetry(
	ctx context.Context, op string, body []byte, out any, policy operationPolicy, retry RetryPolicy, requestID, key string,
) (result error) {
	ctx = context.WithValue(ctx, authAttemptsKey{}, &authAttempts{})
	_, callerKey := ctx.Value(idempotencyKeyContextKey{}).(string)
	mayHaveRun := false
	defer func() {
		// A new call generates a new key, so it cannot replay an uncertain write. An
		// operation the server keeps no replay of runs again on any resend: the server's
		// Retryable stands.
		if e, ok := result.(*Error); ok && policy.deduplicated() && !callerKey && mayHaveRun {
			e.Retryable = false
		}
	}()
	var slept, rateSlept time.Duration
	attempt := 1
	for sent := 0; ; sent++ {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("%s: %w", op, err)
		}
		err := c.postOnce(ctx, op, body, out, requestID, key, sent)
		if err == nil {
			return err
		}
		if canceled := ctx.Err(); canceled != nil {
			return fmt.Errorf("%s: %w", op, canceled)
		}
		e, ok := err.(*Error)
		if !ok {
			return err
		}
		if e.authTerminal {
			return err
		}
		mayHaveRun = mayHaveRun || requestMayHaveRun(e)
		// A receipt's refusal does not prove the original write was refused.
		if e.redirected && (retry.RetryTimeouts == RetryTimeoutNever ||
			!policy.resendable() && retry.RetryTimeouts != RetryTimeoutAlways) {
			e.Retryable = false
			return err
		}
		if e.Status == 429 {
			if c.disablePacing {
				return err
			}
			delay, allowed := retry.rateDelay(rateSlept, e.retryHint)
			if !allowed {
				return err
			}
			start := time.Now()
			if err := waitRetry(ctx, delay); err != nil {
				return fmt.Errorf("%s: %w", op, err)
			}
			rateSlept += max(delay, time.Since(start))
			continue
		}
		allowed := retry.retryStatus(e, policy)
		if e.Status == 0 && e.cause != nil {
			allowed = retry.retryNetwork(e.cause, policy)
			e.Retryable = failedDial(e.cause) ||
				(policy.resendable() || retry.RetryTimeouts == RetryTimeoutAlways) && ambiguousNetwork(e.cause)
		}
		delay, withinBudget := retry.delay(attempt, slept, e.retryHint)
		if !allowed || !withinBudget {
			if !policy.idempotent && e.Status >= 500 && !e.retryableNamed && e.Code != "AUTH_UNAVAILABLE" {
				e.Retryable = false
			}
			return err
		}
		if err := waitRetry(ctx, delay); err != nil {
			return fmt.Errorf("%s: %w", op, err)
		}
		slept += delay
		attempt++
	}
}

func (c *clientTransport) postOnce(
	ctx context.Context, op string, body []byte, out any, requestID, key string, sent int,
) (result error) {
	ctx, attempts := withAuthAttempts(ctx, sent)
	redirects := &redirectState{}
	defer func() {
		if e, ok := result.(*Error); ok {
			e.redirected = redirects.followed
		}
	}()
	ctx = context.WithValue(ctx, redirectStateKey{}, redirects)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/v1/"+op, bytes.NewReader(body))
	if err != nil {
		// The op is a constant, so the address is what did not parse. The error names
		// the option and holds no part of the address.
		return fmt.Errorf("%s: %w", op, errBaseURL)
	}
	c.setRequestHeaders(req, requestID, key, sent, "application/json", "application/json")

	resp, err := c.sendRequest(req, op, &requestID, redirects)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	rate := c.recordRate(op, resp.Header)
	raw, err := io.ReadAll(resp.Body)
	if refused := c.observe(op, raw, err, resp.StatusCode); refused != nil {
		return refused
	}
	if err != nil {
		// The HTTP status still decides retries when its error body is cut off.
		if resp.StatusCode < 200 || resp.StatusCode > 299 {
			e := errorFromResponse(op, resp.StatusCode, raw, requestID, resp.Header.Get("Retry-After"))
			e.cause = err
			return e
		}
		return networkError(op, requestID, err)
	}

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return errorFromResponse(op, resp.StatusCode, raw, requestID, resp.Header.Get("Retry-After"))
	}
	if trimmed := bytes.TrimSpace(raw); len(trimmed) == 0 || trimmed[0] != '{' {
		return invalidResponse(op, resp.StatusCode, raw, requestID)
	}
	if err := json.Unmarshal(raw, out); err != nil {
		// Most often a proxy's page. The call may have run, so it is not retryable.
		return invalidResponse(op, resp.StatusCode, raw, requestID)
	}
	// A nil *Error is never returned as an error: that error would not be nil.
	if e := notApplied(op, resp.StatusCode, body, raw, req.Header, requestID); e != nil {
		return e
	}
	responseCapture(ctx).store(responseMetadata(resp, requestID, rate, attempts.sent-1))
	return nil
}

func (c *clientTransport) setRequestHeaders(
	req *http.Request, requestID, key string, sent int, contentType, accept string,
) {
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if accept != "" {
		req.Header.Set("Accept", accept)
	}
	req.Header.Set("User-Agent", sdkIdent)
	req.Header.Set("X-Loom-SDK", sdkIdent)
	req.Header.Set("X-Request-Id", requestID)
	req.Header.Set("X-Loom-Retry-Count", strconv.Itoa(sent))
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	}
	if c.runID != "" {
		req.Header.Set("X-Loom-Run-Id", c.runID)
	}
	if c.declareProtection {
		req.Header.Set("X-Loom-Session-Protection", "v1")
	}
}

func (c *clientTransport) sendRequest(
	req *http.Request, op string, requestID *string, redirects *redirectState,
) (*http.Response, error) {
	return c.sendAuthenticated(req, op, requestID, redirects, false)
}

func responseMetadata(resp *http.Response, requestID string, rate *RateLimit, sent int) *ResponseMetadata {
	return &ResponseMetadata{
		Status: resp.StatusCode, RequestID: requestID,
		SchemaVersion:  resp.Header.Get("X-Schema-Version"),
		ServerTimingMS: appDurationMS(resp.Header.Get("Server-Timing")),
		RateLimit:      rate, Attempts: sent + 1,
		Hint: resp.Header.Get("X-Loom-Hint"), HintCode: resp.Header.Get("X-Loom-Hint-Code"),
	}
}

func invalidResponse(op string, status int, raw []byte, requestID string) *Error {
	return &Error{Op: op, Status: status, Code: CodeInvalidResponse,
		Message: snippet(raw, 200), Category: CategoryInternal, RequestID: requestID}
}

type singleAttemptTransport struct{ base http.RoundTripper }

var errBodyReplaySuppressed = errors.New("transport replay suppressed after request body read")

type redirectStateKey struct{}
type redirectState struct{ followed, rejected bool }
type redirectError struct {
	cause    error
	rejected bool
}

func (e *redirectError) Error() string { return e.cause.Error() }
func (e *redirectError) Unwrap() error { return e.cause }

type attemptBody struct {
	body io.ReadCloser
	read *atomic.Bool
}

func (b attemptBody) Read(p []byte) (int, error) {
	b.read.Store(true)
	return b.body.Read(p)
}

func (b attemptBody) Close() error { return b.body.Close() }

func (t singleAttemptTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := req.Context().Err(); err != nil {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, err
	}
	// Keep net/http's recovery before body reads, but let the SDK decide any
	// resend after consumption. The original factory still serves redirects.
	attempt := req.Clone(req.Context())
	if req.Body != nil && req.Body != http.NoBody {
		read := &atomic.Bool{}
		attempt.Body = attemptBody{body: req.Body, read: read}
		if factory := req.GetBody; factory != nil {
			attempt.GetBody = func() (io.ReadCloser, error) {
				if read.Load() {
					// net/http discards the triggering error on factory failure.
					// Consumption makes that failure ambiguous for SDK retries.
					return nil, errBodyReplaySuppressed
				}
				body, err := factory()
				if err != nil {
					return nil, err
				}
				return attemptBody{body: body, read: read}, nil
			}
		}
	}
	var stop func()
	if legacy, ok := t.base.(interface{ CancelRequest(*http.Request) }); ok {
		if _, standard := t.base.(*http.Transport); !standard {
			// Legacy cancellation identifies the request sent to the base.
			detach := context.AfterFunc(attempt.Context(), func() {
				legacy.CancelRequest(attempt)
			})
			// Cancellation may itself close the body, so cleanup cannot join it.
			stop = func() { detach() }
		}
	}
	resp, err := t.base.RoundTrip(attempt)
	if stop == nil {
		return resp, err
	}
	if err != nil || resp == nil || resp.Body == nil || resp.Body == http.NoBody {
		stop()
		if err != nil && attempt.Context().Err() != nil {
			err = attempt.Context().Err()
		}
		return resp, err
	}
	response := *resp
	response.Body = cancelForwardingBody{ReadCloser: resp.Body, ctx: attempt.Context(), stop: stop}
	return &response, nil
}

type cancelForwardingBody struct {
	io.ReadCloser
	ctx  context.Context
	stop func()
}

func (b cancelForwardingBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil {
		b.stop()
		if err != io.EOF && b.ctx.Err() != nil {
			err = b.ctx.Err()
		}
	}
	return n, err
}

func (b cancelForwardingBody) Close() error {
	b.stop()
	return b.ReadCloser.Close()
}
