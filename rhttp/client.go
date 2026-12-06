package rhttp

import (
	"context"
	"errors"
	"io"
	"net/http"
	"time"
)

var ErrClientCreation = errors.New("client creation failed: requires an http.Client or a custom Handler")

// HttpHandler adapts a standard net/http client into the resilience Handler interface.
// The request is cancelled at the earlier of RequestDeadline and TryDeadline,
// so a slow attempt is cut off instead of only being judged after it returns.
// The deadline also covers reading the body; closing the body releases it.
func HttpHandler(c *http.Client) Handler {
	return func(r Request) (*http.Response, error) {
		dl := earliest(r.RequestDeadline, r.TryDeadline)
		if dl == 0 {
			return c.Do(r.Req)
		}
		ctx, cancel := context.WithDeadline(r.Req.Context(), time.Unix(0, dl))
		resp, err := c.Do(r.Req.WithContext(ctx))
		if err != nil {
			cancel()
			return resp, err
		}
		resp.Body = cancelOnClose{ReadCloser: resp.Body, cancel: cancel}
		return resp, nil
	}
}

// earliest returns the earlier of two deadlines, 0 meaning none.
func earliest(a, b int64) int64 {
	if a == 0 || (b != 0 && b < a) {
		return b
	}
	return a
}

// cancelOnClose releases a request's deadline context when its body is closed.
type cancelOnClose struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (b cancelOnClose) Close() error {
	err := b.ReadCloser.Close()
	b.cancel()
	return err
}

// Pipeline defines the configuration for building a resilience chain.
// The order of execution follows: Limiter -> CircuitBreaker -> Timeout -> Retry -> Hedge -> Handler.
type Pipeline struct {
	HttpClient            *http.Client // The underlying HTTP client to use.
	HttpHandler           Handler      // An optional custom handler (useful for testing or non-HTTP protocols).
	Timeout               Middleware   // Global timeout enforcement.
	Retry                 Middleware   // Sequential retry logic with backoff.
	Hedge                 Middleware   // Parallel hedging strategy.
	Limiter               Middleware   // Rate limiting or concurrency control.
	CircuitBreaker        Middleware   // Fault tolerance and failure isolation.
	Classifier            Middleware
	RetryHedgeFanoutLimit int            // Fan-out control when Retry+Hedge are both set: >0 wraps retry around hedge; <=0 runs retry alone (hedge disabled) so Retry is never silently dropped.
	Retry429Policy        Retry429Policy // Policy for handling HTTP 429 responses during retries.
}

// Retry429Policy controls whether HTTP 429 responses should be retried.
type Retry429Policy int

const (
	Retry429Never Retry429Policy = iota
	Retry429Default
	Retry429Always
)

// NewClient assembles a resilience pipeline into a functional Client.
// It chains middlewares in the correct order to ensure optimal protection and performance.
func NewClient(pipeline Pipeline) (*Client, error) {
	var h Handler
	if pipeline.HttpHandler != nil {
		h = pipeline.HttpHandler
	} else if pipeline.HttpClient != nil {
		h = HttpHandler(pipeline.HttpClient)
	} else {
		return nil, ErrClientCreation
	}

	// Chain order: Handler -> Hedge -> Retry -> Timeout -> CircuitBreaker -> Limiter.
	// Last added middleware becomes the outermost layer in the call stack.
	if pipeline.Hedge != nil && pipeline.Retry != nil {
		h = wrapHedgeWithRetryLimit(pipeline.Hedge, pipeline.Retry, h, pipeline.RetryHedgeFanoutLimit)
	} else {
		if pipeline.Hedge != nil {
			h = pipeline.Hedge(h)
		}

		if pipeline.Retry != nil {
			h = pipeline.Retry(h)
		}
	}

	if pipeline.Timeout != nil {
		h = pipeline.Timeout(h)
	}

	if pipeline.CircuitBreaker != nil {
		h = pipeline.CircuitBreaker(h)
	}

	if pipeline.Classifier != nil {
		h = pipeline.Classifier(h)
	}

	if pipeline.Limiter != nil {
		h = pipeline.Limiter(h)
	}

	return &Client{
		chain: h,
	}, nil
}

// wrapHedgeWithRetryLimit composes hedge and retry middleware while allowing the caller
// to cap the combined fan-out when both strategies are enabled.
//
// A fanoutLimit > 0 wraps retry around hedge (bounded combined fan-out).
// A fanoutLimit <= 0 disables the combined path and runs retry alone so the
// retry policy is never silently dropped.
func wrapHedgeWithRetryLimit(hedgeMW, retryMW Middleware, next Handler, fanoutLimit int) Handler {
	return func(req Request) (*http.Response, error) {
		if hedgeMW != nil {
			if retryMW != nil {
				if fanoutLimit > 0 {
					return retryMW(hedgeMW(next))(req)
				}
				return retryMW(next)(req)
			}
			return hedgeMW(next)(req)
		}
		return retryMW(next)(req)
	}
}
