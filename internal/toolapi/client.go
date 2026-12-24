// SPDX-License-Identifier: Apache-2.0

// Package toolapi talks to BloodHound's tool API (metrics port, default 2112):
// graph driver switching and the Neo4j <-> PostgreSQL migrator.
package toolapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Transport performs one HTTP request without a body and returns status and body.
type Transport interface {
	Do(ctx context.Context, method, url string) (status int, body []byte, err error)
}

// HTTPTransport uses net/http directly (tests, or when the port is published).
type HTTPTransport struct {
	Client *http.Client
}

func (s HTTPTransport) Do(ctx context.Context, method, url string) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, url, nil)
	if err != nil {
		return 0, nil, err
	}
	client := s.Client
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	return resp.StatusCode, body, err
}

// Client drives the migrator endpoints.
type Client struct {
	BaseURL   string
	Transport Transport
}

const (
	StateIdle      = "idle"
	StateMigrating = "migrating"
	StateCanceling = "canceling"
)

func (c Client) do(ctx context.Context, method, path string) (int, []byte, error) {
	return c.Transport.Do(ctx, method, strings.TrimRight(c.BaseURL, "/")+path)
}

func (c Client) put(ctx context.Context, path string) error {
	status, body, err := c.do(ctx, http.MethodPut, path)
	if err != nil {
		return fmt.Errorf("PUT %s: %w", path, err)
	}
	if status < 200 || status >= 300 {
		return fmt.Errorf("PUT %s: HTTP %d: %s", path, status, strings.TrimSpace(string(body)))
	}
	return nil
}

// StartNeoToPG asks BloodHound to migrate the graph from Neo4j to PostgreSQL.
func (c Client) StartNeoToPG(ctx context.Context) error {
	return c.put(ctx, "/pg-migration/neo-to-pg")
}

// SwitchToPG makes PostgreSQL the active graph driver (writes the database_switch row to "pg").
func (c Client) SwitchToPG(ctx context.Context) error {
	return c.put(ctx, "/graph-db/switch/pg")
}

// Status returns the migrator state: idle, migrating or canceling.
func (c Client) Status(ctx context.Context) (string, error) {
	status, body, err := c.do(ctx, http.MethodGet, "/pg-migration/status")
	if err != nil {
		return "", fmt.Errorf("GET /pg-migration/status: %w", err)
	}
	if status != http.StatusOK {
		return "", fmt.Errorf("GET /pg-migration/status: HTTP %d: %s", status, strings.TrimSpace(string(body)))
	}
	var payload struct {
		State string `json:"state"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return "", fmt.Errorf("decoding migration status %q: %w", body, err)
	}
	return payload.State, nil
}

// toleratedStatusFailures is how many status requests in a row may fail before
// WaitUntilIdle gives up. A migration can take hours and is asked about every
// few seconds, each time through a container of its own, so a request that
// fails once says little about the migration.
const toleratedStatusFailures = 5

// WaitUntilIdle polls Status until it reports idle or the timeout passes. It
// asks again after a failed request, up to toleratedStatusFailures in a row,
// and returns the error of the next one. A request that fails because ctx is
// done, or past the timeout, is returned at once.
func (c Client) WaitUntilIdle(ctx context.Context, poll, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	failures := 0
	for {
		state, err := c.Status(ctx)
		switch {
		case err != nil:
			failures++
			if ctx.Err() != nil || failures > toleratedStatusFailures || time.Now().After(deadline) {
				return err
			}
		case state == StateIdle:
			return nil
		case time.Now().After(deadline):
			return stillMigratingError{state: state, timeout: timeout}
		default:
			failures = 0
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(poll):
		}
	}
}

// stillMigratingError is WaitUntilIdle's error for a migrator that did not
// return to idle within the timeout.
type stillMigratingError struct {
	state   string
	timeout time.Duration
}

func (e stillMigratingError) Error() string {
	return fmt.Sprintf("migration still %q after %s", e.state, e.timeout)
}

// cancelTimeout bounds the cancel request MigrateNeoToPG sends once it has
// stopped waiting; the tool API answers it at once.
const cancelTimeout = time.Minute

// MigrateNeoToPG runs the whole flow: start, wait for idle, switch driver to pg.
// The migrator reports errors only through the server log, so after it returns
// to idle the caller must verify the graph is populated (the installer counts nodes).
//
// A wait that ends without the migrator idle -- past the timeout, or with ctx
// done (an interrupt) -- cancels the migration on the server
// (PUT /pg-migration/cancel), which would otherwise go on inserting into
// PostgreSQL behind an install that has already given up on it. The cancel
// runs on a context detached from ctx, which is done in the second case,
// with a bound of its own. When the wait ends because the status requests kept
// failing (toleratedStatusFailures), their error is returned as it is: the
// migrator's state is then unknown, and a cancel of one that is idle fails.
func (c Client) MigrateNeoToPG(ctx context.Context, poll, timeout time.Duration) error {
	if err := c.StartNeoToPG(ctx); err != nil {
		return err
	}
	if err := c.WaitUntilIdle(ctx, poll, timeout); err != nil {
		var still stillMigratingError
		if ctx.Err() == nil && !errors.As(err, &still) {
			return err
		}
		cancelCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), cancelTimeout)
		defer stop()
		if cancelErr := c.put(cancelCtx, "/pg-migration/cancel"); cancelErr != nil {
			return fmt.Errorf("%w (cancelling the migration on the server failed too, so it may still be running: %v)", err, cancelErr)
		}
		return fmt.Errorf("%w (the migration was cancelled on the server)", err)
	}
	return c.SwitchToPG(ctx)
}
