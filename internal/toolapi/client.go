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
		return refusedError{path: path, status: status, body: strings.TrimSpace(string(body))}
	}
	return nil
}

// refusedError is a request the server answered with anything but success, as
// opposed to one it may or may not have received.
type refusedError struct {
	path   string
	status int
	body   string
}

func (e refusedError) Error() string {
	return fmt.Sprintf("PUT %s: HTTP %d: %s", e.path, e.status, e.body)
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
			return fmt.Errorf("migration still %q after %s", state, timeout)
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

// cancelTimeout bounds the cancel request MigrateNeoToPG sends once it has
// stopped waiting; the tool API answers it at once.
const cancelTimeout = time.Minute

// MigrateNeoToPG runs the whole flow: start, wait for idle, switch driver to pg.
// The migrator reports errors only through the server log, so after it returns
// to idle the caller must verify the graph is populated (the installer counts nodes).
//
// Whenever it stops without having seen the migrator idle again -- past the
// timeout, with ctx done (an interrupt), after status requests that kept
// failing, or on a start request that got no answer and may still have reached
// the server -- it cancels the migration there (PUT /pg-migration/cancel),
// which would otherwise go on inserting into PostgreSQL behind an install that
// has already given up on it. Only a start the server refused is left alone:
// what its migrator does then is not this migration. The cancel runs on a
// context detached from ctx, which may be done, with a bound of its own.
func (c Client) MigrateNeoToPG(ctx context.Context, poll, timeout time.Duration) error {
	if err := c.StartNeoToPG(ctx); err != nil {
		var refused refusedError
		if errors.As(err, &refused) {
			return err
		}
		return c.cancelAfter(ctx, err)
	}
	if err := c.WaitUntilIdle(ctx, poll, timeout); err != nil {
		return c.cancelAfter(ctx, err)
	}
	return c.SwitchToPG(ctx)
}

// cancelAfter cancels the migration on the server after err, and returns err
// with what came of that. BloodHound refuses to cancel when its migrator is
// idle, which is then no failure of the cancel, but does not settle that
// nothing runs either: a start request may still be on its way.
func (c Client) cancelAfter(ctx context.Context, err error) error {
	cancelCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), cancelTimeout)
	defer stop()
	cancelErr := c.put(cancelCtx, "/pg-migration/cancel")
	var refused refusedError
	switch {
	case cancelErr == nil:
		return fmt.Errorf("%w (the migration was cancelled on the server)", err)
	case errors.As(cancelErr, &refused):
		return fmt.Errorf("%w (asked to cancel the migration, the server answered that it has no migration to cancel: %v; if one started after that it may still be running, until the server restarts)", err, cancelErr)
	}
	return fmt.Errorf("%w (cancelling the migration on the server failed too, so it may still be running, until the server restarts: %v)", err, cancelErr)
}
