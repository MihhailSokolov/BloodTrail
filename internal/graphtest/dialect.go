// SPDX-License-Identifier: Apache-2.0

package graphtest

import "github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"

// TestDialect is the dialect a test that builds an engine runs it with: the one the test binary's
// own dawgs maps to, so a suite run under an alternate module file exercises that version's
// rules. Unlike the rest of this package it carries no integration build tag, so unit tests that
// build an engine use the same helper.
func TestDialect() dialect.Dialect { return dialect.Linked() }
