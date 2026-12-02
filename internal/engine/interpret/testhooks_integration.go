// SPDX-License-Identifier: Apache-2.0

//go:build integration

package interpret

// SetStrategyBudgetOverrideForTest makes every shortestPath component
// dispatch with both of traverse's strategy budgets set to budget (see
// strategyBudgetOverrideForTest), until the returned function restores the
// previous value; zero restores the production budgets. Compiled only under
// the integration build tag; not for production use.
func SetStrategyBudgetOverrideForTest(budget int) (restore func()) {
	previous := strategyBudgetOverrideForTest.Swap(int64(budget))
	return func() { strategyBudgetOverrideForTest.Store(previous) }
}
