// SPDX-License-Identifier: Apache-2.0

//go:build integration

package interpret

// SetStrategyBudgetCeilingForTest makes every shortestPath component
// dispatch with both of traverse's strategy budgets set to ceiling (see
// strategyBudgetCeiling), until the returned function restores the previous
// value. Compiled only under the integration build tag; not for production
// use.
func SetStrategyBudgetCeilingForTest(ceiling int) (restore func()) {
	previous := strategyBudgetCeiling.Swap(int64(ceiling))
	return func() { strategyBudgetCeiling.Store(previous) }
}
