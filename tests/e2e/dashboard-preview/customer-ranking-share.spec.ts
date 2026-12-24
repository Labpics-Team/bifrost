import { expect, test } from '@playwright/test'

test('Customer ranking shares include customers outside the top 100', async ({ context, page, baseURL }) => {
  const origin = new URL(baseURL!).origin
  const path = '/api/logs/rankings/by-dimension'
  const team = { id: 'team-a', name: 'Team A' }
  const trend = { has_previous_period: false, requests_trend: 0, tokens_trend: null, cost_trend: null, latency_trend: 0, throughput_trend: 0 }
  const customer = (id: string, name: string, requests: number) => ({
    id, name, total_requests: requests, total_tokens: requests * 10, total_cost: requests, trend,
  })
  // 200 requests; ten belong to both Atlas and Beacon. These counts describe the selected Team.
  const rankings = [
    customer('atlas', 'Customer Atlas', 50), customer('beacon', 'Customer Beacon', 11),
    ...Array.from({ length: 149 }, (_, i) => customer('customer-' + i, 'Customer ' + i, 1)),
  ]
  const reads = new Map<string, unknown>([
    ['/api/config', { is_db_connected: true, is_logs_connected: true, client_config: {}, framework_config: {}, disable_onboarding: true }],
    ['/api/session/is-auth-enabled', { is_auth_enabled: false }],
    ['/api/version', '0.0.0'],
    ['/api/providers', { providers: [] }],
    ['/api/logs/filterdata', { teams: [team] }],
  ])
  await context.routeWebSocket('**/*', socket => socket.close())
  await context.route('**/*', route => {
    const url = new URL(route.request().url()), query = url.searchParams
    if (url.origin !== origin) return route.abort()
    if (!url.pathname.startsWith('/api/')) return route.continue()
    if (route.request().method() !== 'GET') return route.abort()
    if (reads.has(url.pathname)) return route.fulfill({ json: reads.get(url.pathname) })
    if (url.pathname === path && query.get('team_ids') === team.id && query.get('dimension') === 'customer') {
      return route.fulfill({ json: {
        dimension: 'customer', total_actual_requests: 200, total_attributed_requests: 210,
        rankings: query.get('all') === 'true' ? rankings : rankings.slice(0, Number(query.get('limit'))),
      } })
    }
    return route.fulfill({ status: 404, json: { message: 'Not part of this Dashboard fixture' } })
  })

  await page.goto('/workspace/dashboard?period=1h&tab=customer-rankings&team_ids=' + team.id)
  const chart = page.getByTestId('dashboard-customer-rankings-top-chart')
  const table = page.getByTestId('dashboard-customer-rankings-table')
  await expect(table.getByRole('rowgroup').last().getByRole('row')).toHaveCount(100)
  for (const [chip, count] of [['total', '200'], ['secondary-total', '210']]) {
    const total = page.getByTestId('dashboard-customer-rankings-top-chart-' + chip)
    await expect.poll(async () => (await total.ariaSnapshot()).replace(/\s/g, '')).toContain(count)
  }
  await expect(table.getByRole('row').filter({ hasText: 'Customer Atlas' })).toContainText('50')
  // 50/210, not 50/159 (visible rows) or 50/200 (unique requests).
  await expect(chart.getByText('23.8%', { exact: true })).toBeVisible()
})
