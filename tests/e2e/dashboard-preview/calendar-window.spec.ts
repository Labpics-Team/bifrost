import { expect, test } from '@playwright/test'

test.use({ timezoneId: 'UTC' })

test('Reads the new Today at local midnight without refetching the same window', async ({ baseURL, context, page }) => {
  if (!baseURL) throw new Error('Dashboard preview URL is required')
  const origin = new URL(baseURL).origin
  const timezone = 'America/New_York', team = 'team-a'
  // New York has already switched to summer time. The browser's own calendar day is different.
  const midnight = Date.parse('2026-03-09T04:00:00Z')
  const previous = { timestamp: '2026-03-09T03:45:00Z', cost: 2.95, count: 11 }
  const current = { timestamp: '2026-03-09T04:00:00Z', cost: 0.55, count: 2 }
  const volume = '/api/logs/histogram', cost = '/api/logs/histogram/cost'
  const mcpVolume = '/api/mcp-logs/histogram', mcpCost = '/api/mcp-logs/histogram/cost'
  const primary = [volume, cost, mcpVolume, mcpCost]
  const requests: string[] = []
  let respondToNewWindow!: () => void
  const newWindow = new Promise<void>((resolve) => { respondToNewWindow = resolve })
  const mockReads = new Map<string, unknown>([
    ['/api/config', { is_db_connected: true, is_logs_connected: true, client_config: {}, framework_config: {}, disable_onboarding: true }],
    ['/api/session/is-auth-enabled', { is_auth_enabled: false }],
    ['/api/version', '0.0.0'],
    ['/api/providers', { providers: [] }],
    ['/api/logs/filterdata', { teams: [{ id: team, name: 'Team A' }] }],
    ['/api/mcp-logs/filterdata', { teams: [{ id: team, name: 'Team A' }], tool_names: [], server_labels: [] }],
  ])

  await context.addInitScript((zone) => {
    localStorage.setItem('bifrost.timezone', zone)
    localStorage.setItem('logs-filter-sidebar-collapsed', 'true')
    localStorage.setItem('mcp-filter-sidebar-collapsed', 'true')
  }, timezone)
  await context.routeWebSocket('**/*', (socket) => socket.close())
  await context.route('**/*', async (route) => {
    const { origin: seen, pathname, searchParams } = new URL(route.request().url())
    if (seen !== origin) return route.abort()
    if (!pathname.startsWith('/api/')) return route.continue()
    if (route.request().method() !== 'GET') return route.abort()
    if (mockReads.has(pathname)) return route.fulfill({ json: mockReads.get(pathname) })
    if (primary.includes(pathname)) {
      const isToday = searchParams.get('period') === 'today'
      if (isToday) {
        expect(Object.fromEntries(searchParams)).toEqual({ period: 'today', timezone, team_ids: team })
        requests.push(pathname)
      }
      const afterMidnight = isToday && (await page.evaluate(() => Date.now())) >= midnight
      if (afterMidnight) await newWindow
      const { timestamp, cost: spend, count } = afterMidnight ? current : previous
      const bucket = pathname.endsWith('/cost') ? { total_cost: spend, by_model: { fixture: spend } } : { count, success: count, error: 0 }
      return route.fulfill({ json: { buckets: [{ timestamp, ...bucket }], models: ['fixture'], bucket_size_seconds: 60 } })
    }
    if (pathname === '/api/mcp-logs/histogram/top-tools') return route.fulfill({ json: { tools: [] } })
    if (pathname === '/api/logs/stats') return route.fulfill({ json: { total_requests: 11, cache_hit_rate_total_requests: 0 } })
    if (pathname.startsWith('/api/logs/histogram/')) return route.fulfill({ json: { buckets: [], models: [], bucket_size_seconds: 60 } })
    return route.fulfill({ status: 404, json: { message: 'No Dashboard fixture for this request' } })
  })

  const byId = (id: string) => page.getByTestId(id)
  const expectTotal = async (card: string, value: string) => {
    await byId('dashboard-filter-daterange').focus()
    await byId(card + '-total-trigger').focus()
    await expect(byId(card + '-total-tooltip').getByRole('tooltip')).toHaveText(value)
    await page.keyboard.press('Escape')
  }
  const overviewTotals = async (spend: string, requests: string) => {
    await expectTotal('chart-cost-total', spend)
    await expectTotal('chart-log-volume', requests)
  }
  const counts = () => primary.map((path) => requests.filter((request) => request === path).length)
  const switchTab = async (tab: string) => {
    await byId('dashboard-tab-' + tab).click()
    await expect(byId('dashboard-tab-' + tab)).toHaveAttribute('data-state', 'active')
  }
  const label = byId('dashboard-filter-daterange')
  const activeTeamCount = page.getByRole('button', { name: 'Show filters' }).getByText('1', { exact: true })

  try {
    await page.goto('/workspace/dashboard?period=1h&team_ids=' + team)
    await expect(label).toBeVisible()
    // Load the app before replacing the clock so TZDate keeps its native Date superclass.
    await page.clock.install({ time: new Date(midnight - 35_000) })
    await label.click()
    await byId('datepicker-preset-btn-today').click()
    await expect(label).toContainText('Today')
    await expect(activeTeamCount).toBeVisible()
    await overviewTotals('$2.95', '11')
    expect(counts()).toEqual([1, 1, 0, 0])
    await switchTab('mcp')
    await expect(activeTeamCount).toBeVisible()
    await expectTotal('chart-mcp-cost', '$2.95')
    await switchTab('overview')
    await overviewTotals('$2.95', '11')
    expect(counts()).toEqual([1, 1, 1, 1])

    // Keep Overview open and cross midnight within the cache's normal retention window.
    const now = await page.evaluate(() => Date.now())
    expect(now).toBeLessThan(midnight)
    await page.clock.fastForward(midnight - now + 5_000)
    await expect.poll(counts).toEqual([2, 2, 1, 1])
    await expect(byId('chart-cost-total-total')).toHaveCount(0)
    await expect(byId('chart-log-volume-total')).toHaveCount(0)
    await expect(label).toContainText('Today')

    respondToNewWindow()
    await overviewTotals('$0.55', '2')
    await switchTab('mcp')
    await expectTotal('chart-mcp-cost', '$0.55')
    await expectTotal('chart-mcp-volume', '2')
    await switchTab('overview')
    await overviewTotals('$0.55', '2')
    expect(counts()).toEqual([2, 2, 2, 2])
  } finally {
    respondToNewWindow()
  }
})
