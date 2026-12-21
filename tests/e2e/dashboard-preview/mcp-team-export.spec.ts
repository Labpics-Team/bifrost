import { readFileSync } from 'node:fs'
import { expect, test } from '@playwright/test'

test('Keeps MCP totals and CSV on the selected team', async ({ baseURL, context, page }) => {
  if (!baseURL) throw new Error('Dashboard preview URL is required')
  const origin = new URL(baseURL).origin
  const tool = 'tool-1', server = 'test-client-1', provider = 'fixture-llm'
  const timestamp = '2026-01-15T11:30:00Z'
  const teams = [{ id: 'team-a', name: 'Team A' }, { id: 'team-b', name: 'Team B' }]
  const calls = [
    { team: 'team-a', cost: 1.25 }, { team: 'team-a', cost: 2.50 }, { team: 'team-b', cost: 11.25 },
  ]
  let finishTeamB!: () => void
  const teamBReady = new Promise<void>((resolve) => { finishTeamB = resolve })
  const mockReads = new Map<string, unknown>([
    ['/api/config', { is_db_connected: true, is_logs_connected: true, client_config: {}, framework_config: {}, disable_onboarding: true }],
    ['/api/session/is-auth-enabled', { is_auth_enabled: false }],
    ['/api/version', '0.0.0'],
    ['/api/providers', { providers: [{ name: provider }] }],
  ])
  // Serve the built assets, but keep all app traffic local to this HTTP fixture.
  await context.routeWebSocket('**/*', (socket) => socket.close())
  await context.route('**/*', async (route) => {
    const { origin: requestOrigin, pathname, searchParams } = new URL(route.request().url())
    if (requestOrigin !== origin) return route.abort()
    if (!pathname.startsWith('/api/')) return route.continue()
    if (route.request().method() !== 'GET') return route.abort()
    if (mockReads.has(pathname)) return route.fulfill({ json: mockReads.get(pathname) })
    if (!/^\/api\/mcp-logs\/(?:filterdata|histogram(?:\/cost|\/top-tools)?)$/.test(pathname)) {
      return route.fulfill({ status: 404, json: { message: 'No Dashboard fixture for this request' } })
    }
    if (pathname.endsWith('/filterdata')) {
      return route.fulfill({ json: { teams, tool_names: [tool], server_labels: [server] } })
    }

    const team = searchParams.get('team_ids')
    const matching = searchParams.get('tool_names') === tool && searchParams.get('server_labels') === server &&
      !searchParams.has('providers') ? calls.filter((call) => !team || call.team === team) : []
    if (team === 'team-b') await teamBReady
    const count = matching.length
    const cost = matching.reduce((sum, call) => sum + call.cost, 0)
    if (pathname.endsWith('/top-tools')) return route.fulfill({ json: { tools: [{ tool_name: tool, count, cost }] } })
    const bucket = pathname.endsWith('/cost') ? { total_cost: cost } : { count, success: count, error: 0 }
    return route.fulfill({ json: { buckets: [{ timestamp, ...bucket }], bucket_size_seconds: 3600 } })
  })
  await page.clock.setFixedTime(new Date('2026-01-15T12:00:00Z'))

  const byId = (id: string) => page.getByTestId(id)
  const expectTotal = async (card: string, value: string) => {
    await byId(card + '-total-trigger').focus()
    await expect(byId(card + '-total-tooltip').getByRole('tooltip')).toHaveText(value)
    await page.keyboard.press('Escape')
  }
  const exportCsv = async () => {
    await byId('dashboard-export-trigger').click()
    await byId('export-csv-item').hover()
    await byId('export-csv-current-tab').click()
  }
  const teamRow = (id: string) => byId('mcp-teams-filter-checkbox-' + id)
  const providerCheckbox = byId('providers-filter-checkbox-' + provider).getByRole('checkbox')
  await page.goto('/workspace/dashboard?' + new URLSearchParams({
    providers: provider, mcp_tool_names: tool, mcp_server_labels: server, period: '1h',
  }))
  await expect(providerCheckbox).toHaveAttribute('data-state', 'checked')
  await byId('dashboard-tab-mcp').click()
  await expect(byId('providers-filter-toggle')).toHaveCount(0)
  await byId('mcp-teams-filter-toggle').click()

  try {
    await teamRow('team-a').click()
    await expectTotal('chart-mcp-volume', '2')
    await expectTotal('chart-mcp-cost', '$3.75')
    const firstDownload = page.waitForEvent('download')
    await exportCsv()
    const firstCsv = readFileSync(await (await firstDownload).path(), 'utf8')
    expect(firstCsv).toContain('"Tool Name","Execution Count","Cost ($)"\n"tool-1","2","3.75"')
    expect(firstCsv).toContain('"Timestamp","Total Cost ($)"\n"' + timestamp + '","3.75"')

    await teamRow('team-a').click()
    await teamRow('team-b').click()
    await expect(teamRow('team-b').getByRole('checkbox')).toHaveAttribute('data-state', 'checked')
    await expect(byId('chart-mcp-volume-total')).toHaveCount(0)
    await expect(byId('chart-mcp-cost-total')).toHaveCount(0)
    const secondDownload = page.waitForEvent('download')
    await exportCsv()
    await expect(byId('dashboard-export-trigger')).toBeDisabled()
    finishTeamB()
    await expectTotal('chart-mcp-volume', '1')
    await expectTotal('chart-mcp-cost', '$11.25')
    const secondCsv = readFileSync(await (await secondDownload).path(), 'utf8')
    expect(secondCsv).toContain('"Tool Name","Execution Count","Cost ($)"\n"tool-1","1","11.25"')
    expect(secondCsv).toContain('"Timestamp","Total Cost ($)"\n"' + timestamp + '","11.25"')
    expect(secondCsv).not.toContain('"3.75"')
  } finally {
    finishTeamB()
  }

  await byId('dashboard-tab-overview').click()
  await expect(providerCheckbox).toHaveAttribute('data-state', 'checked')
  await byId('dashboard-tab-mcp').click()
  await expect(teamRow('team-b').getByRole('checkbox')).toHaveAttribute('data-state', 'checked')
})

test.describe('MCP Logs navigation', () => {
  test.use({ timezoneId: 'America/New_York' })

  test('Keeps a configured Team and absolute dates opening MCP Logs', async ({ baseURL, context, page }) => {
    if (!baseURL) throw new Error('Dashboard preview URL is required')
    const origin = new URL(baseURL).origin
    const initialTimezone = 'UTC', fallbackTimezone = 'America/New_York'
    const start = '2026-11-01T05:30:00.000Z', end = '2026-11-01T06:30:00.000Z'
    const team = { id: 'ops+east/%2F night', name: 'Ops East + Night Shift' }
    const archive = { id: 'ops+east// night', name: 'Ops East Archive' }
    const teams = [team, archive]
    const later = '2026-11-01T06:20:00.000Z'
    // Both selected-Team rows show 01:20 in New York; only the later instant is in range.
    const rows = [
      { entry: team, tool: 'east-night-probe', at: later },
      { entry: archive, tool: 'archive-probe', at: later },
      { entry: team, tool: 'earlier-fold-probe', at: '2026-11-01T05:20:00.000Z' },
    ].map(({ entry, tool, at }, i) => ({
      id: 'fixture-mcp-' + i, team_id: entry.id, team_name: entry.name, tool_name: tool,
      server_label: 'fixture-server', timestamp: at, created_at: at, status: 'success',
    }))
    const reads = new Map<string, unknown>([
      ['/api/config', { is_db_connected: true, is_logs_connected: true, client_config: {}, framework_config: {}, disable_onboarding: true }],
      ['/api/session/is-auth-enabled', { is_auth_enabled: false }],
      ['/api/version', '0.0.0'],
      ['/api/providers', { providers: [] }],
      ['/api/mcp-logs/filterdata', { teams, tool_names: [], server_labels: [] }],
      ['/api/mcp-logs/histogram/top-tools', { tools: [] }],
    ])
    await page.addInitScript((zone) => {
      if (localStorage.getItem('bifrost.timezone') === null) localStorage.setItem('bifrost.timezone', zone)
    }, initialTimezone)
    await context.routeWebSocket('**/*', (socket) => socket.close())
    await context.route('**/*', async (route) => {
      const { origin: requestOrigin, pathname, searchParams } = new URL(route.request().url())
      if (requestOrigin !== origin) return route.abort()
      if (!pathname.startsWith('/api/')) return route.continue()
      if (route.request().method() !== 'GET') return route.abort()
      if (reads.has(pathname)) return route.fulfill({ json: reads.get(pathname) })
      if (pathname.startsWith('/api/mcp-logs/histogram')) {
        return route.fulfill({ json: { buckets: [], bucket_size_seconds: 3600 } })
      }
      const selected = searchParams.get('team_ids')
      const from = Date.parse(searchParams.get('start_time') ?? '')
      const to = Date.parse(searchParams.get('end_time') ?? '')
      const logs = rows.filter((row) => {
        const at = Date.parse(row.timestamp)
        return (!selected || row.team_id === selected) && from <= at && at <= to
      })
      if (pathname === '/api/mcp-logs') {
        return route.fulfill({ json: { logs, has_logs: true, pagination: { offset: 0, limit: 25, total_count: logs.length } } })
      }
      if (pathname === '/api/mcp-logs/stats') {
        return route.fulfill({ json: {
          total_executions: logs.length, success_count: logs.length, error_count: 0,
          cancelled_count: 0, success_rate: logs.length ? 1 : 0, average_latency: 0, total_cost: 0,
        } })
      }
      return route.fulfill({ status: 404, json: { message: 'No Dashboard fixture for this request' } })
    })

    await page.clock.setFixedTime(new Date('2026-11-01T07:00:00Z'))
    const bounds = new URLSearchParams({
      start_time: String(Date.parse(start) / 1000), end_time: String(Date.parse(end) / 1000),
    })
    await page.goto('/workspace/dashboard?tab=mcp&' + bounds)
    await page.getByTestId('mcp-teams-filter-toggle').click()
    const row = page.getByTestId('mcp-teams-filter-checkbox-ops-east-2f-night')
    await expect(row).toContainText(team.name)
    await row.click()
    await expect(row.getByRole('checkbox')).toHaveAttribute('data-state', 'checked')
    // Wait for the chosen Team to be in the history entry, not just the optimistic checkbox.
    await expect.poll(() => new URL(page.url()).searchParams.get('team_ids')).toBe(encodeURIComponent(team.id))
    const dashboardUrl = page.url()

    const expectScope = (url: string, timezone: string) => {
      const params = new URL(url).searchParams
      expect([params.get('team_ids'), params.get('start_time'), params.get('end_time'), params.get('timezone')])
        .toEqual([team.id, start, end, timezone])
      expect(params.has('period')).toBe(false)
    }
    const expectMCPRequest = async (navigate: () => Promise<unknown>, timezone: string) => {
      const pending = page.waitForRequest((request) => {
        const url = new URL(request.url())
        return request.method() === 'GET' && url.origin === origin && url.pathname === '/api/mcp-logs'
      })
      await navigate()
      expectScope((await pending).url(), timezone)
      await expect(page.getByText('east-night-probe', { exact: true })).toBeVisible()
      await expect(page.getByText('earlier-fold-probe', { exact: true })).toHaveCount(0)
      await expect(page.getByText('archive-probe', { exact: true })).toHaveCount(0)
    }

    await expectMCPRequest(() => page.getByTestId('sidebar-subitem-link-mcp-logs').click(), initialTimezone)
    const mcpUrl = page.url()
    await page.goBack()
    await expect(page).toHaveURL(dashboardUrl)
    await expect(row.getByRole('checkbox')).toHaveAttribute('data-state', 'checked')

    // Use a real same-origin storage notification, not the date picker's timezone action.
    const preferenceTab = await context.newPage()
    try {
      await preferenceTab.goto(origin + '/api/version')
      const fallbackRead = page.waitForRequest((request) => {
        const url = new URL(request.url())
        return request.method() === 'GET' && url.origin === origin &&
          url.pathname === '/api/mcp-logs/histogram' && url.searchParams.get('timezone') === fallbackTimezone
      })
      await preferenceTab.evaluate(() => localStorage.setItem('bifrost.timezone', 'Invalid/FixtureZone'))
      expectScope((await fallbackRead).url(), fallbackTimezone)
    } finally {
      await preferenceTab.close()
    }
    await expect(page).toHaveURL(dashboardUrl)
    await expectMCPRequest(() => page.goForward(), fallbackTimezone)
    await expect(page).toHaveURL(mcpUrl)

    // The old direct MCP form uses one encoding layer: the literal %2F must not become a slash.
    await expectMCPRequest(() => page.goto('/workspace/mcp-logs?' + bounds + '&team_ids=ops%2Beast/%252F+night'), fallbackTimezone)
  })
})
