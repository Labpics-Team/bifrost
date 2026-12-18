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
