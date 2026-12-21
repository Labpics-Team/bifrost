import { readFileSync } from 'node:fs'
import { expect, test } from '@playwright/test'

test.use({ timezoneId: 'America/New_York', viewport: { width: 1440, height: 900 } })
const t0 = Date.parse('2026-03-08T07:30:00Z') // 03:30 immediately after the skipped 02:00 hour.
const hour = 3_600_000
const teams = [{ id: 'team-a', name: 'Team A' }, { id: 'team-b', name: 'Team B' }]
const [teamA, teamB] = teams.map(team => team.id)
const oldA = { team: teamA, time: t0 - hour + 19_000, cost: 2.95, count: 11, model: 'a-expiring' }
const newA = { team: teamA, time: t0 + 24_000, cost: 4.20, count: 14, model: 'a-new' }
const rowB = { team: teamB, time: t0 - 90_000, cost: 8.75, count: 22, model: 'b-only' }
const rows = [oldA, newA, rowB]
const volume = '/api/logs/histogram', cost = '/api/logs/histogram/cost'
const modelHistogram = '/api/logs/histogram/models', providerCost = '/api/logs/histogram/cost/by-provider'
const modelRanking = '/api/logs/rankings', dimensionRanking = '/api/logs/rankings/by-dimension'
const mcpVolume = '/api/mcp-logs/histogram', mcpCost = '/api/mcp-logs/histogram/cost', mcpTop = '/api/mcp-logs/histogram/top-tools'
const trend = { has_previous_period: false, requests_trend: 0, tokens_trend: null, cost_trend: null, latency_trend: 0, throughput_trend: 0 }
const emptyBuckets = { buckets: [], models: [], providers: [], bucket_size_seconds: 60 }

function firstRow(csv: string, section: string): string[] {
  const body = csv.replace(/^\uFEFF/, '').split(/(?:^|\r?\n)# /).find(part => part.startsWith(section + '\n'))
  return [...(body?.split('\n')[2] ?? '').matchAll(/"([^"]*)"/g)].map(match => match[1])
}
function snapshot(csv: string) {
  const model = firstRow(csv, 'model-rankings'), team = firstRow(csv, 'team-rankings')
  return {
    volume: Number(firstRow(csv, 'overview-volume')[1]), cost: Number(firstRow(csv, 'overview-cost')[1]),
    model: [model[0], Number(model[3]), Number(model[7])], team: [team[0], Number(team[2]), Number(team[4])],
    providerCost: Number(firstRow(csv, 'provider-cost')[1]), mcpCost: Number(firstRow(csv, 'mcp-cost')[1]),
    mcpTool: firstRow(csv, 'mcp-top-tools')[0],
  }
}
function expected(row: typeof oldA) {
  return { volume: row.count, cost: row.cost, model: [row.model, row.count, row.cost], team: [row.team, row.count, row.cost], providerCost: row.cost, mcpCost: row.cost, mcpTool: 'tool-' + row.model }
}

test('Rolling CSV uses one window across tabs and discards a late export after switching teams', async ({ context, page, baseURL }) => {
  if (!baseURL) throw new Error('Dashboard preview URL is required')
  const origin = new URL(baseURL).origin
  const downloads: string[] = []
  page.on('download', d => downloads.push(d.suggestedFilename()))
  const reads: { path: string, team: string, period: string | null, start: number, end: number, all: boolean, group: string | null }[] = []
  let holdNextA = false, deliveredA = false, failNextB = false
  let beginA!: () => void, releaseA!: () => void
  const holdingA = new Promise<void>(resolve => { beginA = resolve })
  const holdA = new Promise<void>(resolve => { releaseA = resolve })
  const statics = new Map<string, unknown>([
    ['/api/config', { is_db_connected: true, is_logs_connected: true, client_config: {}, framework_config: {}, disable_onboarding: true }],
    ['/api/session/is-auth-enabled', { is_auth_enabled: false }],
    ['/api/version', '0.0.0'],
    ['/api/providers', { providers: [{ name: 'fixture' }] }],
    ['/api/logs/filterdata', { teams }],
    ['/api/mcp-logs/filterdata', { teams, tool_names: [], server_labels: [] }],
  ])
  await context.routeWebSocket('**/*', socket => socket.close())
  await context.route('**/*', async route => {
    const { origin: seen, pathname: path, searchParams } = new URL(route.request().url())
    if (seen !== origin) return route.abort()
    if (!path.startsWith('/api/')) return route.continue()
    if (route.request().method() !== 'GET') return route.abort()
    if (statics.has(path)) return route.fulfill({ json: statics.get(path) })
    if (!/^\/api\/(?:logs\/(?:stats|histogram|rankings)|mcp-logs\/histogram)(?:\/|$)/.test(path)) {
      return route.fulfill({ status: 404, json: { message: 'Not part of this Dashboard fixture' } })
    }
    const period = searchParams.get('period'), now = await page.evaluate(() => Date.now())
    const end = period === '1h' ? now : Date.parse(searchParams.get('end_time') || '')
    const start = period === '1h' ? now - hour : Date.parse(searchParams.get('start_time') || '')
    expect(Number.isFinite(start) && Number.isFinite(end) && start <= end).toBe(true)
    const team = searchParams.get('team_ids') || '', ids = team.split(',').filter(Boolean)
    const picked = rows.filter(r => (!ids.length || ids.includes(r.team)) && r.time >= start && r.time <= end)
    const all = searchParams.get('all') === 'true', group = searchParams.get('group_by')
    reads.push({ path, team, period, start, end, all, group })
    let body: unknown = emptyBuckets
    const buckets = (fields: (r: typeof oldA) => object) => picked.map(r => ({ timestamp: new Date(r.time).toISOString(), ...fields(r) }))
    if (path === volume || path === mcpVolume) body = { ...emptyBuckets, buckets: buckets(r => ({ count: r.count, success: r.count, error: 0, cancelled: 0 })) }
    if (path === cost) body = { ...emptyBuckets, models: picked.map(r => r.model), buckets: buckets(r => ({ total_cost: r.cost, by_model: { [r.model]: r.cost } })) }
    if (path === mcpCost || path === providerCost) body = { ...emptyBuckets, providers: ['fixture'], buckets: buckets(r => ({ total_cost: r.cost, by_provider: { fixture: r.cost } })) }
    if (path === mcpTop) body = { tools: picked.map(r => ({ tool_name: 'tool-' + r.model, count: r.count, cost: r.cost })) }
    if (path === modelHistogram) body = { ...emptyBuckets, models: picked.map(r => r.model), buckets: buckets(r => ({ by_model: { [r.model]: { total: r.count, success: r.count, error: 0, cancelled: 0 } } })) }
    if (path === '/api/logs/stats') body = { total_requests: picked.reduce((sum, r) => sum + r.count, 0), cache_hit_rate_total_requests: 0 }
    if (path === modelRanking) {
      body = { rankings: picked.map(r => ({ model: r.model, ...(group === 'model' ? { provider: '', providers: ['fixture'] } : { provider: 'fixture' }), total_requests: r.count, success_count: r.count, success_rate: 100, total_tokens: r.count * 10, total_cost: r.cost, avg_latency: 4, throughput: 9, trend })) }
      if (all && team === teamA && holdNextA) {
        holdNextA = false
        beginA()
        await holdA
        await route.fulfill({ json: body })
        deliveredA = true
        return
      }
      if (all && team === teamB && failNextB) {
        failNextB = false
        return route.fulfill({ status: 503, json: { message: 'Rankings unavailable' } })
      }
    }
    if (path === dimensionRanking) {
      const dimension = searchParams.get('dimension')
      body = { dimension, rankings: dimension === 'team' ? teams.flatMap(t => {
        const matching = picked.filter(r => r.team === t.id)
        const count = matching.reduce((sum, r) => sum + r.count, 0)
        const spend = matching.reduce((sum, r) => sum + r.cost, 0)
        return count ? [{ ...t, total_requests: count, total_tokens: count * 10, total_cost: spend, trend }] : []
      }) : [] }
    }
    return route.fulfill({ json: body })
  })

  const by = (id: string) => page.getByTestId(id)
  const totals = async (spend: string, count: number) => {
    for (const [card, value] of [['chart-cost-total', spend], ['chart-log-volume', String(count)]] as const) {
      await by('dashboard-filter-daterange').focus()
      await by(card + '-total-trigger').focus()
      await expect(by(card + '-total-tooltip').getByRole('tooltip')).toHaveText(value)
      await page.keyboard.press('Escape')
    }
  }
  const startExport = async () => {
    const trigger = by('dashboard-export-trigger')
    const csv = by('export-csv-item')
    await trigger.press('Enter')
    await expect(trigger).toHaveAttribute('aria-expanded', 'true')
    await csv.press('ArrowRight')
    await by('export-csv-all-tabs').click()
  }
  const exportFile = async () => {
    const before = reads.length
    const file = page.waitForEvent('download')
    await startExport()
    const data = snapshot(readFileSync(await (await file).path(), 'utf8'))
    await expect(by('dashboard-export-trigger')).toBeEnabled()
    return { data, queries: reads.slice(before) }
  }
  const windowEnd = (queries: typeof reads, team: string) => {
    const report = queries.filter(q => !q.period)
    expect(report.map(q => q.path)).toEqual(expect.arrayContaining([volume, cost, providerCost, modelRanking, dimensionRanking, mcpVolume, mcpCost, mcpTop]))
    expect(report.every(q => q.team === team && q.end - q.start === hour)).toBe(true)
    expect(new Set(report.map(q => q.end)).size).toBe(1)
    expect(report.find(q => q.path === modelRanking)).toMatchObject({ all: true, group: 'model' })
    expect(report.find(q => q.path === modelHistogram)?.group).toBeNull()
    expect(queries.filter(q => q.period && (q.all || q.path.includes('by-provider') || q.path.startsWith('/api/mcp-logs')))).toHaveLength(0)
    return report[0].end
  }
  try {
    await page.clock.setFixedTime(new Date(t0))
    await page.goto('/workspace/dashboard?period=1h&model_group_by=model&team_ids=' + teamA)
    await expect(by('dashboard-filter-daterange')).toContainText('Last hour')
    await totals('$2.95', 11)
    const first = await exportFile()
    expect(first.data).toEqual(expected(oldA))

    await by('dashboard-tab-mcp').click()
    await expect(by('dashboard-tab-mcp')).toHaveAttribute('data-state', 'active')
    await page.clock.setFixedTime(new Date(t0 + 36_000))
    await by('dashboard-tab-overview').click()
    await totals('$4.20', 14)
    const second = await exportFile()
    expect(second.data).toEqual(expected(newA))
    expect(windowEnd(first.queries, teamA)).toBe(t0)
    expect(windowEnd(second.queries, teamA)).toBe(t0 + 36_000)
    await totals('$4.20', 14)

    await page.clock.setFixedTime(new Date(t0 + 37_000))
    holdNextA = true
    await startExport()
    await holdingA
    await expect(page.locator('#dashboard-section-overview')).toBeVisible()
    await expect(page.locator('#dashboard-section-rankings')).toBeHidden()
    const teamRow = (name: string) => page.locator('label[data-testid^="teams-filter-checkbox-"]').filter({ hasText: name })
    await teamRow('Team B').click()
    await teamRow('Team A').click()
    await expect(teamRow('Team B').getByRole('checkbox')).toHaveAttribute('data-state', 'checked')
    await expect(teamRow('Team A').getByRole('checkbox')).toHaveAttribute('data-state', 'unchecked')
    await totals('$8.75', 22)
    releaseA()
    await expect(by('dashboard-export-trigger')).toBeEnabled()
    await expect.poll(() => deliveredA).toBe(true)
    expect(downloads).toHaveLength(2)
    const afterSwitch = await exportFile()
    expect(afterSwitch.data).toEqual(expected(rowB))
    windowEnd(afterSwitch.queries, teamB)

    await page.clock.setFixedTime(new Date(t0 + 38_000))
    failNextB = true
    await startExport()
    await expect.poll(() => failNextB).toBe(false)
    await expect(by('dashboard-export-trigger')).toBeEnabled()
    expect(downloads).toHaveLength(3)
    await totals('$8.75', 22)
  } finally {
    releaseA()
  }
})

const logsCsvCases = [
  { title: 'empty results', rows: 0 },
  { title: 'a result despite the visible table count being zero', rows: 1 },
  { title: 'exactly 1,000 values', rows: 1000 },
  { title: 'more than a table page', rows: 1001 },
  { title: 'the selected limit', rows: 1002, cap: 1001 },
  { title: 'the maximum export limit', rows: 10001, cap: 12000 },
  { title: 'one snapshot while a returned request is repriced', rows: 2002, cap: 2000, drift: true },
]

for (const scenario of logsCsvCases) {
  test('Logs CSV downloads ' + scenario.title, async ({ context, page, baseURL }) => {
    const origin = new URL(baseURL!).origin
    const start = t0 - 72 * hour
    const provider = 'openai'
    const limit = Math.min(scenario.cap ?? 10000, 10000)
    const logRows = Array.from({ length: scenario.rows }, (_, i) => ({
      id: 'log-' + i, timestamp: new Date(start + 1000 + i).toISOString(),
      object: 'chat.completion', status: 'success', provider, model: 'fixture',
      cost: scenario.drift ? i === 0 ? 100 : i < 1000 ? 90 : i === 1000 ? 80 : 3 : scenario.rows - i,
    }))
    const expected = logRows.slice(0, limit).map(row => [row.id, row.cost])
    // The table's estimate is not a license to discard rows.
    const stats = { total_requests: scenario.drift ? 2002 : Math.max(0, scenario.rows - 1), success_rate: 100 }
    const meta = new Map<string, unknown>([
      ['/api/config', { is_db_connected: true, is_logs_connected: true, client_config: {}, framework_config: {}, disable_onboarding: true }],
      ['/api/session/is-auth-enabled', { is_auth_enabled: false }],
      ['/api/version', '0.0.0'],
      ['/api/providers', { providers: [{ name: provider }] }],
      ['/api/logs/filterdata', { providers: [provider], models: ['fixture'], metadata_keys: {} }],
    ])
    const exports: Record<string, string>[] = []
    const downloads: import('@playwright/test').Download[] = []
    let changed = false
    page.on('download', file => downloads.push(file))
    await context.routeWebSocket('**/*', socket => socket.close())
    await context.route('**/*', async route => {
      const { origin: seen, pathname, searchParams } = new URL(route.request().url())
      if (seen !== origin) return route.abort()
      if (!pathname.startsWith('/api/')) return route.continue()
      if (route.request().method() !== 'GET') return route.abort()
      if (meta.has(pathname)) return route.fulfill({ json: meta.get(pathname) })
      if (pathname === '/api/logs/stats') return route.fulfill({ json: stats })
      if (pathname.startsWith('/api/logs/histogram')) return route.fulfill({ json: emptyBuckets })
      if (pathname !== '/api/logs') return route.fulfill({ status: 404, json: { message: 'Not part of this fixture' } })
      const offset = Number(searchParams.get('offset')), pageSize = Number(searchParams.get('limit'))
      if (!searchParams.has('group_sessions')) exports.push(Object.fromEntries(searchParams))
      if (searchParams.get('export') === 'csv') {
        const captured = logRows.slice(0, pageSize).map(row => ({ ...row }))
        if (scenario.drift) {
          logRows[0].cost = 1
          logRows.push(logRows.shift()!)
          changed = true
        }
        return route.fulfill({ json: captured })
      }
      // The former client reads from an offset after the same concurrent write.
      if (scenario.drift && !searchParams.has('group_sessions') && offset > 0 && !changed) {
        logRows[0].cost = 1
        logRows.push(logRows.shift()!)
        changed = true
      }
      return route.fulfill({
        json: { has_logs: true, logs: logRows.slice(offset, offset + pageSize), stats, pagination: { offset, limit: pageSize, total_count: stats.total_requests } },
      })
    })

    const by = (id: string) => page.getByTestId(id)
    await page.goto('/workspace/logs?grouped=true&polling=false&providers=' + provider
      + '&start_time=' + start / 1000 + '&end_time=' + t0 / 1000 + '&sort_by=cost&order=desc')
    await by('logs-more-actions-btn').click()
    await by('logs-export-btn').click()
    await by('logs-export-scope-all').click()
    if (scenario.cap !== undefined) await by('logs-export-max-limit').fill(String(scenario.cap))
    await by('logs-export-confirm-btn').click()
    if (expected.length === 0) {
      await expect(page.getByText('No logs matched the selected filters to export')).toBeVisible()
      await expect(page.getByRole('dialog')).toBeHidden()
      expect(downloads).toHaveLength(0)
    } else {
      await expect.poll(() => downloads.length).toBe(1)
      const csv = readFileSync(await downloads[0].path(), 'utf8').replace(/^\uFEFF/, '')
      const [header, ...lines] = csv.trimEnd().split('\n')
      const idColumn = header.split(',').indexOf('"Request ID"')
      const costColumn = header.split(',').indexOf('"Cost ($)"')
      expect(lines).toHaveLength(expected.length)
      expect(lines.map(line => {
        const cells = line.split(',')
        return [JSON.parse(cells[idColumn]), Number(JSON.parse(cells[costColumn]))]
      })).toEqual(expected)
    }
    if (scenario.drift) expect(changed).toBe(true)
    expect(exports).toEqual([{
      export: 'csv', limit: String(limit), sort_by: 'cost', order: 'desc', providers: provider, timezone: 'America/New_York',
      start_time: new Date(start).toISOString(), end_time: new Date(t0).toISOString(),
    }])
  })
}

test('Logs CSV finishes the accepted selection after Back unless cancelled', async ({ context, page, baseURL }) => {
  const origin = new URL(baseURL!).origin
  const start = t0 - hour
  const makeLog = (id: string, team: typeof teams[number], user: string, cost: number) => ({
    id, timestamp: new Date(start + 1000).toISOString(), object: 'chat.completion', status: 'success',
    provider: 'openai', model: 'fixture-' + id, team_id: team.id, team_name: team.name,
    user_id: user.toLowerCase(), user_name: user, cost,
  })
  const logRows = [
    makeLog('b-ada', teams[1], 'Ada', 51),
    makeLog('a-ben', teams[0], 'Ben', 25),
    makeLog('a-ada', teams[0], 'Ada', 11.25),
  ]
  const meta = new Map<string, unknown>([
    ['/api/config', { is_db_connected: true, is_logs_connected: true, client_config: {}, framework_config: {}, disable_onboarding: true }],
    ['/api/session/is-auth-enabled', { is_auth_enabled: false }],
    ['/api/version', '0.0.0'],
    ['/api/providers', { providers: [{ name: 'openai' }] }],
    ['/api/logs/filterdata', { teams, users: [{ id: 'ada', name: 'Ada' }, { id: 'ben', name: 'Ben' }], metadata_keys: {} }],
  ])
  const exports: Record<string, string>[] = []
  const downloads: import('@playwright/test').Download[] = []
  page.on('download', file => downloads.push(file))
  let hold: Promise<void> | undefined
  let release = () => {}
  await context.routeWebSocket('**/*', socket => socket.close())
  await context.route('**/*', async route => {
    const { origin: seen, pathname, searchParams } = new URL(route.request().url())
    if (seen !== origin) return route.abort()
    if (!pathname.startsWith('/api/')) return route.continue()
    if (route.request().method() !== 'GET') return route.abort()
    if (meta.has(pathname)) return route.fulfill({ json: meta.get(pathname) })
    if (pathname.startsWith('/api/logs/histogram')) return route.fulfill({ json: emptyBuckets })
    const includes = (key: string, value: string) => searchParams.get(key)?.split(',').includes(value) ?? true
    const matching = logRows.filter(row => includes('team_ids', row.team_id) && includes('user_ids', row.user_id))
    const stats = { total_requests: matching.length, success_rate: 100 }
    if (pathname === '/api/logs/stats') return route.fulfill({ json: stats })
    if (pathname !== '/api/logs') return route.fulfill({ status: 404, json: { message: 'Not part of this fixture' } })
    const limit = Number(searchParams.get('limit')), offset = Number(searchParams.get('offset'))
    if (searchParams.get('export') === 'csv') {
      exports.push(Object.fromEntries(searchParams))
      await hold
      if (route.request().failure()) return // The browser's Cancel already stopped this request.
      return route.fulfill({ json: matching.slice(0, limit) })
    }
    return route.fulfill({ json: { has_logs: true, logs: matching.slice(offset, offset + limit), stats, pagination: { offset, limit, total_count: matching.length } } })
  })

  const by = (id: string) => page.getByTestId(id)
  const dialog = page.getByRole('dialog', { name: 'Export Logs' })
  const table = by('logs-table')
  const bRow = table.getByText('fixture-b-ada', { exact: true })
  const openExport = async () => {
    await by('logs-more-actions-btn').click()
    await by('logs-export-btn').click()
  }
  const startExport = async () => {
    await openExport()
    await by('logs-export-scope-all').click()
    await by('logs-export-max-limit').fill('5')
    hold = new Promise<void>(resolve => { release = resolve })
    const request = page.waitForRequest(r => r.method() === 'GET' && new URL(r.url()).searchParams.get('export') === 'csv')
    await by('logs-export-confirm-btn').click()
    return request
  }
  const backToBothTeams = async () => {
    await page.goBack()
    await expect(page).toHaveURL(url => url.searchParams.get('team_ids') === teamA + ',' + teamB)
    await expect(dialog).toBeHidden()
    await expect(bRow).toBeVisible()
  }
  const reopenAccepted = async () => {
    await openExport()
    await expect(by('logs-export-confirm-btn')).toBeDisabled()
    await expect(by('logs-export-cancel-btn')).toHaveText('Cancel Export')
    await expect(dialog.getByText('Filters applied: teams (1)', { exact: true })).toBeVisible()
    await expect(by('logs-export-scope-current')).toContainText('1 entry')
    await expect(by('logs-export-max-limit')).toHaveValue('5')
  }

  try {
    await page.clock.setFixedTime(new Date(t0))
    await page.goto('/workspace/logs?grouped=true&polling=false&team_ids=' + teamA + ',' + teamB + '&user_ids=ada'
      + '&start_time=' + start / 1000 + '&end_time=' + t0 / 1000 + '&sort_by=cost&order=desc')
    await expect(bRow).toBeVisible()
    const teamBCheckbox = page.locator('label[data-testid^="teams-filter-checkbox-"]').filter({ hasText: 'Team B' }).getByRole('checkbox')
    await teamBCheckbox.click()
    await expect(page).toHaveURL(url => url.searchParams.get('team_ids') === teamA)
    await expect(bRow).toHaveCount(0)
    await expect(table.getByText('fixture-a-ada', { exact: true })).toBeVisible()

    await startExport()
    await backToBothTeams()
    await reopenAccepted()
    await page.keyboard.press('Escape')
    await expect(dialog).toBeHidden()
    const downloaded = page.waitForEvent('download')
    release()
    const file = await downloaded
    expect(file.suggestedFilename()).toBe('logs-2026-03-08.csv')
    const [header, ...lines] = readFileSync(await file.path(), 'utf8').replace(/^\uFEFF/, '').trimEnd().split('\n')
    expect(lines).toHaveLength(1)
    const cells = lines[0].split(',')
    expect(['Request ID', 'Team', 'User', 'Cost ($)'].map(name => JSON.parse(cells[header.split(',').indexOf('"' + name + '"')])))
      .toEqual(['a-ada', 'Team A', 'Ada', '11.25'])

    await page.goForward()
    await expect(page).toHaveURL(url => url.searchParams.get('team_ids') === teamA)
    await expect(dialog).toBeHidden()
    await expect(bRow).toHaveCount(0)
    const cancelled = await startExport()
    await backToBothTeams()
    await reopenAccepted()
    const failed = page.waitForEvent('requestfailed', request => request === cancelled)
    await by('logs-export-cancel-btn').click()
    expect((await failed).failure()?.errorText).toContain('ERR_ABORTED')
    release()
    await expect(page.getByText('Export cancelled', { exact: true })).toBeVisible()
    await expect(dialog.getByText('Filters applied: teams (2)', { exact: true })).toBeVisible()
    expect(downloads).toHaveLength(1)
    const scope = {
      export: 'csv', limit: '5', sort_by: 'cost', order: 'desc', team_ids: teamA, user_ids: 'ada', timezone: 'America/New_York',
      start_time: new Date(start).toISOString(), end_time: new Date(t0).toISOString(),
    }
    expect(exports).toEqual([scope, scope])
  } finally {
    release()
  }
})
