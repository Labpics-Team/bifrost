import { expect, test } from '../../core/fixtures/base.fixture'
import type { AdaptiveRoutingConfig, AdaptiveRoutingIncident } from '../../../../ui/lib/types/adaptiveRouting'

test.use({ skipAutoLogin: true, storageState: { cookies: [], origins: [] } })

const initialConfig: AdaptiveRoutingConfig = {
  direction_selection_enabled: true,
  route_selection_enabled: true,
  append_fallbacks_to_pinned: false,
  reroute_failed_directions: false,
  reroute_target: 'pool',
  prune_failed_fallbacks: false,
  history_enabled: true,
  history_retention_days: 7,
  snapshot_persist_interval_seconds: 300,
}

const heldIncident: AdaptiveRoutingIncident = {
  id: 'held-incident', scope: 'key_model', provider: 'openai', model: 'test-model', key_id: 'test-key', key_name: 'Test key',
  state: 'held', worst_state: 'held', status: 'mitigated', failure_class: 'rate_limit',
  opened_at: '2026-11-21T10:00:00Z', updated_at: '2026-11-21T10:00:01Z', last_seen: '2026-11-21T10:00:01Z',
  summary: 'The provider refused this key.', action: 'The key is held until a real request checks it.',
  checks: 1, failed_checks: 0, refused_again: 0,
}

test.beforeEach(async ({ page }) => {
  // These checks exercise the UI contract without changing a shared gateway.
  await page.route('**/api/**', async (route) => {
    const path = new URL(route.request().url()).pathname
    if (path === '/api/config') return route.fulfill({ json: {
      disable_onboarding: true, is_db_connected: true, is_logs_connected: true,
      client_config: {}, providers: {}, plugins: [], metadata: {},
      auth_config: { is_enabled: true },
    } })
    if (path === '/api/session/is-auth-enabled') return route.fulfill({ json: {
      is_auth_enabled: true, has_valid_token: true, auth_type: 'password',
    } })
    if (path === '/api/version') return route.fulfill({ json: 'v2.8.0' })
    if (path === '/api/providers') return route.fulfill({ json: { providers: [] } })
    if (path === '/api/plugins') return route.fulfill({ json: { plugins: [] } })
    if (path === '/api/adaptive-routing/config') return route.fulfill({ json: initialConfig })
    if (path === '/api/adaptive-routing/status') return route.fulfill({ json: { enabled: false, routes: [] } })
    if (path === '/api/adaptive-routing/incidents') return route.fulfill({ json: { incidents: [], total: 0 } })
    return route.fulfill({ json: {} })
  })
})

test('incident pagination keeps the server cursor on refresh and resets only for changed filters', async ({ page }) => {
  const common = {
    scope: 'key_model', provider: 'openai', model: 'test-model', key_id: 'test-key', key_name: 'Test key',
    state: 'held', worst_state: 'held', status: 'mitigated', opened_at: '2026-11-21T10:00:00Z',
    updated_at: '2026-11-21T10:00:01Z', last_seen: '2026-11-21T10:00:01Z', summary: 'Rate limited', action: 'Held the key',
    checks: 1, failed_checks: 0, refused_again: 0,
  }
  const calls: URL[] = []
  await page.route('**/api/adaptive-routing/incidents?*', route => {
    const url = new URL(route.request().url())
    calls.push(url)
    return route.fulfill({ json: url.searchParams.get('cursor') === 'page-two'
      ? { incidents: [{ ...common, id: 'older', key_name: 'Older key' }], total: 2 }
      : { incidents: [{ ...common, id: 'newer', key_name: 'Newer key' }], total: 2, next_cursor: 'page-two' } })
  })
  await page.goto('/workspace/adaptive-routing/incidents')
  await expect(page.getByTestId('adaptive-incidents-table')).toContainText('Newer key')
  await page.getByRole('button', { name: 'Next page', exact: true }).click()
  await expect(page.getByTestId('adaptive-incidents-table')).toContainText('Older key')
  await expect(page.getByTestId('adaptive-incidents-page')).toHaveText('Page 2')
  const refreshed = page.waitForRequest(request => request.url().includes('/incidents?') && new URL(request.url()).searchParams.get('cursor') === 'page-two')
  await page.getByTestId('adaptive-incidents-refresh').click()
  await refreshed
  await expect(page.getByTestId('adaptive-incidents-page')).toHaveText('Page 2')
  await expect(page.getByTestId('adaptive-incidents-table')).toContainText('Older key')
  await page.getByTestId('adaptive-incidents-search').fill('next')
  await expect(page.getByTestId('adaptive-incidents-page')).toHaveText('Page 1')
  await expect.poll(() => calls.at(-1)?.searchParams.get('q')).toBe('next')
  expect(calls.at(-1)?.searchParams.get('cursor')).toBe('')
})

test('resolved incidents retain visible causes independently of generic summaries and request logs', async ({ page }, testInfo) => {
  const incident = {
    id: 'resolved-incident', scope: 'key_model', provider: 'openai', model: 'test-model',
    state: 'healthy', worst_state: 'held', status: 'resolved', failure_class: 'rate_limit',
    opened_at: '2026-11-21T10:00:00Z', updated_at: '2026-11-21T10:01:00Z', last_seen: '2026-11-21T10:01:00Z',
    closed_at: '2026-11-21T10:01:00Z', resolved_at: '2026-11-21T10:01:00Z',
    summary: 'The route recovered.', action: 'Normal selection resumed.', checks: 3, failed_checks: 1, refused_again: 0,
  }
  await page.route('**/api/adaptive-routing/incidents?*', route => route.fulfill({ json: { incidents: [incident], total: 1 } }))
  await page.route('**/api/adaptive-routing/incidents/resolved-incident?*', route => route.fulfill({ json: {
    incident, events: [
      { id: 'event-1', timestamp: incident.opened_at, kind: 'opened', failure_class: 'rate_limit', message: 'A route was held.' },
      { id: 'event-2', timestamp: incident.updated_at, kind: 'observed', failure_class: 'new_provider_failure', message: 'Another failure was observed.' },
    ],
  } }))
  await page.goto('/workspace/adaptive-routing/incidents')
  await expect(page.getByTestId('adaptive-incident-cause')).toHaveText('Rate limit reached')
  await expect(page.getByTestId('adaptive-incident-row')).toContainText('Resolved')
  await page.getByTestId('adaptive-incident-open').click()
  const detail = page.getByTestId('adaptive-incident-detail')
  await expect(detail.locator('dd').filter({ hasText: 'Rate limit reached' })).toBeVisible()
  await expect(detail.getByTestId('adaptive-incident-event-cause').first()).toHaveText('Failure class: Rate limit reached')
  await expect(detail.getByTestId('adaptive-incident-event-cause').last()).toHaveText('Failure class: new_provider_failure')
  await expect(detail).toContainText('No request ID was recorded.')
  await page.screenshot({ path: testInfo.outputPath('resolved-incident-causes.png'), fullPage: true })
})

test('initial settings save the full profile and a late refresh preserves the next edit', async ({ page, dashboardPage }) => {
  const writes: AdaptiveRoutingConfig[] = []
  let releaseRefresh!: () => void
  const refreshReady = new Promise<void>((resolve) => { releaseRefresh = resolve })
  await page.route('**/api/adaptive-routing/config', async (route) => {
    if (route.request().method() === 'PUT') {
      const saved = route.request().postDataJSON() as AdaptiveRoutingConfig
      writes.push(saved)
      return route.fulfill({ json: saved })
    }
    if (writes.length) await refreshReady
    return route.fulfill({ json: writes.length ? { ...writes.at(-1), snapshot_persist_interval_seconds: 600 } : initialConfig })
  })
  await page.goto('/workspace/adaptive-routing/settings')
  await expect(page.getByTestId('adaptive-routing-settings')).toBeVisible()
  await page.getByTestId('adaptive-routing-save').click()
  await dashboardPage.waitForSuccessToast('Routing settings saved and applied.')
  expect(writes).toEqual([initialConfig])

  const retention = page.getByTestId('adaptive-routing-history_retention_days')
  await retention.fill('14')
  const refreshed = page.waitForResponse((response) => response.url().endsWith('/api/adaptive-routing/config') && response.request().method() === 'GET')
  releaseRefresh()
  await refreshed
  await expect(retention).toHaveValue('14')
  await expect(page.getByTestId('adaptive-routing-snapshot_persist_interval_seconds')).toHaveValue('600')
  await expect(page.getByTestId('adaptive-routing-save')).toBeEnabled()
  await page.getByTestId('adaptive-routing-save').click()
  await expect.poll(() => writes.length).toBe(2)
  expect(writes[1]).toEqual({ ...initialConfig, history_retention_days: 14, snapshot_persist_interval_seconds: 600 })
  await expect(retention).toHaveValue('14')
})

test('a failed settings save retains the draft and a successful retry adopts the server values', async ({ page }) => {
  let config = initialConfig
  let rejectSave = true
  await page.route('**/api/adaptive-routing/status', route => route.fulfill({ json: { enabled: true, routes: [] } }))
  await page.route('**/api/adaptive-routing/config', route => {
    if (route.request().method() === 'PUT') {
      if (rejectSave) return route.fulfill({ status: 503, json: { error: { message: 'Save unavailable' } } })
      // The server response is authoritative, including normalized values.
      config = { ...route.request().postDataJSON(), snapshot_persist_interval_seconds: 600 }
    }
    return route.fulfill({ json: config })
  })
  await page.goto('/workspace/adaptive-routing/settings')
  const save = page.getByTestId('adaptive-routing-save')
  const retention = page.getByTestId('adaptive-routing-history_retention_days')
  await expect(save).toBeDisabled()
  await retention.fill('14')
  await save.click()
  await expect(page.getByRole('alert')).toContainText('Save unavailable')
  await expect(retention).toHaveValue('14')
  await expect(save).toBeEnabled()
  rejectSave = false
  await save.click()
  await expect(page.getByTestId('adaptive-routing-snapshot_persist_interval_seconds')).toHaveValue('600')
  await expect(retention).toHaveValue('14')
  await expect(save).toBeDisabled()
  await expect(page.getByTestId('adaptive-routing-settings').getByRole('alert')).toHaveCount(0)
})

test('dashboard groups live keys and opens an overlapping incident on the selected period', async ({ page }, testInfo) => {
  const now = Date.parse('2026-12-04T14:00:00Z')
  await page.clock.setFixedTime(now)
  const iso = (time: number) => new Date(time).toISOString()
  const hour = 60 * 60 * 1000
  const calls: URLSearchParams[] = []
  const rows = [
    { ...heldIncident, model: 'frontier-reasoning', key_id: 'account', key_name: 'Account key',
      state: 'held', hold_until: iso(now - 10_000), hold_scope: 'key', condition_id: 'account-condition', incident_id: heldIncident.id },
    { ...heldIncident, model: 'frontier-reasoning', key_id: 'limited', key_name: 'Model key',
      state: 'held', hold_until: iso(now - 10_000), hold_scope: 'key_model', check_in_progress: true },
    { ...heldIncident, model: 'frontier-reasoning', key_id: 'previous', key_name: 'Backup key',
      state: 'failed', failure_class: 'transient' },
    { ...heldIncident, model: 'small', key_id: '', key_name: '', state: 'unknown', failure_class: '' },
  ].map((row, index) => ({
    ...row, score: 0, samples: index === 3 ? 0 : 7, error_rate: 0.5, latency_ms: 132, inflight: 0,
  }))
  const beforeWindow: AdaptiveRoutingIncident = {
    ...heldIncident,
    key_name: 'Account hold',
    opened_at: iso(now - 48 * hour),
    updated_at: iso(now - hour),
    last_seen: iso(now - hour),
    closed_at: iso(now - 3 * hour),
    status: 'resolved',
  }
  await page.route('**/api/adaptive-routing/status', route => route.fulfill({
    json: { enabled: true, routes: rows, persistence: { healthy: true } },
  }))
  await page.route('**/api/adaptive-routing/incidents?*', route => {
    calls.push(new URL(route.request().url()).searchParams)
    return route.fulfill({ json: { incidents: [beforeWindow], total: 9, next_cursor: 'next' } })
  })
  await page.route('**/api/adaptive-routing/incidents/held-incident?*', route => route.fulfill({
    json: { incident: beforeWindow, events: [] },
  }))
  await page.goto('/workspace/adaptive-routing?live=false')
  const overview = page.getByTestId('adaptive-routing-table')
  const group = overview.getByTestId('adaptive-routing-group').filter({ hasText: 'frontier-reasoning' })
  await expect(overview.getByTestId('adaptive-routing-group')).toHaveCount(2)
  await expect(overview.getByRole('button', { name: 'Held keys · 2' })).toBeVisible()
  await expect(group).toContainText('1 Failed')
  await expect(overview.getByTestId('adaptive-routing-key')).toHaveCount(0)
  await group.focus()
  await group.press('Enter')
  await expect(group).toHaveAttribute('aria-expanded', 'true')
  await expect(overview.getByTestId('adaptive-routing-key').filter({ hasText: 'Account key' })).toContainText('Eligible for a live check')
  await expect(overview.getByTestId('adaptive-routing-key').filter({ hasText: 'Model key' })).toContainText('Checking with live traffic')
  await expect(overview.getByTestId('adaptive-routing-key').filter({ hasText: 'Backup key' })).toContainText('Failed')
  await expect(overview.getByTestId('adaptive-routing-group').filter({ hasText: 'small' })).toContainText('Unobserved')

  const timeline = page.getByTestId('adaptive-routing-history')
  const span = timeline.getByTestId('adaptive-routing-incident-span')
  await expect(timeline.getByRole('button')).toContainText('Account hold')
  await expect(page.getByText('1 of 9 incidents')).toBeVisible()
  expect(calls.at(-1)?.get('overlap')).toBe('true')
  expect(calls.at(-1)?.get('from')).toBe(iso(now - 24 * hour))
  await expect.poll(() => span.evaluate(element => element.getBoundingClientRect().left - element.parentElement!.getBoundingClientRect().left)).toBeLessThanOrEqual(1)
  await page.getByRole('combobox', { name: 'Time range' }).click()
  await page.getByRole('option', { name: 'Last 6 hours', exact: true }).click()
  await expect.poll(() => calls.at(-1)?.get('from')).toBe(iso(now - 6 * hour))
  await expect.poll(() => span.evaluate(element => (element as HTMLElement).style.insetInlineEnd)).toBe('50%')
  await expect(group).toHaveAttribute('aria-expanded', 'true')
  await expect(page.getByTestId('adaptive-routing-all-incidents')).toHaveAttribute('href', /overlap=true/)
  const metricColumns = await overview.getByTestId('adaptive-routing-key').locator('dl').evaluateAll(elements =>
    elements.map(element => element.getBoundingClientRect().left))
  expect(new Set(metricColumns).size).toBe(1)

  await page.screenshot({ path: testInfo.outputPath('adaptive-dashboard-desktop.png'), fullPage: true, animations: 'disabled' })
  await timeline.getByRole('button').click()
  const detail = page.getByTestId('adaptive-incident-detail')
  await expect(detail).toContainText('Resolved')
  await expect(page).toHaveURL(/incident=held-incident/)
  await page.keyboard.press('Escape')
  await expect(detail).toHaveCount(0)
  await expect(timeline.getByRole('button')).toBeFocused()
  await expect(group).toHaveAttribute('aria-expanded', 'true')
  await overview.getByTestId('adaptive-routing-key').filter({ hasText: 'Account key' }).getByRole('button', { name: 'Incident details' }).click()
  await expect(detail).toContainText('Resolved')
  await page.keyboard.press('Escape')
  await expect(detail).toHaveCount(0)

  await page.setViewportSize({ width: 390, height: 844 })
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBeTruthy()
  await expect(overview.getByTestId('adaptive-routing-key').filter({ hasText: 'Account key' }).getByTestId('adaptive-routing-release')).toBeVisible()
  await page.screenshot({ path: testInfo.outputPath('adaptive-dashboard-mobile.png'), fullPage: true, animations: 'disabled' })
})

test('live refresh keeps the focused incident and its original bounds until the next page arrives', async ({ page }) => {
  const now = Date.parse('2026-12-04T14:00:00Z')
  await page.clock.install({ time: now })
  const at = (offset: number) => new Date(now + offset).toISOString()
  const incident = { ...heldIncident, opened_at: at(-3_600_000), updated_at: at(-3_600_000), last_seen: at(-3_600_000) }
  let initialEnd = ''
  let nextBounds: URLSearchParams | undefined
  let resolveNext!: () => void
  const releaseNext = new Promise<void>((resolve) => { resolveNext = resolve })
  await page.route('**/api/adaptive-routing/status', route => route.fulfill({ json: {
    enabled: true, routes: [], persistence: { healthy: true },
  } }))
  await page.route('**/api/adaptive-routing/incidents?*', async route => {
    const bounds = new URL(route.request().url()).searchParams
    const end = bounds.get('to')!
    if (!initialEnd) initialEnd = end
    if (end !== initialEnd) {
      nextBounds = bounds
      await releaseNext
    }
    return route.fulfill({ json: { incidents: [incident], total: 1 } })
  })
  await page.goto('/workspace/adaptive-routing')
  const history = page.getByTestId('adaptive-routing-history')
  const row = history.getByTestId('adaptive-routing-history-incident')
  const end = history.locator('time').last()
  const viewAll = page.getByTestId('adaptive-routing-all-incidents')
  await expect(row).toBeVisible()
  await row.focus()
  const initialHref = await viewAll.getAttribute('href')
  try {
    await page.clock.fastForward(61_000)
    await expect.poll(() => nextBounds?.get('to')).toBeTruthy()
    await expect(row).toBeFocused()
    await expect(end).toHaveAttribute('datetime', initialEnd)
    await expect(viewAll).toHaveAttribute('href', initialHref!)
  } finally {
    resolveNext()
  }
  await expect(end).toHaveAttribute('datetime', nextBounds!.get('to')!)
  await expect(viewAll).not.toHaveAttribute('href', initialHref!)
  await expect(row).toBeFocused()
})

test('incident list keeps the overlap date mode when a bound is cleared or edited', async ({ page }) => {
  const calls: URLSearchParams[] = []
  await page.route('**/api/adaptive-routing/incidents?*', route => {
    calls.push(new URL(route.request().url()).searchParams)
    return route.fulfill({ json: { incidents: [heldIncident], total: 1 } })
  })
  await page.goto('/workspace/adaptive-routing/incidents?live=false&overlap=true&from=2026-12-04T10%3A00%3A00Z&to=2026-12-04T14%3A00%3A00Z')
  const start = page.getByTestId('adaptive-incidents-from')
  const end = page.getByTestId('adaptive-incidents-to')
  await expect(start).toHaveAccessibleName('Overlapping from')
  await expect(end).toHaveAccessibleName('Overlapping to')
  await expect.poll(() => calls.at(-1)?.get('overlap')).toBe('true')
  const initialCount = calls.length
  const fromField = await start.inputValue()
  await start.fill('')
  await expect(page.getByText('Choose both dates to show incidents overlapping this period.')).toBeVisible()
  await expect(page.getByTestId('adaptive-incidents-table')).toHaveCount(0)
  expect(calls).toHaveLength(initialCount)
  await start.fill(fromField)
  await expect(page.getByTestId('adaptive-incidents-table')).toBeVisible()
  await expect(page.getByRole('button', { name: 'Clear period' })).toBeVisible()
  await page.getByRole('button', { name: 'Clear period' }).click()
  await expect(start).toHaveAccessibleName('Opened from')
  await expect(end).toHaveAccessibleName('Opened to')
  await expect.poll(() => calls.at(-1)?.get('overlap')).toBeNull()
  expect(calls.at(-1)?.get('from')).toBeNull()
  expect(calls.at(-1)?.get('to')).toBeNull()
})

test('route refresh clamps a removed page and a later polling failure retains the observed rows', async ({ page }) => {
  const routes = Array.from({ length: 26 }, (_, index) => ({
    provider: 'openai', key_id: `key-${index}`, key_name: `Key ${index}`, model: `Route ${index}`,
    state: 'healthy', score: 100, samples: 1, error_rate: 0, latency_ms: 40, inflight: 0,
    last_seen: '2026-11-21T10:00:00Z',
  }))
  let count = 26
  let fail = false
  await page.route('**/api/adaptive-routing/status', route => fail
    ? route.fulfill({ status: 503, json: { error: { message: 'Status unavailable' } } })
    : route.fulfill({ json: { enabled: true, routes: routes.slice(0, count) } }))
  await page.goto('/workspace/adaptive-routing?live=false')
  await page.getByRole('button', { name: 'Next page', exact: true }).click()
  await expect(page.getByText('Page 2 of 2', { exact: true })).toBeVisible()
  count = 1
  await page.getByRole('button', { name: 'Refresh', exact: true }).click()
  await expect(page.getByText('Page 1 of 1', { exact: true })).toBeVisible()
  await expect(page.getByTestId('adaptive-routing-table')).toContainText('Route 0')
  fail = true
  await page.getByRole('button', { name: 'Refresh', exact: true }).click()
  await expect(page.getByRole('alert')).toContainText('Status unavailable')
  await expect(page.getByTestId('adaptive-routing-table')).toContainText('Route 0')
})

for (const view of ['list', 'events'] as const) {
  test(`${view} pagination keeps Previous available when a new page fails and supports retry`, async ({ page }) => {
    let fail = true
    let releasePage!: () => void
    const pendingPage = new Promise<void>(resolve => { releasePage = resolve })
    await page.route('**/api/adaptive-routing/incidents?*', route => route.fulfill({ json: {
      incidents: [heldIncident], total: 1, next_cursor: view === 'list' ? 'page-two' : undefined,
    } }))
    const endpoint = view === 'list' ? '**/api/adaptive-routing/incidents?*' : '**/api/adaptive-routing/incidents/held-incident?*'
    await page.route(endpoint, async route => {
      const second = new URL(route.request().url()).searchParams.get('cursor') === 'page-two'
      if (second) {
        await pendingPage
        if (fail) return route.fulfill({ status: 503, json: { error: { message: 'Page unavailable' } } })
      }
      return route.fulfill({ json: view === 'list'
        ? { incidents: [{ ...heldIncident, key_name: second ? 'Older key' : 'Test key' }], total: 2, next_cursor: second ? undefined : 'page-two' }
        : { incident: heldIncident, events: [{ id: second ? 'older' : 'newer', kind: 'provider_note', message: second ? 'Older event' : 'Newer event', timestamp: heldIncident.opened_at }], next_cursor: second ? undefined : 'page-two' }
      })
    })
    await page.goto('/workspace/adaptive-routing/incidents?live=false')
    if (view === 'events') await page.getByTestId('adaptive-incident-open').click()
    const surface = view === 'events' ? page.getByTestId('adaptive-incident-detail') : page.locator('body')
    const previous = surface.getByRole('button', { name: 'Previous page', exact: true })
    const next = surface.getByRole('button', { name: 'Next page', exact: true })
    await next.click()
    await expect(previous).toBeEnabled()
    releasePage()
    await expect(surface.getByRole('alert')).toContainText('Page unavailable')
    await expect(previous).toBeEnabled()
    await previous.click()
    await expect(surface).toContainText(view === 'events' ? 'Newer event' : 'Test key')
    await next.click()
    await expect(surface.getByRole('alert')).toContainText('Page unavailable')
    fail = false
    await surface.getByRole('button', { name: 'Try again', exact: true }).click()
    await expect(surface).toContainText(view === 'events' ? 'Older event' : 'Older key')
    await expect(previous).toBeEnabled()
    await expect(next).toBeDisabled()
  })
}

test('cached event pages cannot restore older incident metadata after recovery', async ({ page }) => {
  const held: AdaptiveRoutingIncident = {
    ...heldIncident, updated_at: '2026-11-21T10:00:01.000000001Z', first_request_id: 'first-request', last_request_id: 'first-request',
  }
  // Both updates are in the same millisecond; Go timestamps retain nanoseconds.
  const recovered: AdaptiveRoutingIncident = {
    ...held, state: 'healthy', status: 'resolved', updated_at: '2026-11-21T10:00:01.00000001Z',
    closed_at: '2026-11-21T10:00:01.00000001Z', resolved_at: '2026-11-21T10:00:01.00000001Z',
    checks: 3, last_request_id: 'recovery-request',
  }
  const requestedCursors: string[] = []
  await page.route('**/api/adaptive-routing/incidents?*', route => route.fulfill({ json: { incidents: [held], total: 1 } }))
  await page.route('**/api/adaptive-routing/incidents/held-incident?*', route => {
    const cursor = new URL(route.request().url()).searchParams.get('cursor') ?? ''
    requestedCursors.push(cursor)
    return route.fulfill({ json: {
      incident: cursor ? recovered : held, condition_id: cursor ? undefined : 'cached-active-condition',
      events: [{ id: cursor || 'first', kind: 'provider_note', timestamp: held.opened_at, message: cursor ? 'Second event page' : 'First event page' }],
      next_cursor: cursor ? undefined : 'page-two',
    } })
  })
  await page.goto('/workspace/adaptive-routing/incidents?live=false')
  await page.getByTestId('adaptive-incident-open').click()
  const detail = page.getByTestId('adaptive-incident-detail')
  await expect(detail.getByTestId('adaptive-routing-release')).toBeVisible()
  await detail.getByRole('button', { name: 'Next page', exact: true }).click()
  await expect(detail).toContainText('The route serves normally again.')
  await expect(detail.getByTestId('adaptive-routing-release')).toHaveCount(0)
  await detail.getByRole('button', { name: 'Previous page', exact: true }).click()
  await expect(detail.getByTestId('adaptive-incident-events')).toContainText('First event page')
  expect(requestedCursors).toEqual(['', 'page-two'])
  await expect(detail).toContainText('The route serves normally again.')
  await expect(detail.getByText('Completed checks', { exact: true }).locator('..')).toContainText('3')
  await expect(detail.getByTestId('adaptive-incident-request').last()).toHaveAttribute('href', /selected_log=recovery-request/)
  await expect(detail.getByTestId('adaptive-routing-release')).toHaveCount(0)
})

test('Russian incident text follows system codes and preserves provider text and request links', async ({ page }, testInfo) => {
  await page.addInitScript(() => localStorage.setItem('bifrost.locale', 'ru'))
  const incident: AdaptiveRoutingIncident = {
    ...heldIncident, status: 'no_longer_observed', closed_at: '2026-11-21T11:00:00Z',
    summary: 'An old English summary', action: 'An old English action', first_request_id: 'request-evidence', last_request_id: 'request-evidence',
  }
  await page.route('**/api/adaptive-routing/incidents?*', route => route.fulfill({ json: { incidents: [incident], total: 1 } }))
  await page.route('**/api/adaptive-routing/incidents/held-incident?*', route => route.fulfill({ json: {
    incident, events: [
      ...['telemetry_removed', 'history_disabled', 'waiting_for_traffic', 'configuration_changed', 'manual_release', 'check_started', 'hold_released', 'held_again', 'held', 'state_changed'].map(kind => ({
        id: kind, kind, state: 'held', timestamp: incident.opened_at, message: 'Untranslated system fallback', request_id: 'request-evidence',
      })),
      { id: 'provider', kind: 'provider_note', timestamp: incident.opened_at, message: 'Provider diagnostic in original language' },
    ],
  } }))
  await page.goto('/workspace/adaptive-routing/incidents?live=false')
  await expect(page.getByTestId('adaptive-incident-row')).toContainText('Больше не наблюдается')
  await page.getByTestId('adaptive-incident-open').click()
  const detail = page.getByTestId('adaptive-incident-detail')
  await expect(detail).toContainText('В течение часа реальный трафик не подтвердил восстановление.')
  await expect(detail.getByTestId('adaptive-incident-events')).toContainText('Удержание')
  await expect(detail.getByTestId('adaptive-incident-events')).not.toContainText('request-evidence')
  await expect(detail.getByTestId('adaptive-incident-events').getByRole('link').first()).toHaveAttribute('href', /selected_log=request-evidence/)
  await expect(detail).toContainText('Provider diagnostic in original language')
  await expect(detail).not.toContainText('Untranslated system fallback')
  await expect(detail).not.toContainText('An old English')
  await expect(detail.getByTestId('adaptive-routing-release')).toHaveCount(0)
  await expect(detail.getByTestId('adaptive-incident-request')).toHaveAttribute('href', /selected_log=request-evidence/)
  await page.screenshot({ path: testInfo.outputPath('russian-incident.png'), fullPage: true })
})

test('release respects whole-key and model-scoped holds', async ({ page, dashboardPage }) => {
  const writes: unknown[] = []
  const common = { state: 'held', score: 0, samples: 1, error_rate: 1, latency_ms: 40, inflight: 0, last_seen: new Date().toISOString() }
  await page.route('**/api/adaptive-routing/status', (route) => route.fulfill({ json: { enabled: true, routes: [
    { ...common, provider: 'openai', key_id: 'account-key', key_name: 'Account key', model: 'a', failure_class: 'credential', hold_scope: 'key', condition_id: 'active-whole-key-condition' },
    { ...common, provider: 'openai', key_id: 'limited-key', key_name: 'Model key', model: 'b', failure_class: 'model_access', hold_scope: 'key_model', condition_id: 'active-model-condition' },
  ] } }))
  await page.route('**/api/adaptive-routing/conditions/clear', (route) => {
    writes.push(route.request().postDataJSON())
    return route.fulfill({ json: {} })
  })
  await page.goto('/workspace/adaptive-routing')
  await page.getByTestId('adaptive-routing-group').filter({ hasText: /OpenAI\s*a/ }).click()
  await page.getByTestId('adaptive-routing-key').filter({ hasText: 'Account key' }).getByTestId('adaptive-routing-release').click()
  await dashboardPage.waitForSuccessToast('Hold released. The next request can use this key.')
  await page.getByTestId('adaptive-routing-group').filter({ hasText: /OpenAI\s*b/ }).click()
  await page.getByTestId('adaptive-routing-key').filter({ hasText: 'Model key' }).getByTestId('adaptive-routing-release').click()
  await expect.poll(() => writes.length).toBe(2)
  expect(writes).toEqual([
    { condition_id: 'active-whole-key-condition' },
    { condition_id: 'active-model-condition' },
  ])
})

test('held keys list releases each condition once and confirms clearing all scopes', async ({ page }) => {
  const writes: unknown[] = []
  const key = { provider: 'openai', key_id: 'key-1', key_name: 'Account key', state: 'held', hold_scope: 'key', condition_id: 'hold-1', failure_class: 'credential', score: 0, samples: 1, error_rate: 1, latency_ms: 10, inflight: 0, last_seen: new Date().toISOString() }
  await page.route('**/api/adaptive-routing/status', route => route.fulfill({ json: {
    enabled: true, routes: writes.length ? [] : ['first', 'second'].map(model => ({ ...key, model })),
  } }))
  await page.route('**/api/adaptive-routing/conditions/clear', route => {
    writes.push(route.request().postDataJSON())
    return route.fulfill({ json: {} })
  })
  await page.goto('/workspace/adaptive-routing?live=false')
  await page.getByTestId('adaptive-open-holds').click()
  const panel = page.getByTestId('adaptive-held-keys')
  await expect(panel.getByRole('listitem')).toHaveCount(1)
  await panel.getByTestId('adaptive-release-all').click()
  await page.getByRole('alertdialog').getByRole('button', { name: 'Cancel' }).click()
  expect(writes).toEqual([])
  await panel.getByTestId('adaptive-release-all').click()
  await page.getByRole('alertdialog').getByRole('button', { name: 'Confirm' }).click()
  await expect(panel).toContainText('No held keys')
  expect(writes).toEqual([{}])
})

test('incident figures reflect the full result and open the longest ongoing incidents first', async ({ page }) => {
  await page.route('**/api/adaptive-routing/incidents?*', route => route.fulfill({ json: {
    incidents: [heldIncident], total: 278, summary: { needs_attention: 54, ongoing: 68, median_resolved_ms: 8000, longest_ongoing_ms: 75000, resolved: 210 },
  } }))
  await page.goto('/workspace/adaptive-routing/incidents?live=false')
  const figures = page.getByTestId('adaptive-incident-figures')
  await expect(figures).toContainText('278')
  await expect(figures).toContainText('54')
  await figures.getByRole('button', { name: /Longest ongoing/ }).click()
  await expect.poll(() => new URL(page.url()).searchParams.get('status')).toBe('ongoing')
  expect(new URL(page.url()).searchParams.get('sort')).toBe('longest')
})
