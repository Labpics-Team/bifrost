import { expect, test } from '../../core/fixtures/base.fixture'
import type { AdaptiveRoutingIncident, AdaptiveRoutingIncidentPage } from '../../../../ui/lib/types/adaptiveRouting'

// Only runtime-fixture.py enables this test. Never change a shared gateway.
const fixtureURL = process.env.ADAPTIVE_RUNTIME_FIXTURE_URL
test.use({ skipAutoLogin: true })
test.skip(!fixtureURL, 'Requires the isolated adaptive routing runtime fixture')

test('real requests produce durable incidents and native request logs across restart', async ({ page }, testInfo) => {
  test.setTimeout(180_000)
  const control = await page.request.get(`${fixtureURL}/_fixture/status`)
  const fixture = await control.json()
  expect(fixture.fixture).toBe('adaptive-routing')
  const gateway: string = fixture.gateway
  expect(new URL(gateway).hostname).toBe('127.0.0.1')
  const login = async () => {
    // A browser on Windows can reach a restarted WSL listener slightly later
    // than the fixture's in-WSL readiness probe. Observe from the caller too.
    await expect.poll(async () => {
      try { return (await page.request.get(`${gateway}/health`, { timeout: 1000 })).ok() } catch { return false }
    }).toBeTruthy()
    const response = await page.request.post(`${gateway}/api/session/login`, { data: { username: 'adaptive-test', password: 'adaptive-test-password' } })
    expect(response.ok(), await response.text()).toBeTruthy()
  }
  await login()
  const javascriptErrors: string[] = []
  page.on('pageerror', error => javascriptErrors.push(error.message))
  await page.goto(`${gateway}/workspace/adaptive-routing/settings`)
  const providerSelection = page.getByTestId('adaptive-routing-direction_selection_enabled')
  const keySelection = page.getByTestId('adaptive-routing-route_selection_enabled')
  const save = page.getByTestId('adaptive-routing-save')
  await expect(providerSelection).toBeChecked()
  await expect(keySelection).toBeChecked()
  for (const enabled of [false, true]) {
    await providerSelection.click()
    await keySelection.click()
    await save.click()
    await expect(page.getByText('Routing settings saved and applied.', { exact: true })).toBeVisible()
    await page.reload()
    await expect(providerSelection).toBeChecked({ checked: enabled })
    await expect(keySelection).toBeChecked({ checked: enabled })
  }

  const request = (id: string, data: Record<string, unknown> = {}, pin?: string) => page.request.post(`${gateway}/v1/chat/completions`, {
    headers: { 'x-request-id': id, ...(pin ? { 'x-bf-api-key-id': pin } : {}) },
    data: { model: 'openai/test-model', messages: [{ role: 'user', content: 'A controlled routing check' }], ...data },
  })
  const incidents = async () => (await (await page.request.get(`${gateway}/api/adaptive-routing/incidents`)).json()) as AdaptiveRoutingIncidentPage
  const getIncident = async (id: string) => (await (await page.request.get(`${gateway}/api/adaptive-routing/incidents/${id}`)).json()).incident as AdaptiveRoutingIncident
  const refusedId = `adaptive-refused-${Date.now()}`
  await page.request.post(`${fixtureURL}/_fixture/mode`, { data: { failure: 429 } })
  const refusal = await request(refusedId, {}, 'failure-key')
  expect(refusal.status(), await refusal.text()).toBe(429)
  await expect.poll(async () => (await incidents()).incidents.some(row => row.key_id === 'failure-key' && !row.closed_at)).toBeTruthy()
  const incident = (await incidents()).incidents.find(row => row.key_id === 'failure-key' && !row.closed_at)!
  expect(incident.first_request_id).toBe(refusedId)
  expect(incident.scope).toBe('key_model')

  const healthyId = `adaptive-skip-${Date.now()}`
  const healthy = await request(healthyId)
  expect(healthy.ok(), await healthy.text()).toBeTruthy()
  await expect.poll(async () => {
    const response = await page.request.get(`${gateway}/api/logs/${healthyId}`)
    return response.ok() ? (await response.json()).routing_engine_logs : ''
  }).toMatch(/loadbalancing/)

  await page.goto(`${gateway}/workspace/adaptive-routing/incidents?incident=${incident.id}`)
  await expect(page.getByTestId('adaptive-incident-detail')).toBeVisible()
  await expect(page.getByTestId('adaptive-incident-row').filter({ hasText: 'Failure key' }).getByTestId('adaptive-incident-cause')).toHaveText('Rate limit reached')
  await expect(page.getByTestId('adaptive-incident-detail').locator('dd').filter({ hasText: 'Rate limit reached' })).toBeVisible()
  await expect(page.getByTestId('adaptive-incident-events')).toContainText(/./)
  await page.screenshot({ path: testInfo.outputPath('durable-incident.png'), fullPage: true })
  await page.getByTestId('adaptive-incident-request').first().click()
  await expect(page.getByRole('tab', { name: /^Routing/ })).toBeVisible()
  await page.getByRole('tab', { name: /^Routing/ }).click()
  await expect(page.getByText('Loadbalancing', { exact: true }).first()).toBeVisible()
  await page.screenshot({ path: testInfo.outputPath('native-request-routing.png'), fullPage: true })

  // Kill, not a graceful checkpoint: committed holds and incidents must already be durable.
  const restarted = await page.request.post(`${fixtureURL}/_fixture/restart`, { data: { crash: true }, timeout: 90_000 })
  expect(restarted.ok(), await restarted.text()).toBeTruthy()
  await login()
  const restored = await getIncident(incident.id)
  expect(restored.closed_at).toBeUndefined()
  expect(restored.first_request_id).toBe(refusedId)
  const routeStatus = await (await page.request.get(`${gateway}/api/adaptive-routing/status`)).json()
  expect(routeStatus.persistence.healthy).toBeTruthy()
  expect(routeStatus.routes.some((row: { key_id: string; state: string }) => row.key_id === 'failure-key' && row.state === 'held')).toBeTruthy()

  await page.request.post(`${fixtureURL}/_fixture/mode`, { data: { failure: 0 } })
  await page.goto(`${gateway}/workspace/adaptive-routing`)
  const timeline = page.getByTestId('adaptive-routing-history')
  await expect(timeline.getByTestId('adaptive-routing-history-incident').filter({ hasText: 'Failure key' })).toBeVisible()
  await page.getByTestId('adaptive-routing-group').filter({ hasText: 'test-model' }).click()
  await expect(page.getByTestId('adaptive-routing-key').filter({ hasText: 'Failure key' })).toContainText('Held')
  await page.screenshot({ path: testInfo.outputPath('native-adaptive-dashboard.png'), fullPage: true, animations: 'disabled' })
  await page.getByTestId('adaptive-routing-key').filter({ hasText: 'Failure key' }).getByTestId('adaptive-routing-release').click()
  await expect(page.getByText('Hold released. The next request can use this key.', { exact: true })).toBeVisible()
  // Pin these real checks so acceptance does not depend on a random traffic share.
  for (let index = 0; index < 8; index++) {
    const response = await request(`adaptive-recovery-${Date.now()}-${index}`, {}, 'failure-key')
    expect(response.ok(), await response.text()).toBeTruthy()
    if ((await getIncident(incident.id)).status === 'resolved') break
  }
  const resolved = await getIncident(incident.id)
  expect(resolved.status).toBe('resolved')
  expect(resolved.failure_class).toBe('rate_limit')
  expect(resolved.resolved_at).toBeTruthy()
  expect(resolved.closed_at).toBeTruthy()
  await page.request.post(`${fixtureURL}/_fixture/restart`, { data: {}, timeout: 90_000 })
  await login()
  expect((await getIncident(incident.id)).resolved_at).toBe(resolved.resolved_at)

  // Native fallback and real SSE retain their actual key and routing explanation.
  await page.request.post(`${fixtureURL}/_fixture/mode`, { data: { failure: 503 } })
  const fallback = await request(`adaptive-fallback-${Date.now()}`, { model: 'openai/unavailable-model', fallbacks: ['backup/test-model'] })
  expect(fallback.ok(), await fallback.text()).toBeTruthy()
  const streamId = `adaptive-stream-${Date.now()}`
  const stream = await request(streamId, { stream: true }, 'healthy-key')
  expect(stream.ok(), await stream.text()).toBeTruthy()
  expect(stream.headers()['content-type']).toContain('text/event-stream')
  expect(await stream.text()).toContain('data: [DONE]')
  await expect.poll(async () => {
    const response = await page.request.get(`${gateway}/api/logs/${streamId}`)
    if (!response.ok()) return null
    const log = await response.json()
    return { key: log.selected_key_id, name: log.selected_key_name, explanation: log.routing_engine_logs }
  }).toEqual({ key: 'healthy-key', name: 'Healthy key', explanation: expect.stringMatching(/explicit/i) })
  await page.goto(`${gateway}/workspace/adaptive-routing/incidents?incident=${incident.id}`)
  await expect(page.getByTestId('adaptive-incident-detail')).toContainText('Resolved')
  await expect(page.getByTestId('adaptive-incident-detail').locator('dd').filter({ hasText: 'Rate limit reached' })).toBeVisible()
  await expect(page.getByTestId('adaptive-incident-event-cause').first()).toContainText('Rate limit reached')
  // Incident history survives the independent retention/deletion of request evidence.
  const deleted = await page.request.delete(`${gateway}/api/logs`, { data: { ids: [refusedId] } })
  expect(deleted.ok(), await deleted.text()).toBeTruthy()
  await page.getByTestId('adaptive-incident-request').first().click()
  await expect(page.getByText('log not found', { exact: false }).first()).toBeVisible()
  await page.goto(`${gateway}/workspace/adaptive-routing/incidents?incident=${incident.id}`)
  await expect(page.getByTestId('adaptive-incident-detail')).toContainText('Resolved')
  await expect(page.getByTestId('adaptive-incident-detail').locator('dd').filter({ hasText: 'Rate limit reached' })).toBeVisible()
  await expect(page.getByTestId('adaptive-incident-event-cause').first()).toContainText('Rate limit reached')
  await page.setViewportSize({ width: 390, height: 844 })
  await page.screenshot({ path: testInfo.outputPath('incident-mobile.png'), fullPage: true, animations: 'disabled' })
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBeTruthy()
  expect(javascriptErrors).toEqual([])
  // Real clock and native maintenance: polling must not manufacture recovery evidence.
  const transientIds = Array.from({ length: 3 }, (_, index) => `adaptive-transient-${Date.now()}-${index}`)
  for (const id of transientIds) {
    const response = await request(id, {}, 'failure-key')
    expect(response.status(), await response.text()).toBe(503)
  }
  const keyStatus = async () => {
    const status = await (await page.request.get(`${gateway}/api/adaptive-routing/status`)).json()
    return status.routes.find((row: { provider: string; model: string; key_id: string }) => row.provider === 'openai' && row.model === 'test-model' && row.key_id === 'failure-key')
  }
  await expect.poll(async () => (await keyStatus())?.state).toBe('failed')
  await expect.poll(async () => (await incidents()).incidents.some(row => row.key_id === 'failure-key' && row.model === 'test-model' && row.state === 'failed' && !row.closed_at)).toBeTruthy()
  const failedStatus = await keyStatus()
  expect(failedStatus.state).toBe('failed')
  expect(failedStatus.score).toBe(0)
  const transient = (await incidents()).incidents.find(row => row.key_id === 'failure-key' && row.model === 'test-model' && !row.closed_at)!
  expect(transient.state).toBe('failed')
  expect(transient.last_request_id).toBe(transientIds.at(-1))
  await page.request.post(`${fixtureURL}/_fixture/mode`, { data: { failure: 0 } })
  await expect.poll(async () => (await keyStatus()).state, { timeout: 65_000, intervals: [250, 1000] }).toBe('recovering')
  const recoveringStatus = await keyStatus()
  expect(recoveringStatus.score).toBeGreaterThan(0)
  expect(recoveringStatus.score).toBeLessThan(100)
  for (const field of ['samples', 'error_rate', 'latency_ms', 'last_seen']) expect(recoveringStatus[field]).toBe(failedStatus[field])
  await expect.poll(async () => (await getIncident(transient.id)).status, { timeout: 35_000, intervals: [250, 1000] }).toBe('recovering')
  const cooldown = await (await page.request.get(`${gateway}/api/adaptive-routing/incidents/${transient.id}`)).json()
  expect(cooldown.incident.last_seen).toBe(transient.last_seen)
  expect(cooldown.incident.last_request_id).toBe(transient.last_request_id)
  expect(cooldown.incident.closed_at).toBeUndefined()
  const elapsed = cooldown.events.find((event: { kind: string; message: string }) => event.kind === 'state_changed' && /cooldown elapsed/.test(event.message))
  expect(elapsed).toBeTruthy()
  expect(elapsed.request_id).toBeFalsy()
  await page.goto(`${gateway}/workspace/adaptive-routing/incidents?incident=${transient.id}`)
  await expect(page.getByTestId('adaptive-incident-detail')).toContainText('Recovering')
  await page.screenshot({ path: testInfo.outputPath('transient-cooldown.png'), fullPage: true, animations: 'disabled' })
  const recovery = await request(`adaptive-after-cooldown-${Date.now()}`, {}, 'failure-key')
  expect(recovery.ok(), await recovery.text()).toBeTruthy()
  expect((await keyStatus()).samples).toBe(failedStatus.samples + 1)
  // Only one key is configured for this model. A rate limit must reach
  // the caller and the next request must reach the provider without waiting.
  const path = gateway + '/api/adaptive-routing/config'
  const defaults = await (await page.request.get(path)).json()
  for (const enabled of [true, false]) {
    const settings = { ...defaults, direction_selection_enabled: enabled, route_selection_enabled: enabled }
    const saved = await page.request.put(path, { data: settings })
    expect(saved.ok(), await saved.text()).toBeTruthy()
    await page.request.post(fixtureURL + '/_fixture/mode', { data: { failure: 429 } })
    const solo = { model: 'openai/unavailable-model' }
    const id = 'adaptive-solo-' + enabled + '-' + Date.now()
    const limited = await request(id, solo)
    expect(limited.status(), await limited.text()).toBe(429)
    const active = (await incidents()).incidents.find(row => row.model === 'unavailable-model' && row.key_id === 'failure-key' && !row.closed_at)
    expect(active).toMatchObject({ status: 'needs_attention', state: 'held', failure_class: 'rate_limit' })
    await page.request.post(fixtureURL + '/_fixture/mode', { data: { failure: 0 } })
    const retry = await request('next-' + id, solo)
    expect(retry.status(), await retry.text()).toBe(200)
    expect((await getIncident(active!.id)).status).toBe('recovering')
    await expect.poll(async () => {
      const row = await page.request.get(gateway + '/api/logs/' + id)
      return row.ok() ? (await row.json()).metadata : null
    }).toMatchObject({ bifrost_alb_decision: enabled ? 'pinned' : 'disabled', bifrost_alb_key_decision: 'single', bifrost_alb_failure_class: 'rate_limit' })
  }
  expect(javascriptErrors).toEqual([])
  await testInfo.attach('runtime-receipt', { body: JSON.stringify({ refusedId, healthyId, streamId, incident: resolved, transient: cooldown, fixture: await (await page.request.get(`${fixtureURL}/_fixture/status`)).json() }, null, 2), contentType: 'application/json' })
})
