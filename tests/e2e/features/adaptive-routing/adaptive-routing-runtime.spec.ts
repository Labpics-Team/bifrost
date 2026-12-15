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
  await expect(page.getByTestId('adaptive-routing-save')).toBeVisible()
  await page.getByTestId('adaptive-routing-save').click()
  await expect(page.getByText('Routing settings saved and applied.', { exact: true })).toBeVisible()

  const request = (id: string, data: Record<string, unknown> = {}, pin?: string) => page.request.post(`${gateway}/v1/chat/completions`, {
    headers: { 'x-request-id': id, ...(pin ? { 'x-bf-api-key-id': pin } : {}) },
    data: { model: 'openai/test-model', messages: [{ role: 'user', content: 'A controlled routing check' }], ...data },
  })
  const incidents = async () => (await (await page.request.get(`${gateway}/api/adaptive-routing/incidents`)).json()) as AdaptiveRoutingIncidentPage
  const getIncident = async (id: string) => (await (await page.request.get(`${gateway}/api/adaptive-routing/incidents/${id}`)).json()).incident as AdaptiveRoutingIncident
  // The provider decides when a transient limit has cleared, even with no other key for this model.
  const calls = async () => (await (await page.request.get(`${fixtureURL}/_fixture/status`)).json()).requests
  const before = (await calls()).length
  for (const failure of [429, 0]) {
    await page.request.post(`${fixtureURL}/_fixture/mode`, { data: { failure } })
    const reply = await request(`limit-${failure}-${Date.now()}`, { model: 'openai/unavailable-model' })
    expect(reply.status()).toBe(failure || 200)
    if (!failure) expect((await reply.json()).choices[0].message.content).toBe('Fixture response')
  }
  expect((await calls()).slice(before)).toMatchObject([
    { key: 'failure', status: 429, stream: false },
    { key: 'failure', status: 200, stream: false },
  ])
  const refusedId = `adaptive-refused-${Date.now()}`
  await page.request.post(`${fixtureURL}/_fixture/mode`, { data: { failure: 404 } })
  const refusal = await request(refusedId, {}, 'failure-key')
  expect(refusal.status(), await refusal.text()).toBe(404)
  await expect.poll(async () => (await incidents()).incidents.some(row => row.key_id === 'failure-key' && row.model === 'test-model' && !row.closed_at)).toBeTruthy()
  const incident = (await incidents()).incidents.find(row => row.key_id === 'failure-key' && row.model === 'test-model' && !row.closed_at)!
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
  await expect(page.getByTestId('adaptive-incident-row').filter({ hasText: /test-model.*Failure key/ }).getByTestId('adaptive-incident-cause')).toHaveText('No model access')
  await expect(page.getByTestId('adaptive-incident-detail').locator('dd').filter({ hasText: 'No model access' })).toBeVisible()
  await expect(page.getByTestId('adaptive-incident-events')).toContainText(/./)
  await expect(page.getByTestId('adaptive-incident-metrics')).toBeVisible()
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
  await expect(timeline.getByTestId('adaptive-routing-history-incident').filter({ hasText: /Failure key.*test-model/ })).toBeVisible()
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
  expect(resolved.failure_class).toBe('model_access')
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
  await expect(page.getByTestId('adaptive-incident-detail').locator('dd').filter({ hasText: 'No model access' })).toBeVisible()
  await expect(page.getByTestId('adaptive-incident-event-cause').first()).toContainText('No model access')
  // Incident history survives the independent retention/deletion of request evidence.
  const deleted = await page.request.delete(`${gateway}/api/logs`, { data: { ids: [refusedId] } })
  expect(deleted.ok(), await deleted.text()).toBeTruthy()
  await page.getByTestId('adaptive-incident-request').first().click()
  await expect(page.getByText('log not found', { exact: false }).first()).toBeVisible()
  await page.goto(`${gateway}/workspace/adaptive-routing/incidents?incident=${incident.id}`)
  await expect(page.getByTestId('adaptive-incident-detail')).toContainText('Resolved')
  await expect(page.getByTestId('adaptive-incident-detail').locator('dd').filter({ hasText: 'No model access' })).toBeVisible()
  await expect(page.getByTestId('adaptive-incident-event-cause').first()).toContainText('No model access')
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
  expect(javascriptErrors).toEqual([])
  await testInfo.attach('runtime-receipt', { body: JSON.stringify({ refusedId, healthyId, streamId, incident: resolved, transient: cooldown, fixture: await (await page.request.get(`${fixtureURL}/_fixture/status`)).json() }, null, 2), contentType: 'application/json' })
})

test('a removed credential hands off intact history only before the answer starts', async ({ request }) => {
  const status = async () => (await (await request.get(`${fixtureURL}/_fixture/status`)).json())
  const { gateway, fixture } = await status()
  expect(fixture).toBe('adaptive-routing')
  expect(new URL(gateway).hostname).toBe('127.0.0.1')
  const login = await request.post(`${gateway}/api/session/login`, { data: { username: 'adaptive-test', password: 'adaptive-test-password' } })
  expect(login.ok()).toBeTruthy()

  const model = 'backup/future-model'
  const headers = { 'session-id': 'rotation-test' }
  const input = [
    { type: 'context_compaction', id: 'cmp_1', encrypted_content: 'previous-window' },
    { type: 'configuration_update', reasoning: { effort: 'high' } },
    { type: 'reasoning', id: 'rs_1', summary: [], encrypted_content: 'original-signature', status: 'completed' },
    { type: 'function_call', id: 'fc_1', name: 'write', call_id: 'call_1', arguments: '{}', status: 'completed' },
    { type: 'function_call_output', call_id: 'call_1', output: 'already done' },
    { type: 'clock_call', id: 'c_1', call_id: 'call_2' },
    { type: 'clock_call_output', id: 'co_1', call_id: 'call_2', output: '12:00' },
    { type: 'message', role: 'user', content: 'continue' },
  ]
  const data = { model, input, include: ['reasoning.encrypted_content'], store: false, prompt_cache_key: 'stable', tools: [{ type: 'clock' }],
    reasoning: { experimental: { persistent: { deadline: '24h' } } } }
  const send = async (outcomes: string[], overrides = {}, fallbacks?: string[]) => {
    const before = (await status()).requests.length
    const mode = await request.post(`${fixtureURL}/_fixture/mode`, { data: { outcomes } })
    expect(mode.ok()).toBeTruthy()
    const reply = await request.post(`${gateway}/v1/responses`, { data: { ...data, ...overrides, fallbacks }, headers })
    const calls = (await status()).requests.slice(before)
    expect(calls.map((call: { outcome: string }) => call.outcome)).toEqual(outcomes)
    for (const { body } of calls) {
      expect(body).toMatchObject({ input, include: data.include, prompt_cache_key: 'stable', reasoning: data.reasoning, tools: data.tools, ...overrides })
      expect(body.reasoning).not.toHaveProperty('effort')
    }
    return { reply, keys: calls.map((call: { key: string }) => call.key) }
  }
  const warm = await request.post(`${gateway}/v1/responses`, {
    headers: { ...headers, 'x-bf-api-key-id': 'temporary-key' }, data: { model, input: 'start' },
  })
  expect(warm.ok(), await warm.text()).toBeTruthy()
  expect((await send(['success'])).keys).toEqual(['temporary'])
  const deleted = await request.delete(`${gateway}/api/providers/backup/keys/temporary-key`)
  expect(deleted.ok(), await deleted.text()).toBeTruthy()

  const resumed = await send(['reject', 'success'])
  expect([...resumed.keys].sort()).toEqual(['left', 'right'])
  expect((await resumed.reply.json()).output[0].content[0].text).toBe('continued safely')
  const bound = resumed.keys[1]
  // Reuse the actual output, including previous tool work, on each turn.
  // Even an accepted response may report that the model removed context.
  let previous = await resumed.reply.json()
  let history = [...input]
  for (let turn = 0; turn < 6; turn++) {
    history = [...history, ...previous.output, { type: 'message', role: 'user', content: `step ${turn}` }]
    const { reply, keys } = await send([turn === 2 ? 'transformed' : 'success'], { input: history })
    expect(keys).toEqual([bound])
    expect((await status()).requests.at(-1).body.input).toEqual(history)
    previous = await reply.json()
    expect(previous.output[0].content[0].text).toBe('continued safely')
    expect(previous.usage.input_tokens_details.cached_tokens).toBe(1024)
    if (turn === 2) {
      expect(previous.input_transformations).toMatchObject([{ id: 'rs_1', action: 'removed', reason: 'prefix_mismatch' }])
    }
  }
  // The same adapter and session can receive Chat between Responses turns.
  const cache = { prompt_cache_key: data.prompt_cache_key, prompt_cache_retention: '24h' }
  const beforeChat = (await status()).requests.length
  const chat = await request.post(`${gateway}/v1/chat/completions`, {
    headers, data: { model, messages: [{ role: 'user', content: 'next' }], ...cache },
  })
  expect((await chat.json()).choices[0].message.content).toBe('Fixture response')
  expect((await status()).requests.slice(beforeChat)).toMatchObject([{ key: bound, body: cache }])
  expect((await send(['success'])).keys).toEqual([bound])
  const stored = await send(['missing', 'success'], { stream: true, previous_response_id: 'resp_prior' })
  expect(stored.keys).toEqual([bound, resumed.keys[0]])
  expect(await stored.reply.text()).toContain('continued safely')

  const byParameter = await send(['no_access', 'success'], { previous_response_id: 'resp_prior' })
  expect(new Set(byParameter.keys).size).toBe(2)
  expect((await byParameter.reply.json()).output[0].content[0].text).toBe('continued safely')

  const invalid = await send(['invalid'])
  expect(invalid.reply.status()).toBe(400)
  const refused = await send(['reject', 'reject'])
  expect(new Set(refused.keys).size).toBe(2)
  expect(refused.reply.status()).toBe(400)
  expect((await refused.reply.json()).error).toMatchObject({ code: 'invalid_encrypted_content', message: expect.stringContaining('export') })
  // A checkpoint needs this route. The same turn with inline history may
  // use the caller's other model, with the original signature and tool result.
  const backups = ['backup/other-model']
  expect((await send(['reject', 'reject'], {}, backups)).reply.status()).toBe(400)
  const inline = { input: input.slice(1) }
  const checkpoint = { type: 'future_state', id: 'opaque_1', encrypted_content: 'previous-window', metadata: { frame: [1, 2] } }
  expect((await send(['reject', 'reject'], { input: [checkpoint, ...inline.input] }, backups)).reply.status()).toBe(400)
  const alternate = await send(['reject', 'reject', 'success'], inline, backups)
  expect(alternate.keys.at(-1)).toBe('backup')
  expect((await alternate.reply.json()).output[0].content[0].text).toBe('continued safely')
  // The fixture's catalog describes test-model as a basic Chat model. The
  // default compatibility plugin may adapt its request only on that attempt.
  const adapted = await request.post(`${gateway}/v1/responses`, {
    headers, data: { ...data, ...inline, model: 'backup/test-model' },
  })
  expect((await adapted.json()).extra_fields.dropped_compat_plugin_params).toEqual(expect.arrayContaining(['reasoning', 'tools']))
  expect((await status()).requests.at(-1).body.input).toEqual(inline.input)
  expect((await send(['success'], inline)).keys[0]).not.toBe('backup')
  for (const outcome of ['empty', 'error', 'truncated']) {
    const recovered = await send([outcome, 'success'], outcome === 'truncated' ? { stream: true } : {})
    expect(await recovered.reply.text()).toContain('continued safely')
  }
  const unknown = await send(['unknown'], inline, backups)
  expect(unknown.reply.status()).toBe(424)
  expect(unknown.reply.headers()['x-should-retry']).toBe('false')
  expect(await unknown.reply.text()).toContain('before resubmitting')
  const job = await send(['background'], { stream: true, background: true, store: true })
  const pending = await job.reply.text()
  expect(pending).toContain('resp_running')
  expect(pending).not.toContain('response.completed')

  for (const turn of [inline, { ...inline, stream: true }]) {
    const receipt = await send(['receipt'], turn, backups)
    const payload = await receipt.reply.text()
    expect(payload).toContain('resp_17')
    expect(payload).toContain('receipt-17')
    expect(payload).toContain('server_error')
    const unreadable = await send(['unreadable'], turn, backups)
    expect(await unreadable.reply.text()).toContain('resp_17')
  }

  const partial = await send(['partial'], { stream: true })
  const stream = await partial.reply.text()
  expect(stream).toContain('continued safely')
  expect(stream).not.toContain('response.completed')
  expect(stream).toContain('invalid_encrypted_content')
})
