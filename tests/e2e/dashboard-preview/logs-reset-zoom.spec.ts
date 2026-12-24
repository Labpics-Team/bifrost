import { expect, test, type Page } from '@playwright/test'

const periodWindow = 'period'
const resetId = 'logs-volume-chart-reset-zoom'
const liveId = 'logs-live-btn'

test.beforeEach(async ({ baseURL, context, page }) => {
  if (!baseURL) throw new Error('Bifrost preview URL is required')
  const origin = new URL(baseURL).origin
  const responses = new Map<string, unknown>([
    ['/api/config', { is_db_connected: true, is_logs_connected: true, client_config: {}, framework_config: {}, disable_onboarding: true }],
    ['/api/session/is-auth-enabled', { is_auth_enabled: false }],
    ['/api/version', '0.0.0'],
    ['/api/providers', { providers: [] }],
    ['/api/logs', { has_logs: true, logs: [], stats: { total_requests: 0 } }],
    ['/api/logs/filterdata', { metadata_keys: [] }],
    ['/api/logs/stats', { total_requests: 0, cache_hit_rate_total_requests: 0 }],
  ])
  await context.addInitScript(() => localStorage.setItem('logs-filter-sidebar-collapsed', 'true'))
  await context.routeWebSocket('**/*', socket => socket.close())
  await context.route('**/*', async route => {
    const { origin: seen, pathname, searchParams } = new URL(route.request().url())
    if (seen !== origin) return route.abort()
    if (!pathname.startsWith('/api/')) return route.continue()
    if (route.request().method() !== 'GET') return route.abort()
    if (responses.has(pathname)) return route.fulfill({ json: responses.get(pathname) })
    if (pathname === '/api/logs/histogram') {
      const explicit = searchParams.get('start_time')
      const from = explicit ? Date.parse(explicit) : Date.now() - 3_600_000
      const buckets = Array.from({ length: explicit ? 1 : 4 }, (_, i) => ({
        timestamp: new Date(from + i * 300_000).toISOString(),
        count: 10, success: 10, error: 0, cancelled: 0,
      }))
      return route.fulfill({ json: { buckets, bucket_size_seconds: 300 } })
    }
    if (pathname.startsWith('/api/logs/histogram/')) return route.fulfill({ json: { buckets: [], models: [], bucket_size_seconds: 300 } })
    return route.fulfill({ status: 404, json: { message: 'No Logs fixture for this request' } })
  })
  await page.goto('/workspace/logs?period=24h&polling=false')
  await expect(page.getByTestId(liveId)).toBeVisible()
})

const timeSelection = (page: Page) => {
  const values = new URL(page.url()).searchParams
  return { period: values.get(periodWindow) || '', live: values.get('polling') !== 'false' }
}

async function zoom(page: Page) {
  const bar = page.locator('.recharts-bar-rectangle path.recharts-rectangle').first()
  await expect(bar).toBeVisible()
  await bar.click()
  await expect.poll(() => timeSelection(page)).toEqual({ period: '', live: false })
  await expect(page.getByTestId(resetId)).toBeVisible()
}

test('Reset zoom restores the chosen Logs period without resuming Live', async ({ page }) => {
  await zoom(page)
  await page.getByTestId(resetId).click()
  await expect.poll(() => timeSelection(page)).toEqual({ period: '24h', live: false })
  await expect(page.getByTestId(resetId)).toHaveCount(0)
})

test('Choosing another Logs period while zoomed discards the old zoom origin', async ({ page }) => {
  await zoom(page)
  await page.getByTestId('filter-date-range').click()
  await page.getByTestId('datepicker-preset-btn-6h').click()
  await expect.poll(() => timeSelection(page)).toEqual({ period: '6h', live: true })
  await expect(page.getByTestId(resetId)).toHaveCount(0)
  await page.getByTestId(liveId).click()
  await expect.poll(() => timeSelection(page)).toEqual({ period: '6h', live: false })
  await zoom(page)
  await page.getByTestId(resetId).click()
  await expect.poll(() => timeSelection(page)).toEqual({ period: '6h', live: false })
})
