import { readFileSync } from 'fs'
import { resolve } from 'path'
import type { BrowserContext, Page } from '@playwright/test'
import { expect, test } from '../../core/fixtures/base.fixture'
import { openCommandPalette } from '../../core/utils/test-helpers'

const LOCALE_STORAGE_KEY = 'bifrost.locale'

// Expected strings come from the shipped catalogs, so a translation edit does not break the test.
function catalog(locale: string, namespace: string): Record<string, any> {
  return JSON.parse(readFileSync(resolve(__dirname, `../../../../ui/locales/${locale}/${namespace}.json`), 'utf8'))
}

function strings(locale: string) {
  return {
    language: catalog(locale, 'common').language as string,
    observability: catalog(locale, 'shell').nav.observability as string,
  }
}

async function selectLanguage(page: Page, locale: string) {
  await page.getByTestId('client-settings-language-select').click()
  await page.getByTestId(`client-settings-language-option-${locale}`).click()
}

async function expectLanguage(page: Page, locale: string) {
  const expected = strings(locale)
  await expect(page.locator('html')).toHaveAttribute('lang', locale)
  await expect(page.locator('label[for="client-settings-language"]')).toContainText(expected.language)
  await expect(page.getByRole('button', { name: expected.observability, exact: true })).toBeVisible()
}

test.describe('Language setting (Client Settings)', () => {
  test.beforeEach(async ({ page }) => {
    await page.goto('/workspace/config/client-settings')
    await expectLanguage(page, 'en')
  })

  test('lives in Client Settings with a beta badge, not in the topbar', async ({ page }) => {
    await expect(page.getByTestId('language-switcher')).toHaveCount(0)
    const label = page.locator('label[for="client-settings-language"]')
    await expect(label).toContainText(catalog('en', 'common').badges.beta as string)
  })

  test('switches between languages and persists the choice across a reload', async ({ page }) => {
    await selectLanguage(page, 'zh-CN')
    await expectLanguage(page, 'zh-CN')

    // Non-English to non-English must replace the previous translation, not fall back to English.
    await selectLanguage(page, 'ja')
    await expectLanguage(page, 'ja')
    expect(await page.evaluate((key) => localStorage.getItem(key), LOCALE_STORAGE_KEY)).toBe('ja')

    await page.reload()
    await expectLanguage(page, 'ja')

    await selectLanguage(page, 'en')
    await expectLanguage(page, 'en')
    expect(await page.evaluate((key) => localStorage.getItem(key), LOCALE_STORAGE_KEY)).toBe('en')
  })

  test('marks only the active language in the menu', async ({ page }) => {
    await selectLanguage(page, 'ja')
    await expectLanguage(page, 'ja')

    await page.getByTestId('client-settings-language-select').click()
    await expect(page.getByTestId('client-settings-language-option-ja')).toHaveAttribute('data-state', 'checked')
    await expect(page.getByTestId('client-settings-language-option-en')).toHaveAttribute('data-state', 'unchecked')
    await page.keyboard.press('Escape')
  })

  test('is reachable from the account menu outside Client Settings', async ({ page }) => {
    // Client Settings is gated by Settings View; the account menu is not.
    await page.goto('/workspace/logs')
    await page.locator('[data-testid="topbar-user-pill"], [data-testid="topbar-menu-btn"]').first().click()
    await page.getByTestId('topbar-language-submenu').hover()
    await expect(page.getByTestId('topbar-language-option-en')).toHaveAttribute('data-state', 'checked')
    await page.getByTestId('topbar-language-option-ja').click()

    await expect(page.locator('html')).toHaveAttribute('lang', 'ja')
    await expect(page.getByRole('button', { name: strings('ja').observability, exact: true })).toBeVisible()
    expect(await page.evaluate((key) => localStorage.getItem(key), LOCALE_STORAGE_KEY)).toBe('ja')

    await page.goto('/workspace/config/client-settings')
    await expectLanguage(page, 'ja')
    await selectLanguage(page, 'en')
    await expectLanguage(page, 'en')
  })

  test('renders a saved non-English language on first load', async ({ page }) => {
    await page.addInitScript((key) => localStorage.setItem(key, 'ja'), LOCALE_STORAGE_KEY)
    await page.goto('/workspace/config/client-settings')
    await expectLanguage(page, 'ja')

    await selectLanguage(page, 'zh-CN')
    await expectLanguage(page, 'zh-CN')
  })
})

type CatalogNamespace = 'config' | 'shell' | 'observability'

function holdRussianCatalog(namespace: CatalogNamespace) {
  const russian = catalog('ru', namespace)
  const markers = {
    config: [russian.clientSettings?.title, russian.saveChanges],
    shell: [russian.nav?.observability, russian.topbar?.accountMenu],
    observability: [russian.dashboard?.tabs.overview, russian.dashboard?.charts.costLoadFailed],
  }[namespace]
  let release!: () => void
  const gate = new Promise<void>(resolve => { release = resolve })
  return { markers, gate, release, url: '', requests: 0 }
}

async function setupLocalePreview(
  context: BrowserContext,
  page: Page,
  baseURL: string | undefined,
  previous: string,
  catalogs: ReturnType<typeof holdRussianCatalog>[],
  additionalReads: ReadonlyMap<string, unknown> = new Map(),
) {
  if (!baseURL) throw new Error('Bifrost URL is required')
  const origin = new URL(baseURL).origin
  const config = { is_db_connected: true, is_logs_connected: true, disable_onboarding: true, client_config: {}, framework_config: {} }
  const reads = new Map<string, unknown>([
    ['/api/config', config],
    ['/api/session/is-auth-enabled', { is_auth_enabled: false }],
    ['/api/version', '0.0.0'],
    ['/api/providers', { providers: [] }],
    ...additionalReads,
  ])
  const readCounts = new Map<string, number>()
  let holding = false
  await page.addInitScript(({ key, locale }) => localStorage.setItem(key, locale), { key: LOCALE_STORAGE_KEY, locale: previous })
  await context.routeWebSocket('**/*', socket => socket.close())
  await page.route('**/*', async route => {
    const { origin: seen, pathname } = new URL(route.request().url())
    if (seen !== origin) return route.abort()
    if (pathname.startsWith('/api/')) {
      if (pathname === '/api/session/ws-ticket') return route.fulfill({ status: 503 })
      if (route.request().method() !== 'GET') return route.abort()
      readCounts.set(pathname, (readCounts.get(pathname) ?? 0) + 1)
      if (reads.has(pathname)) return route.fulfill({ json: reads.get(pathname) })
      return route.fulfill({ status: 404 })
    }
    if (!holding || !pathname.includes('/assets/') || !pathname.endsWith('.js')) return route.continue()

    // Identify each real locale chunk without depending on its filename.
    const response = await route.fetch()
    const source = await response.text()
    const held = catalogs.find(candidate => candidate.markers.every(marker => source.includes(marker)))
    if (held) {
      held.url = route.request().url()
      held.requests++
      await held.gate
    }
    return route.fulfill({ response })
  })
  return { hold: () => { holding = true }, readCounts }
}

async function selectFromAccountMenu(page: Page, locale: string) {
  await page.getByTestId('topbar-menu-btn').or(page.getByTestId('topbar-user-pill')).first().press('ArrowDown')
  const submenu = page.getByTestId('topbar-language-submenu')
  await submenu.focus()
  await submenu.press('ArrowRight')
  await page.getByTestId('topbar-language-option-' + locale).press('Enter')
}

async function selectFromPalette(page: Page, locale: string) {
  await openCommandPalette(page)
  await page.getByTestId('command-palette-item-page:language').click()
  await page.getByTestId('command-palette-item-language:' + locale).click()
  await expect(page.getByTestId('command-palette')).toHaveCount(0)
}

function nextPaint(page: Page) {
  return page.evaluate(() => new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))))
}

for (const held of [
  { namespace: 'config', previous: 'fr', title: 'Keeps the last language chosen while a translation is loading' },
  { namespace: 'shell', previous: 'en', title: 'Keeps the workspace visible while its language is loading' },
  { namespace: 'config', previous: 'en', viaPalette: true, title: 'Keeps the Settings form open while applying a language from the command palette' },
] as const) {
  test(held.title, async ({ context, page, baseURL }) => {
    const russian = holdRussianCatalog(held.namespace)
    const preview = await setupLocalePreview(context, page, baseURL, held.previous, [russian])
    const preference = () => page.evaluate(key => localStorage.getItem(key), LOCALE_STORAGE_KEY)
    const viaPalette = 'viaPalette' in held
    const openApi = page.getByTestId('client-settings-openapi-url-input')
    const save = page.getByTestId('client-settings-save-btn')
    const unsavedUrl = 'https://example.test/unsaved-openapi.json'

    try {
      await page.goto('/workspace/config/client-settings')
      await expectLanguage(page, held.previous)
      if (viaPalette) await openApi.fill(unsavedUrl)
      preview.hold()
      if (viaPalette) await selectFromPalette(page, 'ru')
      else await selectFromAccountMenu(page, 'ru')
      await expect.poll(() => russian.url).not.toBe('')
      await nextPaint(page)
      if (viaPalette) {
        expect(await openApi.isVisible(), 'The current Settings form stays visible while its catalog is loading').toBe(true)
        await expect(openApi).toHaveValue(unsavedUrl)
        await expect(save).toHaveText(catalog(held.previous, 'config').saveChanges)
      }
      expect(await page.getByTestId('topbar-container-root').isVisible()).toBe(true)
      await expectLanguage(page, held.previous)
      await selectLanguage(page, held.previous)
      await expect.poll(preference).toBe(held.previous)

      // Either picker can cancel the other's pending selection. The import is still outstanding.
      await selectLanguage(page, 'ru')
      await expect.poll(preference).toBe('ru')
      await selectFromAccountMenu(page, held.previous)
      await expect.poll(preference).toBe(held.previous)
      russian.release()
      await page.evaluate(async asset => { await import(asset) }, russian.url)
      await nextPaint(page)
      await expectLanguage(page, held.previous)
      expect(await preference()).toBe(held.previous)
      if (viaPalette) await selectFromPalette(page, 'ru')
      else await selectLanguage(page, 'ru')
      await expectLanguage(page, 'ru')
      if (viaPalette) {
        await expect(openApi).toBeVisible()
        await expect(openApi).toHaveValue(unsavedUrl)
        await expect(save).toHaveText(catalog('ru', 'config').saveChanges)
      }
      expect(russian.requests).toBe(1)
    } finally {
      russian.release()
    }
  })
}

test('Switches the visible Analytics without waiting for previously visited Settings', async ({ context, page, baseURL }) => {
  const analytics = holdRussianCatalog('observability')
  const settings = holdRussianCatalog('config')
  const now = new Date('2026-03-08T07:30:00Z')
  const timestamp = new Date(now.getTime() - 15 * 60_000).toISOString()
  const costPath = '/api/logs/histogram/cost'
  await page.clock.setFixedTime(now)
  const preview = await setupLocalePreview(context, page, baseURL, 'en', [analytics, settings], new Map<string, unknown>([
    ['/api/providers', { providers: [{ name: 'fixture' }] }],
    ['/api/logs/filterdata', { teams: [] }],
    [costPath, {
      bucket_size_seconds: 60,
      models: ['fixture'],
      buckets: [{ timestamp, total_cost: 2.95, by_model: { fixture: 2.95 } }],
    }],
  ]))
  const cost = page.getByTestId('chart-cost-total-total-trigger')
  const amount = page.getByTestId('chart-cost-total-total-tooltip').getByRole('tooltip')
  const expectCost = async (label: RegExp) => {
    await page.getByTestId('dashboard-filter-daterange').focus()
    await cost.focus()
    await expect(amount).toHaveText(label)
    await page.keyboard.press('Escape')
  }

  try {
    await page.goto('/workspace/config/client-settings')
    await expectLanguage(page, 'en')
    await openCommandPalette(page)
    await page.getByTestId('command-palette-item-/workspace/dashboard').click()
    await expect(page).toHaveURL(/workspace\/dashboard/)
    await expectCost(/\$2\.95/)
    preview.hold()
    await selectFromPalette(page, 'ru')
    await expect.poll(() => analytics.url).not.toBe('')
    await nextPaint(page)
    expect(await cost.isVisible(), 'Analytics stays visible while its own catalog is loading').toBe(true)
    await expect(page.locator('html')).toHaveAttribute('lang', 'en')
    expect(settings.requests).toBe(0)

    analytics.release()
    // Settings stays blocked. Only the currently visible catalog may determine this transition.
    await expect(page.locator('html')).toHaveAttribute('lang', 'ru')
    await expectCost(/2,95\s*\$/)
    expect(settings.requests).toBe(0)
    expect(analytics.requests).toBe(1)
    expect(preview.readCounts.get(costPath)).toBe(1)
  } finally {
    analytics.release()
    settings.release()
  }
})
