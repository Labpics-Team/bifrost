import { defineConfig } from '@playwright/test'

const baseURL = 'http://127.0.0.1:4173'

export default defineConfig({
  testDir: '.',
  forbidOnly: !!process.env.CI,
  workers: 1,
  reporter: 'list',
  use: { baseURL, serviceWorkers: 'block' },
  webServer: {
    // Serve the Dashboard build already produced by the verification job.
    command: 'npm run start -- --host 127.0.0.1 --port 4173 --strictPort',
    cwd: '../../../ui',
    url: baseURL,
    reuseExistingServer: false,
  },
})
