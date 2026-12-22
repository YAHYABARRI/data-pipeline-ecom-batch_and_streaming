import { test, expect } from '@playwright/test'

test('customer can reach the storefront shell', async ({ page }) => {
  await page.goto('/')
  await expect(page.getByRole('link', { name: /northstar/i })).toBeVisible()
  await expect(page.getByRole('heading', { name: /find your next favorite/i })).toBeVisible()
})

test('customer can navigate to registration', async ({ page }) => {
  await page.goto('/login')
  await page.getByRole('link', { name: /create an account/i }).click()
  await expect(page.getByRole('heading', { name: /create your account/i })).toBeVisible()
})
