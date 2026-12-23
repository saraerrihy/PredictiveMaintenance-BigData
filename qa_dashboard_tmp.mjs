export default async function run(page, ui) {
  const t0 = Date.now()
  try { await page.waitForFunction(() => document.body.innerText.length > 800, null, { timeout: 120000 }) } catch (e) {}
  const info = await page.evaluate(() => document.body.innerText.replace(/\s+/g, ' ').slice(0, 1800))
  await page.screenshot({ path: 'qa_dashboard_tmp.png' })
  return { ms: Date.now() - t0, info }
}
