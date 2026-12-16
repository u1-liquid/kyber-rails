import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import test from 'node:test'
import { firefox } from 'playwright'

function sql(statement) {
  const args = ['psql', '-XAtq', '-v', 'ON_ERROR_STOP=1', '-U', 'postgres', '-d', 'chat', '-c', statement]
  const command = process.env.CHAT_SOCKET
    ? ['psql', '-h', process.env.CHAT_SOCKET, ...args.slice(1)]
    : ['docker', 'compose', 'exec', '-T', 'db', ...args]
  return execFileSync(command[0], command.slice(1), { encoding: 'utf8' }).trim()
}

test('two guests see committed changes and recover missed messages without navigation', async t => {
  const browser = await firefox.launch()
  t.after(() => browser.close())
  const pages = await Promise.all([browser.newPage(), browser.newPage()])
  const [a, b] = pages
  let navigations = 0
  for (const page of pages) {
    page.setDefaultTimeout(20000)
    page.on('pageerror', console.error)
    page.on('framenavigated', () => navigations++)
    await page.goto(process.env.CHAT_URL || 'http://localhost:3000')
    await page.getByText('Live', { exact: true }).waitFor()
  }
  const guest = page => page.locator('#guest').innerText()
  assert.notEqual(await guest(a), await guest(b))
  const tag = randomUUID().slice(0, 8)
  const first = `Hello <b>${tag}</b>`
  const reply = `Hi there! ${tag}`
  const incoming = `From SQL ${tag}`
  const edited = `Edited ${tag}`
  const row = (page, text) => page.locator('li').filter({ has: page.getByText(text, { exact: true }) })
  async function both(text, state = 'visible') {
    for (const page of pages) await row(page, text).waitFor({ state })
  }
  for (const [sender, text] of [[a, first], [b, reply]]) {
    await sender.getByLabel('Message', { exact: true }).fill(text)
    await sender.getByRole('button', { name: 'Send' }).click()
    await both(text)
    for (const page of pages) assert.equal(await row(page, text).locator('strong').innerText(), await guest(sender))
  }
  const id = sql(`INSERT INTO messages(author, body) VALUES ('SQL', '${incoming}') RETURNING id`)
  assert.match(id, /^\d+$/)
  await both(incoming)
  sql(`UPDATE messages SET body = '${edited}' WHERE id = ${id}`)
  await both(edited)
  await both(incoming, 'detached')
  for (const page of pages) {
    assert.deepEqual((await page.locator('li p').allTextContents()).slice(-3), [first, reply, edited])
  }
  await a.screenshot({ path: process.env.SCREENSHOT || 'chat.png' })
  sql(`DELETE FROM messages WHERE id = ${id}`)
  await both(edited, 'detached')
  await b.context().setOffline(true)
  await b.getByText('Reconnecting', { exact: true }).waitFor()
  sql(`INSERT INTO messages(author, body) VALUES ('SQL', '${incoming}')`)
  await row(a, incoming).waitFor()
  await b.context().setOffline(false)
  await both(incoming)
  await both(reply)
  assert.equal(navigations, 2)
})
