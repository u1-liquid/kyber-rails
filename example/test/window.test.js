import assert from 'node:assert/strict'
import test from 'node:test'
import { applyFrame } from '../public/window.js'

const row = id => ({ id, author: 'Guest', body: id })
const initial = { type: 'snapshot', rev: 0, rows: [row('10'), row('9')] }
const change = { type: 'delta', rev: 1, remove: ['9'], upsert: [row('11')], order: ['11', '10'] }

test('use server order and reject gaps or inconsistent membership without mutating the view', () => {
  const state = applyFrame(null, initial)
  assert.deepEqual(applyFrame(state, change).rows, [row('11'), row('10')])
  for (const invalid of [{ rev: 2 }, { order: ['10', '10'] }, { remove: [] }, { upsert: [row('9')] }]) {
    assert.throws(() => applyFrame(state, { ...change, ...invalid }))
  }
  assert.deepEqual(state.rows, [row('10'), row('9')])
  assert.throws(() => applyFrame(null, change))
  assert.throws(() => applyFrame(state, initial))
  assert.deepEqual(applyFrame(null, { ...initial, rows: [] }).rows, [])
})
