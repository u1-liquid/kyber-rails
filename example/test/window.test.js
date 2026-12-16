import assert from 'node:assert/strict'
import test from 'node:test'
import { applyFrame } from '../public/window.js'

const row = id => [id, 'Guest', id]
const initial = { type: 'snapshot', stream: 'default', cols: [['id', 20], ['author', 25], ['body', 25]], rev: 0, rows: [row('10'), row('9')] }
const change = { type: 'delta', stream: 'default', rev: 1, edits: [['r', 1], ['a', 0, row('11')]] }

test('apply sequential edits and replacements without mutating earlier revisions', () => {
  const state = applyFrame(null, initial)
  const next = applyFrame(state, change)
  assert.deepEqual(next.rows, [row('11'), row('10')])
  assert.deepEqual(applyFrame(next, { ...change, rev: 2, edits: [['m', 0, 1]] }).rows, [row('10'), row('11')])
  assert.deepEqual(applyFrame(next, { ...initial, rev: 2, rows: [] }).rows, [])
  for (const invalid of [{ rev: 2 }, { stream: 'other' }, { edits: [['r', -1]] }, { edits: [['m', 1, 2]] },
    { edits: [['a', 0, row('9')]] }, { edits: [['a', 0, [null]]] }, { edits: [['a', 3, row('11')]] }]) {
    assert.throws(() => applyFrame(state, { ...change, ...invalid }))
  }
  assert.deepEqual(state.rows, [row('10'), row('9')])
  assert.throws(() => applyFrame(null, change))
  assert.throws(() => applyFrame(state, initial))
  assert.throws(() => applyFrame(null, { ...initial, cols: initial.cols.toReversed() }))
  assert.deepEqual(applyFrame(null, { ...initial, rows: [] }).rows, [])
})
