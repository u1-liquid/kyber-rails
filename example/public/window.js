function check(valid) {
  if (!valid) throw new Error('Invalid chat window')
}

export function applyFrame(state, frame) {
  const { type, rev, remove, upsert, order } = frame
  let rows
  if (!state) {
    check(type === 'snapshot' && rev === 0)
    rows = frame.rows
  } else {
    check(type === 'delta' && rev === state.rev + 1)
    check([remove, upsert, order].every(Array.isArray))
    const next = new Map(state.rows.map(row => [row.id, row]))
    const changed = new Set(remove)
    for (const id of remove) check(next.delete(id))
    for (const row of upsert) {
      check(!changed.has(row.id))
      changed.add(row.id)
      next.set(row.id, row)
    }
    check(next.size === order.length)
    rows = order.map(id => next.get(id))
  }
  check(Array.isArray(rows) && rows.length <= 50)
  const ids = new Set()
  for (const row of rows) {
    check(row && Object.keys(row).length === 3 && typeof row.id === 'string' && row.id !== '')
    check(typeof row.author === 'string' && typeof row.body === 'string' && !ids.has(row.id))
    ids.add(row.id)
  }
  return { rev, rows }
}
