function check(valid) {
  if (!valid) throw new Error('Invalid chat window')
}

export function applyFrame(state, frame) {
  const { type, stream, rev, edits } = frame
  check(stream === 'default' && rev === (state ? state.rev + 1 : 0))
  let rows
  if (type === 'snapshot') {
    check(JSON.stringify(frame.cols) === JSON.stringify([['id', 20], ['author', 25], ['body', 25]]))
    rows = frame.rows
  } else {
    check(type === 'delta' && state && Array.isArray(edits))
    rows = state.rows.slice()
    for (const edit of edits) {
      check(Array.isArray(edit))
      const [op, index, value] = edit
      check(Number.isInteger(index) && index >= 0 && index <= rows.length)
      if (op === 'a') {
        check(edit.length === 3)
        rows.splice(index, 0, value)
      } else {
        check(index < rows.length)
        const [row] = rows.splice(index, 1)
        if (op === 'r') check(edit.length === 2)
        else {
          check(op === 'm' && edit.length === 3 && Number.isInteger(value) && value >= 0 && value <= rows.length)
          rows.splice(value, 0, row)
        }
      }
    }
  }
  check(Array.isArray(rows) && rows.length <= 50)
  const ids = new Set()
  for (const row of rows) {
    check(Array.isArray(row) && row.length === 3 && row.every(cell => typeof cell === 'string'))
    check(row[0] !== '' && !ids.has(row[0]))
    ids.add(row[0])
  }
  return { rev, rows }
}
