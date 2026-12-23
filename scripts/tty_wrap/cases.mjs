// RP-9K. Literal physical rows, NOT computed by feeding the input to an emulator.
// ASCII rows are shorthand for arrays. null is the second column of a wide cell;
// an omitted column is a blank. x == cols denotes delayed wrap, not x == cols-1.
export const initial = { rows: 3, cols: 8 };
const rejoin = { reconnect: true };
const accent = 'e\u0301';
const retained = ['A', '界', null, 'b', accent];

export const cases = {
  'ascii-pending': [
    { write: '1234567', cursor: [7, 0], lines: ['1234567'] },
    { write: '8', cursor: [8, 0], lines: ['12345678'] },
    rejoin,
    { write: 'X', cursor: [1, 1], lines: ['12345678', 'X'], wrapped: [1] },
  ],
  'wide-fit': [
    { write: 'abcd12', cursor: [6, 0], lines: ['abcd12'] },
    { write: 'Ａ', cursor: [8, 0], lines: [[...'abcd12', 'Ａ', null]] },
    rejoin,
    { write: 'Z', cursor: [1, 1], lines: [[...'abcd12', 'Ａ', null], 'Z'], wrapped: [1] },
  ],
  'wide-gap': [
    { write: 'ABCDEFG', cursor: [7, 0], lines: ['ABCDEFG'] },
    { write: '文', cursor: [2, 1], lines: ['ABCDEFG', ['文', null]], wrapped: [1] },
    rejoin,
    { write: 'e', cursor: [3, 1], lines: ['ABCDEFG', ['文', null, 'e']], wrapped: [1] },
    { write: '\u0301', cursor: [3, 1], lines: ['ABCDEFG', ['文', null, accent]], wrapped: [1] },
  ],
  'combining-pending': [
    { write: '7654321e', cursor: [8, 0], lines: ['7654321e'] },
    { write: '\u0301', cursor: [8, 0], lines: [[...'7654321', accent]] },
    rejoin,
    { write: '界', cursor: [2, 1], lines: [[...'7654321', accent], ['界', null]], wrapped: [1] },
  ],
  'shrink-grow': [
    { write: 'A界be\u0301文Z', cursor: [8, 0], lines: [[...retained, '文', null, 'Z']] },
    // Shrinking through 文 clears the partial glyph, clamps the cursor and retains 界 + é.
    { resize: 6, cursor: [5, 0], lines: [retained] },
    rejoin,
    { write: 'Q', cursor: [6, 0], lines: [[...retained, 'Q']] },
    { resize: 8, cursor: [6, 0], lines: [[...retained, 'Q']] },
    rejoin,
    { write: '文', cursor: [8, 0], lines: [[...retained, 'Q', '文', null]] },
    rejoin,
    { write: '!', cursor: [1, 1], lines: [[...retained, 'Q', '文', null], '!'], wrapped: [1] },
  ],
};

export function expected({ lines, wrapped = [], cursor }, cols) {
  const cells = [], text = [];
  for (let y = 0; y < initial.rows; y++) {
    const row = Array.from(lines[y] ?? '');
    if (row.length > cols) throw new Error('invalid fixture');
    text.push(row.join(''));
    cells.push(Array.from({ length: cols }, (_, x) => ({
      chars: row[x] ?? '', width: row[x] === null ? 0 : row[x + 1] === null ? 2 : 1,
    })));
  }
  return {
    capture: { totalLines: initial.rows, lines: text },
    screen: { rows: initial.rows, cols, baseY: 0, cursor, wrapped, cells },
  };
}

export function screenOf(terminal) {
  const { rows, cols } = terminal;
  const { active } = terminal.buffer;
  const wrapped = [], cells = [];
  for (let y = 0; y < rows; y++) {
    const line = active.getLine(active.baseY + y);
    if (line.isWrapped) wrapped.push(y);
    cells.push(Array.from({ length: cols }, (_, x) => {
      const cell = line.getCell(x);
      const chars = cell.getChars();
      return { chars: chars === ' ' ? '' : chars, width: cell.getWidth() };
    }));
  }
  return { rows, cols, baseY: active.baseY, cursor: [active.cursorX, active.cursorY], wrapped, cells };
}

export function firstDifference(field, expected, actual) {
  if (expected === actual) return null;
  if (expected && actual && typeof expected === 'object' && typeof actual === 'object') {
    if (Array.isArray(expected) && Array.isArray(actual) && expected.length !== actual.length)
      return { field: `${field}.length`, expected: expected.length, actual: actual.length };
    for (const key of Object.keys(expected)) {
      const path = Array.isArray(expected) ? `${field}[${key}]` : `${field}.${key}`;
      const diff = firstDifference(path, expected[key], actual[key]);
      if (diff) return diff;
    }
    return null;
  }
  return { field, expected, actual: actual ?? null };
}
