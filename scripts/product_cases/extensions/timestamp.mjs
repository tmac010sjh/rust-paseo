// Rust writes UTC RFC3339 with variable subsecond precision, JS writes milliseconds.
// Never rewrite a request, an unrelated field, or a value differing from the wire.
export function providerTime(observation) {
  const {trace, result} = observation;
  const raw = trace.filter(t => t.side === 'raw');
  if (raw.length !== 1) return;
  const stamp = raw[0].data.payload?.fetchedAt;
  if (typeof stamp !== 'string') return;
  const match = /^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.\d{1,9})?Z$/.exec(stamp);
  if (!match || !Number.isFinite(Date.parse(stamp)) ||
      new Date(stamp).toISOString().slice(0,19) !== match[1]) return;
  for (const frame of trace) {
    if (['raw','sdk'].includes(frame.side) && frame.data.payload?.fetchedAt === stamp) {
      frame.data = {...frame.data, payload:{...frame.data.payload, fetchedAt:'$time'}};
    }
  }
  if (result?.fetchedAt === stamp) observation.result = {...result, fetchedAt:'$time'};
}
