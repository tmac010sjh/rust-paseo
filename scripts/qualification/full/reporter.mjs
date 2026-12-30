// Node emits test:pass even when a skip/todo directive has an empty reason.
const directive = value => value === true || typeof value === 'string';

function unsupported(line) {
  const text = line.trim();
  if (/^(?:unsupported|not\s+supported)(?:$|[\s:])/i.test(text)) return true;
  if (!text.startsWith('{')) return false;
  try {
    const data = JSON.parse(text);
    return Boolean(data.unsupported) ||
      [data.status, data.verdict].some(value => /^unsupported$/i.test(value));
  } catch {
    return false;
  }
}

// Never expose child diagnostics. Output chunks have a file but no test ID.
export default async function* report(source) {
  const pending = {'test:stdout': '', 'test:stderr': ''};
  const seen = {passed: 0, skipped: 0, failed: 0};
  let unsupportedOutput = false;
  for await (const {type, data} of source) {
    if (Object.hasOwn(pending, type) && !unsupportedOutput) {
      const lines = (pending[type] + data.message).split('\n');
      pending[type] = lines.pop();
      unsupportedOutput = lines.some(unsupported);
    } else if (type === 'test:diagnostic') {
      // Each diagnostic is a complete message, independent of both streams.
      unsupportedOutput ||= data.message.split(/[\r\n]/).some(unsupported);
    } else if (type === 'test:pass' || type === 'test:fail') {
      const state = directive(data.skip) || directive(data.todo) ? 'skipped' :
        type === 'test:pass' ? 'passed' : 'failed';
      seen[state]++;
      yield JSON.stringify([data.name, state]) + '\n';
    } else if (type === 'test:summary' && !data.file) {
      const {tests, passed, skipped, todo, failed, cancelled} = data.counts;
      const consistent = seen.passed === passed && seen.skipped === skipped + todo &&
        seen.failed === failed + cancelled && tests === seen.passed + seen.skipped + seen.failed;
      unsupportedOutput ||= Object.values(pending).some(unsupported);
      yield JSON.stringify({count: tests, consistent, unsupportedOutput}) + '\n';
    }
  }
}
