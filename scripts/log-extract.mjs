import { open, stat } from 'node:fs/promises';

const durationMs = 60_000;
const pollMs = 200;
const paths = ['server.out', 'server.err'];
const diagnosticPattern = /server_ws_client_(?:added|removed)|server_broadcast|event_flush|active_event_reference_counts|price_update_reasons|fixed_symbol_prices/;
const states = new Map();
const captured = [];
const startedAt = Date.now();
const endsAt = startedAt + durationMs;

async function initialize(path) {
  try {
    const currentStat = await stat(path);
    const handle = await open(path, 'r');
    const contents = await handle.readFile({ encoding: 'utf8' });
    await handle.close();
    states.set(path, {
      offset: currentStat.size,
      lineNumber: contents.split('\n').length,
      pending: '',
      decoder: new TextDecoder('utf-8'),
    });
  } catch {
    states.set(path, {
      offset: 0,
      lineNumber: 1,
      pending: '',
      decoder: new TextDecoder('utf-8'),
    });
  }
}

async function pollFile(path) {
  const state = states.get(path);
  let fileStat;
  try {
    fileStat = await stat(path);
  } catch {
    return;
  }
  if (fileStat.size < state.offset) {
    state.offset = 0;
    state.lineNumber = 1;
    state.pending = '';
    state.decoder = new TextDecoder('utf-8');
  }
  if (fileStat.size === state.offset) return;

  const handle = await open(path, 'r');
  try {
    const remaining = fileStat.size - state.offset;
    const buffer = Buffer.alloc(remaining);
    const { bytesRead } = await handle.read(buffer, 0, remaining, state.offset);
    state.offset += bytesRead;
    state.pending += state.decoder.decode(buffer.subarray(0, bytesRead), { stream: true });
  } finally {
    await handle.close();
  }

  const lines = state.pending.split('\n');
  state.pending = lines.pop() ?? '';
  for (const rawLine of lines) {
    const line = rawLine.replace(/\r$/, '');
    if (diagnosticPattern.test(line)) {
      captured.push(`${path}:${state.lineNumber}:${line}`);
    }
    state.lineNumber += 1;
  }
}

for (const path of paths) await initialize(path);
console.log(`[log-extract] observing appended logs from ${new Date(startedAt).toISOString()} for 60s; existing file contents are excluded because diagnostic lines have no timestamps`);

while (Date.now() < endsAt) {
  await Promise.all(paths.map(pollFile));
  await new Promise((resolve) => setTimeout(resolve, pollMs));
}
await Promise.all(paths.map(pollFile));

console.log(`[log-extract] captured=${captured.length} window_end=${new Date().toISOString()}`);
if (captured.length === 0) {
  console.log('[log-extract] UNVERIFIED: no matching diagnostic lines appended during the 60s observation window');
} else {
  for (const line of captured) console.log(line);
}

