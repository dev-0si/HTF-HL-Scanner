export function formatEventAge(timestamp?: string | null, nowMs = Date.now()): string {
  if (!timestamp) return '—';
  const elapsedMs = Math.max(0, nowMs - new Date(timestamp).getTime());
  const seconds = Math.floor(elapsedMs / 1000);
  if (seconds < 60) return `${Math.max(1, seconds)}s ago`;
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) return `${minutes}min ago`;
  const hours = Math.floor(minutes / 60);
  if (hours < 24) return `${hours}h ago`;
  const days = Math.floor(hours / 24);
  if (days < 14) return `${days}d ago`;
  return `${Math.floor(days / 7)}wks ago`;
}

export function getScannerAgeAnchorMs(
  timeframe: string,
  detectedAt?: string | null,
  nowMs = Date.now(),
): number | null {
  if (!detectedAt) return null;
  const timestamp = new Date(detectedAt).getTime();
  return Number.isFinite(timestamp) ? timestamp : null;
}

export function formatScannerEventAge(
  timeframe: string,
  detectedAt?: string | null,
  nowMs = Date.now(),
): string {
  const anchorMs = getScannerAgeAnchorMs(timeframe, detectedAt, nowMs);
  return anchorMs === null ? '—' : formatEventAge(new Date(anchorMs).toISOString(), nowMs);
}
