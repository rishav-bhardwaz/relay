const UNITS: Record<string, number> = {
  s: 1_000,
  m: 60_000,
  h: 3_600_000,
  d: 86_400_000,
  w: 604_800_000,
};

/** "90s", "30m", "12h", "7d", "2w" -> milliseconds. */
export function parseDuration(text: string): number {
  const match = /^(\d+)([smhdw])$/.exec(text.trim());
  if (!match) throw new Error(`'${text}' is not a duration like 30m, 12h or 7d`);
  return Number(match[1]) * UNITS[match[2]!]!;
}
