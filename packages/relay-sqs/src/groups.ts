/**
 * Run `work` for each item: items sharing a group run one after another in
 * arrival order and a failure stops the rest of its group; groups run in
 * parallel. That is FIFO semantics: a later message of a group must not be
 * applied before an earlier one has been.
 */
export async function inGroups<T>(
  items: readonly T[],
  groupOf: (item: T) => string | undefined,
  work: (item: T) => Promise<boolean>,
  onSkipped: (item: T) => void,
): Promise<void> {
  const groups = new Map<string, T[]>();
  const loose: T[] = [];
  for (const item of items) {
    const group = groupOf(item);
    if (group === undefined) loose.push(item);
    else groups.set(group, [...(groups.get(group) ?? []), item]);
  }
  await Promise.all([
    ...loose.map((item) => work(item)),
    ...[...groups.values()].map(async (members) => {
      for (let i = 0; i < members.length; i++) {
        if (!(await work(members[i]!))) {
          for (const rest of members.slice(i + 1)) onSkipped(rest);
          return;
        }
      }
    }),
  ]);
}
