import type { Select } from '../sql.js';

export type Group = Select['from'][number];

export function leftGroup(group: Group): Group {
  // Parentheses around the accumulated left side preserve all of its qualifiers.
  while (group.relation.k === 'nested' && !group.relation.alias) {
    const earlier = group.relation.table;
    group = { relation: earlier.relation, joins: [...earlier.joins, ...group.joins] };
  }
  return group;
}
