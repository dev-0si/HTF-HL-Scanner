import { reduceLiveClusters } from './src/store/liveClusterState.ts';

function check(condition: boolean, message: string): void {
  if (!condition) throw new Error(message);
  console.log(`PASS ${message}`);
}

const first = { cluster_id: 'cluster-1', member_count: 2 };
const updated = { cluster_id: 'cluster-1', member_count: 3 };
const second = { cluster_id: 'cluster-2', member_count: 2 };

let clusters = reduceLiveClusters([], { type: 'CLUSTER_CREATED', payload: first });
check(clusters.length === 1 && clusters[0] === first, 'create inserts a cluster');

clusters = reduceLiveClusters(clusters, { type: 'CLUSTER_UPDATED', payload: updated });
check(clusters.length === 1 && clusters[0] === updated, 'update replaces by id');

clusters = reduceLiveClusters([...clusters, second], {
  type: 'CLUSTER_REMOVED',
  payload: { cluster_id: 'cluster-1' },
});
check(clusters.length === 1 && clusters[0].cluster_id === 'cluster-2', 'remove filters by id');

clusters = reduceLiveClusters(clusters, {
  type: 'CLUSTER_REMOVED',
  payload: { cluster_id: 'cluster-2' },
});
check(clusters.length === 0, 'remove supports empty state');
