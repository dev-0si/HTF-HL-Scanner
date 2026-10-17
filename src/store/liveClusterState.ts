export interface LiveCluster {
  cluster_id: string;
  [key: string]: unknown;
}

export type LiveClusterMessage = {
  type: 'CLUSTER_CREATED' | 'CLUSTER_UPDATED' | 'CLUSTER_REMOVED';
  payload: LiveCluster | { cluster_id: string };
};

export function normalizeLiveClusters(value: unknown): LiveCluster[] {
  if (!Array.isArray(value)) return [];
  return value.filter(
    (cluster): cluster is LiveCluster =>
      typeof cluster === 'object' &&
      cluster !== null &&
      typeof (cluster as LiveCluster).cluster_id === 'string'
  );
}

export function reduceLiveClusters(
  clusters: LiveCluster[],
  message: LiveClusterMessage
): LiveCluster[] {
  const clusterId = message.payload.cluster_id;
  if (message.type === 'CLUSTER_REMOVED') {
    return clusters.filter((cluster) => cluster.cluster_id !== clusterId);
  }

  const next = message.payload as LiveCluster;
  const index = clusters.findIndex((cluster) => cluster.cluster_id === clusterId);
  if (index < 0) return [...clusters, next];
  return clusters.map((cluster, clusterIndex) => (clusterIndex === index ? next : cluster));
}
