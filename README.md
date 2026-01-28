
## PEKKO CLUSTER DEMO

### DEMO singleton Cluster 
    1. go to the project **typed-simple-singleton-cluster**
    2. Management endpoint if running in http://localhost:9553


### Things to keep in mind for singleton cluster
    1. To join the same cluster, the cluster name has to be same for all nodes.
    2. For Nodes with same role name, only one node will be elected as leader and will do the task.
    3. The first node in the the seed-node list will establish the cluster when the cluster is starting.
    3. It is recommended to have different services join the same cluster.

### Issues having different services join the same cluster
    1. In official guide it is generally not recommended to mix different services in a cluster. 
    2. A SBR partition could bring down unrelated service.
    3. Singleton competes for gossip/heartbeats and in general one service behavior will impact the other service (i.e. GCPause, high CPU spinning, N/W intensive etc).
    4. Trivial note, cluster config/version cannot be upgraded independently.

