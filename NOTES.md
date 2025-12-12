1. If the client does not receive a reply and its timer expires, it retries by sending the transaction to another node or all nodes within the cluster.

2. In this setup, the cluster that maintains the sender’s record serves as the coordinator for the 2PC protocol.


Locking strategy for read-only transactions?
- acquire lock if linearizable reads are needed;
- no lock -> non-linearizable reads;


conda activate cse538
python scripts/create_synth_data.py \
    --n 5000 \
    --n_nodes 9 \
    --n_clusters 3 \
    --account_range_per_cluster 3000 \
    --read_ratio 0 \
    --intra_cluster_ratio 1 \
    --file_name synthw_5k.csv
