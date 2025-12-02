import pandas as pd
import numpy as np
import argparse

gen_client_list = lambda cid, arpc: [cid * arpc + i + 1 for i in range(arpc)]

def random_intra_cluster_transaction(n_clusters, account_range_per_cluster):
    cluster_idx = np.random.randint(n_clusters)
    client_list = gen_client_list(cluster_idx, account_range_per_cluster)
    
    clients = np.random.choice(client_list, size=2, replace=False)
    amount = np.random.randint(1, 10)
    return f"({clients[0]}, {clients[1]}, {amount})"

def random_cross_cluster_transaction(n_clusters, account_range_per_cluster):
    cluster_ids = np.random.choice(range(n_clusters), size=2, replace=False)

    client1 = np.random.choice(gen_client_list(cluster_ids[0], account_range_per_cluster))
    client2 = np.random.choice(gen_client_list(cluster_ids[1], account_range_per_cluster))
    amount = np.random.randint(1, 10)

    return f"({client1}, {client2}, {amount})"

def random_read_transaction(n_clusters, account_range_per_cluster):
    cluster_idx = np.random.randint(n_clusters)
    client = np.random.choice(gen_client_list(cluster_idx, account_range_per_cluster))
    return f"({client})"

def random_transaction(n_clusters, account_range_per_cluster, read_ratio, intra_cluster_ratio):
    p = np.random.rand()
    if p < read_ratio:
        return random_read_transaction(n_clusters, account_range_per_cluster)
    elif p < read_ratio + intra_cluster_ratio:
        return random_intra_cluster_transaction(n_clusters, account_range_per_cluster)
    else:
        return random_cross_cluster_transaction(n_clusters, account_range_per_cluster)

def create_testset(id, n, n_nodes, n_clusters, account_range_per_cluster, read_ratio, intra_cluster_ratio):
    node_list = [f"n{i}" for i in range(1, n_nodes+1)]

    info_dict = {
        "Set Number" : [str(id)] + [""] * (n-1),
        "Transactions" : [random_transaction(n_clusters, account_range_per_cluster, read_ratio, intra_cluster_ratio) for _ in range(n)],
        "Live Nodes" : ["[" + ", ".join(node_list) + "]"] +[""] * (n-1),
    }
    return pd.DataFrame(info_dict)

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--n", type=int, default=1000)
    parser.add_argument("--n_nodes", type=int, default=9)
    parser.add_argument("--n_clusters", type=int, default=3)
    parser.add_argument("--account_range_per_cluster", type=int, default=3000)
    parser.add_argument("--read_ratio", type=float, default=0.2)
    parser.add_argument("--intra_cluster_ratio", type=float, default=0.8)
    parser.add_argument("--file_name", type=str, default="synth_1k.csv")
    args = parser.parse_args()

    create_testset(1, args.n, args.n_nodes, args.n_clusters, args.account_range_per_cluster, args.read_ratio, args.intra_cluster_ratio).to_csv(f"testdata/{args.file_name}", index=False)

if __name__ == "__main__":
    main()