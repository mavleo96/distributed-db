import pandas as pd
import numpy as np
import argparse

gen_client_list = lambda cid, arpc: [cid * arpc + i + 1 for i in range(arpc)]

def select_with_skew(items, skew=0.0):
    """
    Select an item from a list with optional skew.
    skew=0.0: uniform distribution
    skew>0: Zipfian-like distribution (lower indices more likely)
    """
    if skew == 0.0:
        return np.random.choice(items)
    else:
        # Create Zipfian-like weights: weight[i] = 1 / (i+1)^skew
        weights = np.array([1.0 / ((i + 1) ** skew) for i in range(len(items))])
        weights = weights / weights.sum()  # Normalize
        return np.random.choice(items, p=weights)

def random_intra_cluster_transaction(n_clusters, account_range_per_cluster, skew=0.0):
    cluster_idx = np.random.randint(n_clusters)
    client_list = gen_client_list(cluster_idx, account_range_per_cluster)
    
    if len(client_list) < 2:
        clients = [client_list[0], client_list[0]]
    else:
        # Select two different clients with skew
        client1 = select_with_skew(client_list, skew)
        remaining_clients = [c for c in client_list if c != client1]
        client2 = select_with_skew(remaining_clients, skew) if remaining_clients else client1
        clients = [client1, client2]
    
    amount = np.random.randint(1, 10)
    return f"({clients[0]}, {clients[1]}, {amount})"

def random_cross_cluster_transaction(n_clusters, account_range_per_cluster, skew=0.0):
    cluster_ids = np.random.choice(range(n_clusters), size=2, replace=False)

    client_list1 = gen_client_list(cluster_ids[0], account_range_per_cluster)
    client_list2 = gen_client_list(cluster_ids[1], account_range_per_cluster)
    
    client1 = select_with_skew(client_list1, skew)
    client2 = select_with_skew(client_list2, skew)
    amount = np.random.randint(1, 10)

    return f"({client1}, {client2}, {amount})"

def random_read_transaction(n_clusters, account_range_per_cluster, skew=0.0):
    cluster_idx = np.random.randint(n_clusters)
    client_list = gen_client_list(cluster_idx, account_range_per_cluster)
    client = select_with_skew(client_list, skew)
    return f"({client})"

def random_transaction(n_clusters, account_range_per_cluster, read_ratio, intra_cluster_ratio, skew=0.0):
    p = np.random.rand()
    if p < read_ratio:
        return random_read_transaction(n_clusters, account_range_per_cluster, skew)
    elif p < read_ratio + intra_cluster_ratio:
        return random_intra_cluster_transaction(n_clusters, account_range_per_cluster, skew)
    else:
        return random_cross_cluster_transaction(n_clusters, account_range_per_cluster, skew)

def create_testset(id, n, n_nodes, n_clusters, account_range_per_cluster, read_ratio, intra_cluster_ratio, skew=0.0):
    node_list = [f"n{i}" for i in range(1, n_nodes+1)]

    info_dict = {
        "Set Number" : [str(id)] + [""] * (n-1),
        "Transactions" : [random_transaction(n_clusters, account_range_per_cluster, read_ratio, intra_cluster_ratio, skew) for _ in range(n)],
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
    parser.add_argument("--skew", type=float, default=0.0, help="Skew parameter for account selection (0.0=uniform, >0=Zipfian-like, higher=more skewed)")
    parser.add_argument("--file_name", type=str, default="synth_1k.csv")
    args = parser.parse_args()

    create_testset(1, args.n, args.n_nodes, args.n_clusters, args.account_range_per_cluster, args.read_ratio, args.intra_cluster_ratio, args.skew).to_csv(f"testdata/{args.file_name}", index=False)

if __name__ == "__main__":
    main()