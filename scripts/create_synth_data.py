import pandas as pd
import numpy as np

num_clusters = 3
account_range_per_cluster = 3000

node_list = [f"n{i}" for i in range(1, 10)]
client_list = [i for i in range(1, num_clusters * account_range_per_cluster + 1)]


gen_client_list = lambda cluster_idx: [cluster_idx * account_range_per_cluster + i + 1 for i in range(account_range_per_cluster)]

def random_intra_cluster_transaction():
    cluster_idx = np.random.randint(num_clusters)
    client_list = gen_client_list(cluster_idx)
    
    clients = np.random.choice(client_list, size=2, replace=False)
    amount = np.random.randint(1, 10)
    return f"({clients[0]}, {clients[1]}, {amount})"


def random_cross_cluster_transaction():
    cluster_ids = np.random.choice(num_clusters, size=2, replace=False)

    client1 = np.random.choice(gen_client_list(cluster_ids[0]))
    client2 = np.random.choice(gen_client_list(cluster_ids[1]))
    amount = np.random.randint(1, 10)

    return f"({client1}, {client2}, {amount})"

def random_read_transaction():
    cluster_idx = np.random.randint(num_clusters)
    client = np.random.choice(gen_client_list(cluster_idx))
    return f"({client})"

def random_transaction(read_ratio, intra_cluster_ratio):
    p = np.random.rand()
    if p < read_ratio:
        return random_read_transaction()
    elif p < read_ratio + intra_cluster_ratio:
        return random_intra_cluster_transaction()
    else:
        return random_cross_cluster_transaction()

def create_testset(id, n, read_ratio, intra_cluster_ratio):
    info_dict = {
        "Set Number" : [str(id)] + [""] * (n-1),
        "Transactions" : [random_transaction(read_ratio, intra_cluster_ratio) for _ in range(n)],
        "Live Nodes" : ["[" + ", ".join(node_list) + "]"] +[""] * (n-1),
    }
    return pd.DataFrame(info_dict)
    
def main():
    read_ratio = 0
    intra_cluster_ratio = 1
    # create_testset(1, 50000).to_csv("testdata/synth_big.csv", index=False)
    # create_testset(1, 10000).to_csv("testdata/synth.csv", index=False)
    create_testset(1, 1000, read_ratio, intra_cluster_ratio).to_csv("testdata/synth_small.csv", index=False)

if __name__ == "__main__":
    main()