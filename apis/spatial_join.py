import osmnx as ox
import random

G = ox.graph_from_place(
    "New York City, New York, USA",
    network_type = "drive"
)

nodes = list(G.nodes())

sample_nodes = random.sample(nodes, 100)

coords = [
    (
        G.nodes[nodes]["y"],
        G.nodes[nodes]["x"]
    )
    
    for node in sample_nodes
]