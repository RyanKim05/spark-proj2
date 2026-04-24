from pyspark import SparkContext

sc = SparkContext("local", "HetioNet_Q3")
sc.setLogLevel("ERROR")

edges_raw = sc.textFile("data/edges.tsv")
edges = edges_raw.map(lambda line: line.split("\t"))
header_e = edges.first()
edges = edges.filter(lambda row: row != header_e)

nodes_raw = sc.textFile("data/nodes.tsv")
nodes = nodes_raw.map(lambda line: line.split("\t"))
header_n = nodes.first()
nodes = nodes.filter(lambda row: row != header_n)

# Rerun Q1 to get gene counts per drug
drug_edges = edges.filter(lambda row: row[0].startswith("Compound"))

def classify_edge(row):
    drug, metaedge = row[0], row[1]
    if metaedge in ("CbG", "CuG", "CdG"):
        return (drug, (1, 0))
    elif metaedge == "CtD":
        return (drug, (0, 1))
    else:
        return (drug, (0, 0))

def add_counts(a, b):
    return (a[0] + b[0], a[1] + b[1])

q1_results = drug_edges.map(classify_edge).reduceByKey(add_counts)

compound_names = nodes \
    .filter(lambda row: row[2] == "Compound") \
    .map(lambda row: (row[0], row[1]))
# ("Compound::DB0", "Aspirin")

joined = q1_results.join(compound_names)
# ("Compound::DB0", ((gene_count, disease_count), "Aspirin"))

named = joined.map(lambda row: (row[1][1], row[1][0][0]))
# ("Aspirin", gene_count)

top5_q3 = named.sortBy(lambda row: row[1], ascending=False).take(5)

print("\n=== Q3: Top 5 drug names by number of genes ===")
print(f"{'Drug Name':<30} {'# Genes'}")
for name, genes in top5_q3:
    print(f"{name:<30} {genes}")

