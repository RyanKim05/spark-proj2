from pyspark import SparkContext

"""
Your Task: Q1 Step 1
Write a script that:

Initializes SparkContext
Reads edges.tsv into an RDD
Splits each line by tab
Removes the header row
Filters to only rows where the source starts with "Compound"
Prints the first 5 results with .take(5)
"""

sc = SparkContext("local", "HetioNet_Q1")
sc.setLogLevel("ERROR")

edges_file = sc.textFile("data/edges.tsv")
edges = edges_file.map(lambda line: line.split("\t"))

header = edges.first()
edges = edges.filter(lambda row: row!=header)

drugs = edges.filter(lambda row: row[0].startswith("Compound"))

def classify_edge(row):
    drug = row[0]
    metaedge = row[1]

    if metaedge in ("CbG", "CuG", "CdG"):
        return (drug, (1, 0)) # gene edge found
    elif metaedge=="CtD":
        return (drug, (0, 1)) # disease edge found
    else:
        return (drug, (0, 0))

classified = drugs.map(classify_edge)

def add_counts(a, b):
    return (a[0]+b[0], a[1]+b[1])

results = classified.reduceByKey(add_counts)

top5 = results.sortBy(lambda row: row[1][0], ascending=False).take(5)

print("\n=== Q1 Results: Top 5 drugs by number of genes ===")
print("drug, #genes, #diseases")
for drug, (genes, diseases) in top5:
    print(f"{drug:<30} {genes:<10} {diseases}")