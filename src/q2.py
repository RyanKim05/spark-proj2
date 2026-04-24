from pyspark import SparkContext

sc = SparkContext("local", "HetioNet_Q2")
sc.setLogLevel("ERROR")

edges_raw = sc.textFile("data/edges.tsv")
edges = edges_raw.map(lambda line: line.split("\t"))

header = edges.first()
edges = edges.filter(lambda row: row != header)

disease_drug_pairs = edges \
    .filter(lambda row: row[1] == "CtD") \
    .map(lambda row: (row[2], 1))

# Count drugs per disease
drugs_per_disease = disease_drug_pairs.reduceByKey(lambda a, b: a + b)

# Flip: (drug_count, 1) then count how many diseases share that count
diseases_per_drug_count = drugs_per_disease \
    .map(lambda row: (row[1], 1)) \
    .reduceByKey(lambda a, b: a + b)

top5_q2 = diseases_per_drug_count \
    .sortBy(lambda row: row[1], ascending=False) \
    .take(5)

print("\n=== Q2: Top 5 ===")
print(f"{'# Drugs':<15} {'# Diseases'}")
for drug_count, num_diseases in top5_q2:
    print(f"{drug_count:<15} {num_diseases}")