from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, trim

spark = SparkSession.builder \
    .appName("Analyse_FHV_NYC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Lecture depuis HDFS
df = spark.read \
    .option("header", True) \
    .option("inferSchema", False) \
    .option("quote", '"') \
    .option("escape", '"') \
    .csv("hdfs://192.168.0.212:8020/data/input/fhv.csv")

print("===== APERÇU DU DATASET =====")
df.printSchema()
df.show(5, truncate=True)

# Nettoyage des colonnes analysées
df = df.withColumn("Active", trim(col("Active"))) \
       .withColumn("License Type", trim(col("License Type"))) \
       .withColumn("Base Type", trim(col("Base Type"))) \
       .withColumn("Vehicle Year", trim(col("Vehicle Year"))) \
       .withColumn("Wheelchair Accessible", trim(col("Wheelchair Accessible")))

# 1. Statut
statut = df.groupBy("Active").agg(count("*").alias("nombre"))

# 2. Licences
licences = df.groupBy("License Type").agg(count("*").alias("nombre"))

# 3. Bases
bases = df.groupBy("Base Type").agg(count("*").alias("nombre"))

# 4. Années
annees = df.filter(
    col("Vehicle Year").isNotNull() &
    (col("Vehicle Year") != "")
).groupBy("Vehicle Year").agg(count("*").alias("nombre"))

# 5. Accessibilité
accessibilite = df.groupBy("Wheelchair Accessible") \
    .agg(count("*").alias("nombre"))

# Affichage des résultats
print("===== STATUT =====")
statut.show()

print("===== TYPES DE LICENCE =====")
licences.orderBy(col("nombre").desc()).show()

print("===== TYPES DE BASE =====")
bases.orderBy(col("nombre").desc()).show()

print("===== ANNEES DE VEHICULE =====")
annees.orderBy(col("Vehicle Year").desc()).show(30)

print("===== ACCESSIBILITE =====")
accessibilite.show()

# Enregistrement dans HDFS
statut.write.mode("overwrite").option("header", True) \
    .csv("hdfs://192.168.0.212:8020/data/output/fhv/statut")

licences.write.mode("overwrite").option("header", True) \
    .csv("hdfs://192.168.0.212:8020/data/output/fhv/licences")

bases.write.mode("overwrite").option("header", True) \
    .csv("hdfs://192.168.0.212:8020/data/output/fhv/bases")

annees.write.mode("overwrite").option("header", True) \
    .csv("hdfs://192.168.0.212:8020/data/output/fhv/annees")

accessibilite.write.mode("overwrite").option("header", True) \
    .csv("hdfs://192.168.0.212:8020/data/output/fhv/accessibilite")

print("===== ANALYSE TERMINEE =====")

spark.stop()
