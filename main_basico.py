from pyspark.sql import SparkSession
from pyspark.sql.functions import when
from pyspark.sql.functions import col
from pyspark.sql.functions import sum

spark = SparkSession.builder \
    .appName("AnalisisClientes") \
    .getOrCreate()

# Leer clientes
df_clientes = spark.read.csv(
    "data/clientes.csv",
    header=True,
    inferSchema=True
)

# Leer ventas
df_ventas = spark.read.csv(
    "data/ventas.csv",
    header=True,
    inferSchema=True
)

# Categoría de edad
df_clientes = df_clientes.withColumn(
    "categoria",
    when(df_clientes.edad < 18, "Menor")
    .when(df_clientes.edad < 25, "Joven")
    .when(df_clientes.edad < 60, "Adulto")
    .otherwise("Senior")
)

print("CLIENTES")
df_clientes.show()

print("CLIENTES POR CATEGORIA")
df_clientes.groupBy("categoria").count().show()

df_join = df_clientes.join(
    df_ventas,
    on="id",
    how="inner"
)

print("JOIN CLIENTES Y VENTAS")
df_join.show()

print("VENTAS POR CLIENTE")
df_join.groupBy("nombre").sum("importe").show()

print("VENTAS POR CIUDAD")
df_join.groupBy("ciudad").sum("importe").show()

#cliente con mayor importe total

ventas_cliente = df_join.groupBy("nombre").sum("importe")

ventas_cliente.orderBy("sum(importe)", ascending=False).show()

#Clientes mayores de edad

df_clientes.filter(df_clientes.edad >= 18).show()

#Clientes de una ciudad específica (ejemplo: "Madrid")

df_clientes.filter(df_clientes.ciudad == "Madrid").show()

#Columna de IVA



df_join = df_join.withColumn(
    "importe_con_iva",
    col("importe") * 1.21
)

df_join.show()

#Ventas totales



df_ventas.select(sum("importe")).show()



ventas_ciudad = df_join.groupBy("ciudad").sum("importe")

ventas_ciudad.write.mode("overwrite").option("header", True).csv("output/ventas_ciudad")


spark.stop()