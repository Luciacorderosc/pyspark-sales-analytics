from pyspark.sql import SparkSession
from pyspark.sql.functions import when, col, sum

spark = SparkSession.builder \
    .appName("AnalisisVentasRetail") \
    .getOrCreate()

df_clientes = spark.read.csv("data/clientes.csv", header=True, inferSchema=True)
df_pedidos = spark.read.csv("data/pedidos.csv", header=True, inferSchema=True)
df_productos = spark.read.csv("data/productos.csv", header=True, inferSchema=True)

df_clientes = df_clientes.withColumn(
    "categoria_edad",
    when(col("edad") < 18, "Menor")
    .when(col("edad") < 25, "Joven")
    .when(col("edad") < 60, "Adulto")
    .otherwise("Senior")
)

df_pedidos_productos = df_pedidos.join(
    df_productos,
    on="id_producto",
    how="inner"
)

df_pedidos_productos = df_pedidos_productos.withColumn(
    "importe_total",
    col("cantidad") * col("precio")
)

df_final = df_pedidos_productos.join(
    df_clientes,
    on="id_cliente",
    how="inner"
)

print("DATOS FINALES")
df_final.show()

print("VENTAS POR CLIENTE")
ventas_cliente = df_final.groupBy("nombre").sum("importe_total")
ventas_cliente.orderBy("sum(importe_total)", ascending=False).show()

print("VENTAS POR CIUDAD")
ventas_ciudad = df_final.groupBy("ciudad").sum("importe_total")
ventas_ciudad.show()

print("VENTAS POR CATEGORIA DE PRODUCTO")
ventas_categoria = df_final.groupBy("categoria").sum("importe_total")
ventas_categoria.show()

print("SEGMENTACION DE CLIENTES")
segmentacion_clientes = ventas_cliente.withColumn(
    "segmento",
    when(col("sum(importe_total)") < 100, "Bajo valor")
    .when(col("sum(importe_total)") < 200, "Medio valor")
    .otherwise("Alto valor")
)

segmentacion_clientes.show()

ventas_ciudad.write.mode("overwrite").option("header", True).csv("output/ventas_ciudad")
ventas_categoria.write.mode("overwrite").option("header", True).csv("output/ventas_categoria")
segmentacion_clientes.write.mode("overwrite").option("header", True).csv("output/segmentacion_clientes")

spark.stop()