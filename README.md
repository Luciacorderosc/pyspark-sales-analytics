# PySpark Sales Analytics

Proyecto desarrollado con PySpark para el análisis de datos de clientes, productos y ventas a partir de múltiples fuentes CSV.

## Descripción

Este proyecto implementa un flujo ETL básico utilizando PySpark y DataFrames para procesar información comercial. Se realizan transformaciones de datos, uniones entre datasets, agregaciones y segmentación de clientes para obtener métricas de negocio relevantes.

## Tecnologías utilizadas

* Python 3
* PySpark
* Apache Spark DataFrames
* CSV
* Git & GitHub

## Estructura del proyecto


spark-clientes/
├── data/
│   ├── clientes.csv
│   ├── ventas.csv
│   ├── pedidos.csv
│   └── productos.csv
├── output/
├── main.py
├── main_basico.py
├── requirements.txt
└── README.md


## Funcionalidades

### main_basico.py

Versión inicial del proyecto utilizada para asentar los conceptos fundamentales de PySpark:

* Lectura de archivos CSV.
* Transformación de datos mediante DataFrames.
* Clasificación de clientes por rango de edad.
* Operaciones de agrupación (`groupBy`).
* Joins entre datasets.
* Exportación de resultados.

### main.py

Versión ampliada orientada a un caso de negocio:

* Lectura de múltiples datasets.
* Join entre clientes, pedidos y productos.
* Cálculo de importes de venta.
* Ventas por cliente.
* Ventas por ciudad.
* Ventas por categoría de producto.
* Segmentación de clientes según gasto acumulado.
* Exportación de resultados procesados.

## Resultados generados

Los resultados se almacenan automáticamente en la carpeta `output/` en formato CSV.

Ejemplos:

* Ventas por ciudad.
* Ventas por categoría.
* Segmentación de clientes.

## Instalación

Crear entorno virtual:

```bash
python3 -m venv venv
source venv/bin/activate
```

Instalar dependencias:

```bash
pip install -r requirements.txt
```

## Ejecución

Versión básica:

```bash
python main_basico.py
```

Versión completa:

```bash
python main.py
```

## Objetivo

Este proyecto fue desarrollado como práctica de Apache Spark y PySpark para consolidar conocimientos sobre procesamiento distribuido de datos, transformaciones con DataFrames y análisis de información comercial.
