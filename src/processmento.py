from pyspark.sql import SparkSession    
from pyspark.sql. functions import col regexp_replace 
spark = SparkSession.builder\
.appName("Bolsa familia")\
.getOrCreate()

caminho_csv = "dados/pagamentos.csv"

df = spark.read\
.option("header", True )\
.option("inferSchema", True)\
.option("sep",";")\
.option("encoding","ISO-8859-1")\
.csv(caminho_csv)

df.show(10)
df.printSchema

df_tratado = df.withColumnRenamed(
    "MÊS competencia", "mes_competencia")\
    .withcolumnRenamed(
    "MÊS REFERÊNCIA", "mes_referencia"
    )

df_tratado = df 

colunas_padrao = {
    "MÊS COMPETÊNCIA": "mes_competencia",
    "MÊS REFERÊNCIA": "mes_competencia",
    "UF": "uf",
    "CÓDIGO MUNICIPIO SIAFI": "codigo_municipio",
    "NOME MUNICIPIO": "nome municipio",
    "CPF FAVORECIDO": "cpf_favorecido",
    "NIS FAVORECIDO": "nis_favorecido",
    "NOME FAVORECIDO": "nome_favorecido",
    "VALOR PARCELA": "valor_parcela"
}


for antiga, nova in colunas_padrao.items():
    df_tratado = df_tratado.withColumnRenamed(antiga,nova)

def padronizar_nomes(col):
     col = col.lower()
     col = unicodedata.normalize("NFD", col)
     col = .encore("ascii", "ignore").decode("utf-8")
     col = re.sub(r"[^a-z0-9]+", "_", col)
     col = col .strip("_")
      return col 

df_tratado = df_tratado.toDF(
   *[padronizar_nomes(c) for c in df_tratado.columns]
)
