from leitura_dados import ler_dados
from tratamento_dados import tratar_dados
from pyspark.sql.functions import sum, avg, count, desc

caminho_csv = "dados/pagamentos.csv"

df = ler_dados(caminho_csv)

df_tratado = tratar_dados(df)

df_tratado.show(5)
df_tratado.