# Split
разбиение строки по символу на части<br>
```{.python}
from pyspark.sql.functions import split, col
df = ... [['jan 2019']], columns = ["month year"] ...
df.select(
    split(col("month year"), " ").alias('MonthYear')
).show()
```
Вывод: [jan, 2019]
