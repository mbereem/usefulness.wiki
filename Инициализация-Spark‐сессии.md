Настройки Spark-сессии, которые нужно знать, чтобы корректно сконфигурировать ваше Spark-приложение для работы на кластере.<br>
```{.python}
import os
from pyspark.sql import SparkSession

EXECUTOR_ENV = 'hdfs:///path/to/python/anaconda_2.4.4.tar.gz' # tar.gz file with python for executors
SPARK_ARCHIVE = 'hdfs:///path/to/lib/spark/sparkjars-2.4.4.zip'
 
os.environ["ARROW_LIBHDFS_DIR"] = "/usr/hdp/2.6.5.0-292/usr/lib"
os.environ['HADOOP_HOME'] = '/usr/hdp/current/hadoop-client/'
os.environ['JAVA_HOME'] = '/usr/lib/jvm/java-8-openjdk-amd64/'
os.environ['HADOOP_CONF_DIR'] = '/etc/hadoop/conf/'
os.environ['SPARK_HOME'] = '/opt/conda/lib/python3.7/site-packages/pyspark'
os.environ['PYSPARK_PYTHON'] = 'anaconda_2.4.4.tar.gz/bin/python3'

def start_spark(app_name: str, 
                driver_memory='12G',
                num_executors: int, 
                executor_memory='6G', 
                executor_cores=2, 
                queue='default', 
                additional_params: Dict[str, str] = None):
 
    
    spark_driver_host = os.getenv('HOST_IP')
    
    spark_session = (
        SparkSession
        .builder
        .appName(app_name)
        .master('yarn')
        .config('spark.driver.memory', driver_memory)
        .config('spark.driver.maxResultSize', driver_memory)
        .config('spark.driver.allowMultipleContexts', 'True')
        .config('spark.executor.cores', executor_cores)
        .config('spark.executor.memory', executor_memory)
        .config('spark.executor.memoryOverhead', '1G')
        .config('spark.dynamicAllocation.enabled', 'true')
        .config('spark.dynamicAllocation.maxExecutors', num_executors)
        .config("spark.dynamicAllocation.minExecutors", int(num_executors * 0.2))
        .config('spark.sql.broadcastTimeout', '36000')
        .config('spark.dynamicAllocation.cachedExecutorIdleTimeout', '1200s')
        .config('spark.driver.host', spark_driver_host)
        .config('spark.driver.bindAddress', '0.0.0.0')
        .config('spark.driver.extraLibraryPath', '/usr/hdp/2.6.5.0-292/hadoop/lib/native')
        .config('spark.driver.extraJavaOptions', '-Dhdp.version=current')
        .config('spark.debug.maxToStringFields', '50')
        .config('spark.yarn.queue', queue)
        .config('spark.yarn.dist.archives', EXECUTOR_ENV)
        .config('spark.yarn.archive', SPARK_ARCHIVE)
        .config('spark.yarn.am.extraJavaOptions', '-Dhdp.version=current')
        .config('spark.rpc.message.maxSize', '1024')
        .config('spark.sql.warehouse.dir', '/apps/hive/warehouse')
        .config('spark.sql.execution.pandas.respectSessionTimeZone', 'false')
        .config('spark.sql.orc.filterPushdown', 'true')
        .config('spark.sql.hive.convertMetastoreOrc', 'true')
        .config('spark.shuffle.service.enabled', 'true')
        .config('spark.hadoop.yarn.timeline-service.enabled', 'false')
        .config('spark.hadoop.yarn.client.failover-proxy-provider',
                'org.apache.hadoop.yarn.client.ConfiguredRMFailoverProxyProvider')
        .config('spark.serializer', 'org.apache.spark.serializer.KryoSerializer')
        .config('spark.kryoserializer.buffer.max', '1024m')
        .config('spark.executor.extraLibraryPath', '/usr/hdp/2.6.5.0-292/hadoop/lib/native')
        .config("spark.sql.shuffle.partitions", "1000")
        .config('spark.sql.parquet.writeLegacyFormat', 'true')
        .config("spark.jars", "hdfs:///share/lib/jar/postgresql-42.2.12.jar,hdfs:///share/lib/jar/ojdbc7.jar")
        .config("spark.port.maxRetries", '1000')
        .config("spark.shuffle.io.maxRetries", '1000')
    )
 
    if additional_params:
        for key, value in additional_params.items():
            spark_session = spark_session.config(key, value)
 
    spark = (
        spark_session
        .enableHiveSupport()
        .getOrCreate()
    )
    sc = spark.sparkContext
 
    return sc, spark
 
 
 
sc, spark = restart_spark(app_name='test-app')
spark.stop() 
```
Ключевые параметры:
1. Пути до нужных компонент на кластере<br>
* os.environ["ARROW_LIBHDFS_DIR"] — директория до библиотеки Arrow, которая помогает при трансфере таблиц из pyspark в pandas и наоборот.
* os.environ['HADOOP_HOME'] — директория до местоположения программы hadoop-client.
* os.environ['JAVA_HOME'] — директория до места, где лежит Java. Spark — это удобный инструмент для описания бизнес-логики на Python, Scala или Java. Он переводит задачу вычисления на язык Java, и уже она выполняется на кластере.
* os.environ['HADOOP_CONF_DIR'] — директория до местоположения конфигурации Hadoop.
* os.environ['SPARK_HOME'] — директория до места, где лежит программа запуска Spark.
* os.environ['PYSPARK_PYTHON'] — путь до интерпретатора Python, который будет использоваться на драйвере (driver) и исполнителях (executor).
2. Параметры Spark-сессии:
* spark.app.name — имя вашего Spark-приложения, чтобы искать приложение на кластере, смотреть логи и процесс вычислений.
* spark.driver.memory — количество оперативной памяти, выделенное драйверу.
* spark.driver.maxResultSize — максимальный объём объектов при операции действия, например таблицы или прочитанного файла на драйвере. Этот параметр обычно ставят равным spark.driver.memory.
* spark.dynamicAllocation.maxExecutors — максимальное количество исполнителей, необходимое, чтобы быстрее считать нашу задачу.
* spark.executor.cores — количество ядер, которые делают вычисления на исполнителях. Обычно ставят 1 или 2 — больше ядер не дают значительный прирост в скорости.
* spark.executor.memory — количество оперативной памяти, выделенное каждому исполнителю, количество которых указываем в spark.dynamicAllocation.maxExecutors.
* spark.executor.maxResultSize — максимальный объём объектов при операции действия, например таблицы или прочитанного файла на исполнителе. Этот параметр обычно ставят равным spark.executor.memory.
* spark.executor.memoryOverhead — некоторое количество памяти «на всякий случай», которая может понадобиться исполнителю, если он будет считать что-то тяжёлое и ему не хватит ассоциированной памяти (spark.executor.memory). Обычно ставят 6–10 процентов от spark.executor.memory.
* spark.sql.shuffle.partitions — количество партиций (частей) на которые будут распараллеливаться вычисления по умолчанию, чтобы распараллелить вычисления.
* spark.yarn.queue — очередь, в которой будут выполняться расчёты.
* spark.dynamicAllocation.enabled — настройка, которая помогает делиться с другими Spark-приложениями ресурсами, если на кластере их не хватает.
* spark.yarn.dist.archives — архив со Spark и нужными библиотеками для расчётов. При инициализации Spark-сессии этот архив посылается на каждый исполнитель и распаковывается, чтобы он смог запустить код, который пришлёт ему драйвер.
* spark.yarn.archive — архив с общими Spark-программами. Как и предыдущий архив, при инициализации Spark-сессии он посылается каждому исполнителю, чтобы он смог запустить код, который пришлёт ему драйвер.<br><br>

**Формула расчета объема запрашиваемых ресурсов (ОЗР)**
```
ОЗР = (память драйвера _spark.driver.memory_ + страховка для драйвера _spark.driver.memoryOverhead_)+((память исполнителя _spark.executor.memory_+страховка для исполнителя _spark.executor.memoryOverhead_)*количество исполнителей _spark.dynamicAllocation.maxExecutors_)
```
<br>
[Полное описание параметров](https://spark.apache.org/docs/2.4.0/configuration.html)