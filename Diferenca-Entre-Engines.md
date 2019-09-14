## Spark Streaming e Flink

Vamos iniciar com o primeiro parágrafo extraído da documentação de cada ferramenta.

### Spark

*"Spark Streaming **is an extension of the core Spark API** that enables scalable, high-throughput, fault-tolerant stream processing of live data streams. Data can be ingested from many sources like Kafka, Flume, Kinesis, or TCP sockets, and can be processed using complex algorithms expressed with high-level functions like map, reduce, join and window. Finally, processed data can be pushed out to filesystems, databases, and live dashboards. In fact, you can apply Spark’s machine learning and graph processing algorithms on data streams."*

### Flink

*"Apache Flink is a framework and distributed processing engine for stateful computations over **unbounded and bounded data streams**. Flink has been designed to run in all common cluster environments, perform computations at in-memory speed and at any scale."*

Destaquei para cada ferramenta o que considero ser o aspecto mais importante nesta avaliação. O Spark nasceu como uma ferramenta para processamento batch, conforme os cenários de uso foram exigindo viu-se a necessidade de partir para o processamento mais próximo de tempo real e foi implementada a extensão que funciona com o conceito de mini batch.

Quando iniciamos o contexto de streaming do Spark usamos o seguinte trecho de código em linhas gerais:

```scala
import org.apache.spark._
import org.apache.spark.streaming._
import org.apache.spark.streaming.StreamingContext._ 

val conf = new SparkConf().setMaster("local[2]").setAppName("NetworkWordCount")
val ssc = new StreamingContext(conf, Seconds(1))
```

Na figura abaixo temos uma simplificação da arquitetura onde temos difernetes tipos de fontes de dados que serão processados pela *engine* do Spark e após processamento, os dados serão enviados para um destino.

[[images/streaming-spark-arch.png]]

Já no conceito de mini-batch a imagem abaixo mostra como os dados serão recuperados para processamento, vamos considerar que a configuração exibida no código acima será utilizado para configuração do mini-batch.

[[images/streaming-spark-flow.png]]

Os dados serão obtidos via a *engine* do Spark Streaming, neste exemplo de 1 em 1 segundo criando um mini-batch e em seguida enviado para a *engine* core do Spark para processamento.

