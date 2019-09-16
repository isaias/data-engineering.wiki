## Spark Streaming e Flink

Vamos iniciar com o primeiro parágrafo extraído da documentação de cada ferramenta.

### Spark

*"Spark Streaming **is an extension of the core Spark API** that enables scalable, high-throughput, fault-tolerant stream processing of live data streams. Data can be ingested from many sources like Kafka, Flume, Kinesis, or TCP sockets, and can be processed using complex algorithms expressed with high-level functions like map, reduce, join and window. Finally, processed data can be pushed out to filesystems, databases, and live dashboards. In fact, you can apply Spark’s machine learning and graph processing algorithms on data streams."*

### Flink

*"Apache Flink is a framework and distributed processing engine for stateful computations over **unbounded and bounded data streams**. Flink has been designed to run in all common cluster environments, perform computations at in-memory speed and at any scale."*

Destaquei para cada ferramenta o que considero ser o aspecto mais importante nesta avaliação. O Spark nasceu como uma ferramenta para processamento batch, conforme os cenários de uso foram exigindo, viu-se a necessidade de partir para o processamento mais próximo de tempo real e foi implementada a extensão que funciona com o conceito de *mini-batch*.

Quando iniciamos o contexto de streaming do Spark usamos o seguinte trecho de código, em linhas gerais:

```scala
import org.apache.spark._
import org.apache.spark.streaming._
import org.apache.spark.streaming.StreamingContext._ 

val conf = new SparkConf().setMaster("local[2]").setAppName("NetworkWordCount")
val ssc = new StreamingContext(conf, Seconds(1))
```

Na figura abaixo temos uma simplificação do conceito de um *pipeline* onde temos diferentes tipos de fontes de dados (**source**) que serão processadas pela *engine* do Spark e após processamento, os dados serão enviados para um destino (**sink**).

[[images/streaming-spark-arch.png]]

Já no conceito de mini-batch, a imagem abaixo mostra como os dados serão recuperados para processamento. Vamos considerar que a configuração exibida no código acima será utilizada em tempo de execução afetando o *mini-batch*.

[[images/streaming-spark-flow.png]]

Os dados serão obtidos via a extensão do Spark Streaming, de 1 em 1 segundo criando um mini-batch com os dados e em seguida enviado para a *engine core* do Spark para processamento.

Quando olhamos para o Flink qualquer tipo de dado produzido será tratado como um stream de eventos, sejam eles *unbounded* que não tem um fim definido, ou os *bounded* que tem um fim definido.

Desde o início do desenvolvimento, o Flink tem a filosofia *“streaming first, with batch as a special case of streaming”*. Baseado nesta filosofia o Flink provê tanto um API de *streaming*, suportando tanto os dados *unbounded* quanto os *bounded*,  adicionalmente o Flink possui uma API chamada DataSet otimizada para processamento *batch*.

[[images/bounded-unbounded-flink.png]]

## E seu eu definir meu contexto Spark Streaming com 1ms?

Você pode acabar sobrecarregando o Job Scheduler e talvez precisará de uma infra muito maior para atingir o objetivo desejado.

## O que o Spark tem feito para melhorar o Streaming?

Nas versões mais recentes temos o chamado *Structured Streaming* que trata os dados como sendo uma tabela e operações de append são realizadas, como se fosse um log, que é comprovadamente uma técnica eficiente adotada por várias ferramentas, que garante operações mais rápidas.
Internamente o *Structured Streaming* faz uso da *engine Spark SQL* que proverá o suporte para execução das queries de forma continua e incremental conforme novos dados cheguem a plataforma, nesse novo modelo de execução uma nova engine conhecida como *micro-batch* processa as *streams* de dados como uma série de pequenos *jobs* alcançando uma latência de 100ms garantindo a entrega de apenas uma mensagem (exactly-onde) de ponta-a-ponta com tolerância a falhas. A partir da versão 2.3 do Spark foi introduzido um novo modo de processamento chamado **Continuos Processing** o qual mantem as mesmas garantias listadas acima porém reduzindo a latência para algo em torno de 1 ms.

Para referência: https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html


## O que o Flink tem feito para melhorar o Batch?

O Flink recebeu uma contribuição da Alibaba, chamada de Blink, no início de 2019 incluindo alguns pontos que foram considerados essenciais para que a ferramenta de fato pudesse atender os dois cenários, sendo elas:

* Unificação dos operadores (Map, FlatMap, Reduce, etc) tanto nos cenários *streaming* e *batch*;
* Melhoria dos mecanimos de tolerância a falhas;
* Melhoria nos mecanimos de processamento SQL independente das características do *input* (*bounded* ou *unbounded*).

Para referência: https://flink.apache.org/news/2019/02/13/unified-batch-streaming-blink.html

## Como escolher a melhor ferramenta?

Como sempre, depende. Qual a latência sua solução suporta? Qual linguagem você quer desenvolver? Qual conector você pretende usar (Kafka, Cassandra, RDBMS, etc)? O conector que você precisa já esta disponível?

Na tabela abaixo temos alguns itens que podem ser um ponto de partida para esta escolha:

|                     | Flink                     | Spark Streaming        |
|---------------------|---------------------------|------------------------|
| **Linguagens**          | Java, Scala               | Java, Python, R, Scala |
| **Suporte Corporativo** | https://www.ververica.com | https://databricks.com |
| **Deployment** | Standlone, Apache Mesos, Hadoop YARN, Kubernetes, Amazon EC2 | Standlone, Apache Mesos, Hadoop YARN, Kubernetes, Docker, AWS(EMR), GCP, MapR |
| **Machine Learning** | Flink ML `*` | MLLib |
| **Latência** | Muito baixa | Muito baixa a moderada `**` |

`*` Em reformulação: https://cwiki.apache.org/confluence/display/FLINK/FLIP-39+Flink+ML+pipeline+and+ML+libs
  
`**` Depende da versão do Spark Streaming e como o pipeline será modelado
