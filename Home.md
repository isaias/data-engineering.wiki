## Stream Processing ##

[[images/stream-representation.png]]


## O que é Stream Processing?

O termo ***Stream Processing*** faz referência a um fluxo de dados onde não sabemos o seu fim, ou seja, precisamos de uma infraestrutura capaz de receber os dados continuamente e que permita a realização de operações nos dados recebidos. Atualmente as duas ferramentas mais conhecidas e usadas são Apache Spark e Apache Flink. Existem outras excelentes ferramentas que poderão aparecer eventualmente por aqui como: Kafka Streams, Akka Streams, Storm, Amazon Kinesis, Google Cloud DataFlow entre outras.

Alguns exemplos de **Fluxos de dados continuos / Stream**

* Dados originados de equipamentos (Internet das coisas)
* Dados originados de ERPs
* Dados originados de sistemas de mensageria
* Dados originados de dispositivos de automação em indústrias
* Dados originados de veículos
* Dados originados de equipamentos médicos

## O que podemos fazer com esses dados?

* Processamento de eventos complexos
* Treinamento de modelos de Machine Learning on-line
* Execução de modelos de Machine Learning em tempo real (Detecção de fraude, invasões, etc)
* ETL em tempo real

## Já que temos Spark e Flink, qual a diferença entre eles?

[Veja aqui as principais diferenças entre as engines](https://github.com/isaias/data-engineering/wiki/Diferenca-Entre-Engines)