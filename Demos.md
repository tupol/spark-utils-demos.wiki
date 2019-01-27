
### Preparations

In order to build this project and run the demos one needs to have Scala and SBT installed on the local machine.

The project can be cloned from [here](https://github.com/tupol/spark-utils-demos).

```bash
git clone https://github.com/tupol/spark-utils-demos.git
```

To build and assemble the project run

```bash
cd spark-utils-demos
sbt compile assembly
```


### Simple Record Counting

One of the most basic example when starting with Apache Spark tutorials is counting lines and words.

In this demo we will examine counting the records out of any defined input source.

The source code for this demo is available in
[RecordsCount01.scala](src/main/scala/org/tupol/sparkutils/demos/RecordsCount01.scala).

#### Defining the Application Context

We need to define application context, which needs to contain the configuration or definition of the input source file.
We can achieve this by using the [`DataSource`](https://github.com/tupol/spark-utils/blob/master/docs/data-source.md)
framework.

```scala
import org.tupol.spark.io._
case class RecordsCount01Context(input: FileSourceConfiguration)
```

The `FileSourceConfiguration` contains all the various options of configuring a Spark file input source.
It supports all the formats currently supported by Spark out of the box, like `text`, `csv`, `json`, `parquet` and `orc`.
Additional formats like `avro` and `xml` are also supported.
All the necessary details about the configuration options and usage are available
[here](https://github.com/tupol/spark-utils/blob/master/docs/file-data-source.md).

So far so good, but this is not enough, since we have to define the `SparkApp.createContext()` function, so we need
to be able to take a Typesafe `Config` instance and create our `RecordsCount01Context` application context.

We can create a companion object to our context class that can provide the context factory functionality.
In this case we are using the
[`Configuration Framework`](https://github.com/tupol/scala-utils/blob/master/docs/configuration-framework.md) that
gives us a DSL to extract and validate the given configuration.
The following lines might look a little scary for the developers just starting with Scala, but it is not necessary
to fully understand the internal to use this pattern:

```scala
object RecordsCount01Context extends Configurator[RecordsCount01Context] {
  import com.typesafe.config.Config
  import org.tupol.utils.config._
  import scalaz.ValidationNel

  override def validationNel(config: Config): ValidationNel[Throwable, RecordsCount01Context] = {
    config.extract[FileSourceConfiguration]("input")
      .map(new RecordsCount01Context(_))
  }
}
```
By extending the `Configurator[T]` trait we need to provide the implementation of the `validationNel()` function.
In short, a `ValidationNel` holds wither an accumulated list of `Throwable` or the actual result if there were no exceptions.
We will see more advanced examples in the next demos.

So far we decided on how out application context should look like and how we can build it from a configuration instance.

#### Creating the Application

In order to create our executable Spark application we need to create an object that extends the `SparkApp` trait and
defining the type of the application context and the return type. In our case we decide to return nothing and use the
previously defined `RecordsCount01Context` as our application context.

```scala
object RecordsCount01 extends SparkApp[RecordsCount01Context, Unit] {
  ...
}
```

At this point we have to define two more things: the context creation and the run functions.

In the case of the context creation we can just refer to the previously defined `RecordsCount01Context` factory.

```scala
  override def createContext(config: Config): RecordsCount01Context =
    RecordsCount01Context(config).get
}
```

Notice that we are calling the `get()` function on our factory. Our `createContext()` function needs to return a context
so we kind of have to. But not to worry, the execution will take care of the exception handling.

The last and most important step, we need to define out **logic** by implementing hte `run()` function.

```scala
  override def run(implicit spark: SparkSession, context: RecordsCount01Context): Unit =
    println(s"There are ${spark.source(context.input).read.count} records in the ${context.input.path} file.")
}
```

Out application is quite concise and clean, covering very few lines of code

```scala
object RecordsCount01 extends SparkApp[RecordsCount01Context, Unit] {

  override def createContext(config: Config): RecordsCount01Context =
    RecordsCount01Context(config).get

  override def run(implicit spark: SparkSession, context: RecordsCount01Context): Unit =
    println(s"There are ${spark.source(context.input).read.count} records in the ${context.input.path} file.")
}
```


#### Running the Demo

Run the demo with the following command:
```
spark-submit  -v --master local \
--deploy-mode client \
--class org.tupol.sparkutils.demos.RecordsCount01 \
target/scala-2.11/spark-utils-demos-assembly.jar \
RecordsCount01.input.format="text"
RecordsCount01.input.path="README.md"
```

To check the results one needs to read the console output to find a line like
`There are ... records in the .... file.`
