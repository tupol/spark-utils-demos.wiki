### Preparations
In order to build this project and run the demos one needs to have Scala, SBT and Git installed on the local machine.

* Java 6 or higher
* Scala 2.11 or 2.12
* Apache Spark 2.3.X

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
One of the most basic examples when starting with Apache Spark tutorials is counting lines and words.

In this demo we will examine counting the records out of any defined input source.

The source code for this demo is available in
[RecordsCount01.scala](https://github.com/tupol/spark-utils-demos/blob/master/src/main/scala/org/tupol/sparkutils/demos/RecordsCount01.scala).

#### Defining the Application Context
We need to define application context, which needs to contain the configuration or definition of the input source file.
We can achieve this by using the [`DataSource`](https://github.com/tupol/spark-utils/blob/3.x/docs/data-source.md)
framework.

```scala
import org.tupol.spark.io._
case class RecordsCount01Context(input: FileSourceConfiguration)
```

The `FileSourceConfiguration` contains all the various options of configuring a Spark file input source.
It supports all the formats currently supported by Spark out of the box, like `text`, `csv`, `json`, `parquet` and `orc`.
Additional formats like `avro` and `xml` are also supported.
All the necessary details about the configuration options and usage are available
[here](https://github.com/tupol/spark-utils/blob/3.x/docs/file-data-source.md).

So far so good, but this is not enough, since we have to define the `SparkApp.createContext()` function, so we need
to be able to take a Typesafe `Config` instance and create our `RecordsCount01Context` application context.

We can create a companion object to our context class that can provide the context factory functionality.
In this case we are using the
[`Configuration Framework`](https://github.com/tupol/scala-utils/blob/master/docs/configuration-framework.md) that
gives us a DSL to extract and validate the given configuration.
The following lines might look a little scary for the developers just starting with Scala, but it is not necessary
to fully understand the internals to use this pattern:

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

The configuration framework provides a simple way of extracting the data source configuration out of the Typesafe
`Config`.
The main function provided by the framework is the `config()` function, which takes a type parameter telling what is the
type of the class being extracted and the path inside the configuration to extract it from.
```scala
  config.extract[FileSourceConfiguration]("input")
```

So far, we decided on how our application context should look like and how we can build it from a configuration instance.

#### Creating the Application
In order to create our executable Spark application, we need to create an object that extends the `SparkApp` trait and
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

The last and most important step, we need to define our **logic** by implementing the `run()` function.

```scala
  override def run(implicit spark: SparkSession, context: RecordsCount01Context): Unit =
    println(s"There are ${spark.source(context.input).read.count} records in the ${context.input.path} file.")
}
```

Our application is quite concise and clean, covering very few lines of code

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
spark-submit -v --master local \
--deploy-mode client \
--class org.tupol.sparkutils.demos.RecordsCount01 \
target/scala-2.11/spark-utils-demos-assembly.jar \
RecordsCount01.input.format="text" \
RecordsCount01.input.path="README.md"
```

To check the results, one needs to read the console output to find a line like
```
There are ... records in the .... file.
```

Notice how the configuration parameters are passed on to our Spark application:
```
RecordsCount01.input.format="text"
RecordsCount01.input.path="README.md"
```

All the application parameters need to be prefixed by the application name, as defined by the `appName()` function.

The application parameters in our case define the input source, as we defined it in the `RecordsCount01` factory.
All the parameters that define the input source are defined with the `RecordsCount01.input` prefix.

Let's see what happens if we do not specify the format by running the following command:
```
spark-submit -v --master local \
--deploy-mode client \
--class org.tupol.sparkutils.demos.RecordsCount01 \
target/scala-2.11/spark-utils-demos-assembly.jar \
RecordsCount01.input.path="README.md"
```
We should see in the logs an exception like the following:
```
...
2019-01-28 07:28:27 ERROR RecordsCount01:75 - RecordsCount01: Job failed.
ConfigurationException[Invalid configuration. Please check the issue(s) listed below:
- Invalid configuration. Please check the issue(s) listed below:
- No configuration setting found for key 'format']
...
```

### Simple Lines Counting
In the simple record count demo, we counted the lines of any given input file, no matter the format.

Let's adjust the example so we only accept text files and we count the lines.

#### Defining the Application Context
The only change we need to do to the records count is to enforce the input format to be text.
The best way to do it is through the application context factory, after extracting the `FileSourceConfiguration`.
The way to do it is pretty simple, using the `ensure()` function as in the example below:
```scala
    config.extract[FileSourceConfiguration]("input")
      .ensure(new IllegalArgumentException("Only 'text' format files are supported").toNel)(source => source.format == FormatType.Text)
```

The source code for this demo is available in
[LinesCount01.scala](https://github.com/tupol/spark-utils-demos/blob/master/src/main/scala/org/tupol/sparkutils/demos/LinesCount01.scala).

#### Running the Demo
Run the demo with the following command:
```
spark-submit -v \
--master local --deploy-mode client \
--class org.tupol.sparkutils.demos.LinesCount01 \
target/scala-2.11/spark-utils-demos-assembly.jar \
LinesCount01.input.format="text" \
LinesCount01.input.path="README.md"
```

To check the results, one needs to read the console output to find a line like
```
There are ... lines in the .... file.
```

The count should match the one from the simple record counting demo.

Let's try to see what happens if the format is other than text, by running the following command:
```
spark-submit -v \
--master local --deploy-mode client \
--class org.tupol.sparkutils.demos.LinesCount01 \
target/scala-2.11/spark-utils-demos-assembly.jar \
LinesCount01.input.format="json" \
LinesCount01.input.path="README.md"
```

We should get an exception in the logs like the following:
```
...
2019-01-27 07:01:10 ERROR LinesCount01:75 - LinesCount01: Job failed.
ConfigurationException[Invalid configuration. Please check the issue(s) listed below:
- Only 'text' format files are supported]
...
```


### Filtered Lines Counting
In the simple lines count demo we counted the lines of any given input text file.

Let's adjust the example so we only count lines containing a certain word which should be passed in as a parameter.

The source code for this demo is available in
[LinesCount02.scala](https://github.com/tupol/spark-utils-demos/blob/master/src/main/scala/org/tupol/sparkutils/demos/LinesCount02.scala).

#### Defining the Application Context
We need to change the context configuration so that it will take an extra string parameter, let's call it `wordFilter`.

```scala
import org.tupol.spark.io._
case class LinesCount02Context(input: FileSourceConfiguration, wordFilter: String)
```

Also, we need to be able to extract this new parameter out of the configuration provided.

The context factory change is not big and it looks like the following:
```scala
    config.extract[FileSourceConfiguration]("input")
      .ensure(new IllegalArgumentException("Only 'text' format files are supported").toNel)(_.format == FormatType.Text) |@|
    config.extract[String]("wordFilter") apply
    LinesCount02Context.apply
```

You might have noticed the funky operator `|@|`. This operator is part of the [Scalaz](https://github.com/scalaz/scalaz)
DSL for constructing applicative expressions. It sounds more complicated that it is, so we can think of it as a way of
composing or extracting configurations into the final case class.
We will use this pattern a lot in the following examples and demos:
```scala
  ...
  override def validationNel(config: Config): ValidationNel[Throwable, NameOfOurContextCaseClass] = {
    config.extract[Something]("from_somewhere") |@|
    config.extract[SomethingElse]("from_somewhere_else") |@|
    config.extract[YetAnotherThing]("from_somewhere_different") apply
    NameOfOurContextCaseClass.apply
  }
  ...
```

Also, the extraction of the `wordFilter` parameter itself is as simple as `config.extract[String]("wordFilter")`.
The configuration framework provides extractors for most of the primitive types. It also provides some extractors 
for container types like `Option[T]`, `Either[L, R]`, `Seq[T]` and `Map[String, V]`.

#### Creating the Application
The logic for counting filtered lines is not very difficult, so our `run()` function remains trivial:
```scala
  override def run(implicit spark: SparkSession, context: LinesCount02Context): Unit = {
    import spark.implicits._
    val lines = spark.source(context.input).read.as[String]
    val count = lines.filter(line => line.contains(context.wordFilter)).count
    println(s"There are $count lines in the ${context.input.path} file containing the word ${context.wordFilter}.")
  }
```

#### Running the Demo
Run the demo with the following command:
```
spark-submit -v \
--master local --deploy-mode client \
--class org.tupol.sparkutils.demos.LinesCount02 \
target/scala-2.11/spark-utils-demos-assembly.jar \
LinesCount02.input.format="text" \
LinesCount02.input.path="README.md" \
LinesCount02.wordFilter="Spark"
```

To check the results, one needs to read the console output to find a line like
```
There are ... lines in the ... file containing the word ....
```


### Optionally Filtered Lines Counting

Just for the sake of making our filtered lines counting application a little more complicated, let's say that the 
`wordFilter` parameter is optional.

The source code for this demo is available in
[LinesCount03.scala](https://github.com/tupol/spark-utils-demos/blob/master/src/main/scala/org/tupol/sparkutils/demos/LinesCount03.scala).

#### Defining the Application Context
The only change to the application context is to change the type of `wordFilter` from `String` to `Option[String]`.
The same change needs to be done in the application context factory as well, using
`config.extract[Option[String]]("wordFilter")` instead of `config.extract[String]("wordFilter")`.

#### Creating the Application
The logic for counting filtered lines is not very difficult, so our `run()` function remains trivial:
```scala
  override def run(implicit spark: SparkSession, context: LinesCount03Context): Unit = {
    import spark.implicits._
    val lines = spark.source(context.input).read.as[String]
    context.wordFilter match {
      case Some(word) =>
        val count = lines.filter(line => line.contains(word)).count
        println(s"There are $count lines in the ${context.input.path} file containing the word $word.")
      case None =>
        val count = lines.count
        println(s"There are $count lines in the ${context.input.path} file.")
    }
  }
```

#### Running the Demo
Run the demo with the defined filter using the following command:
```
spark-submit -v \
--master local --deploy-mode client \
--class org.tupol.sparkutils.demos.LinesCount03 \
target/scala-2.11/spark-utils-demos-assembly.jar \
LinesCount03.input.format="text" \
LinesCount03.input.path="README.md" \
LinesCount03.wordFilter="Spark"
```

To check the results, one needs to read the console output to find a line like
```
There are ... lines in the ... file containing the word ....
```

Run the demo without the defined filter using the following command:
```
spark-submit -v \
--master local --deploy-mode client \
--class org.tupol.sparkutils.demos.LinesCount03 \
target/scala-2.11/spark-utils-demos-assembly.jar \
LinesCount03.input.format="text" \
LinesCount03.input.path="README.md"
```

To check the results, one needs to read the console output to find a line like
```
There are ... lines in the ... file.
```


### Writing Filtered Lines

So far, we only defined an input source and we printed the results to the console.

Let's expand on our filtered lines counting application by writing the filtered lines to an output file rather than
just printing the count. This is much more useful in real-life applications.

The source code for this demo is available in
[LinesFilter01.scala](https://github.com/tupol/spark-utils-demos/blob/master/src/main/scala/org/tupol/sparkutils/demos/LinesFilter01.scala).

#### Defining the Application Context
As we have done already a couple of times, we need to define our new application context, which needs to include as well
the definition of the output. This comes down to two small changes in the configuration:
```scala
case class LinesFilter01Context(input: FileSourceConfiguration, output: FileSinkConfiguration, wordFilter: String)
```
Notice that we added the output definition in the form of a `FileSinkConfiguration`.
The `FileSinkConfiguration` contains all the various options of configuring a Spark writing to output files.
It supports all the formats currently supported by Spark out of the box, like `text`, `csv`, `json`, `parquet` and `orc`.
Additional formats like `avro` and `xml` are also supported.
All the necessary details about the configuration options and usage are available
[here](https://github.com/tupol/spark-utils/blob/3.x/docs/file-data-sink.md).
In addition to the `FileSinkConfiguration`, there is also a `JdbcSinkConfiguration`.

The application context factory needs to be adjusted as well, but the change remains trivial:
```scala
...
    config.extract[FileSinkConfiguration]("output")
      .ensure(new IllegalArgumentException("Only output text files are supported").toNel)(_.format == FormatType.Text) |@|
...

```
We essentially added the `config.extract[FileSinkConfiguration]("output")` line with a simple check on the type of the
file to write to.

#### Creating the Application
The logic for saving the filtered lines to the output file stubbornly remains very simple:
```scala
  override def run(implicit spark: SparkSession, context: LinesFilter01Context): Unit = {
    import spark.implicits._
    val lines = spark.source(context.input).read.as[String]
    def lineFilter(line: String): Boolean = line.contains(context.wordFilter)
    val filteredRecords = lines.filter(lineFilter(_)).toDF
    filteredRecords.sink(context.output).write
  }
```

The `filteredRecords.sink()` function is provided by the [`DataSink`](https://github.com/tupol/spark-utils/blob/3.x/docs/data-sink.md)
framework and together with the corresponding configurations can make reading input files really easy.

#### Running the Demo
Run the demo with the defined filter using the following command:
```
spark-submit -v \
--master local --deploy-mode client \
--class org.tupol.sparkutils.demos.LinesFilter01 \
target/scala-2.11/spark-utils-demos-assembly.jar \
LinesFilter01.input.format="text" \
LinesFilter01.input.path="README.md" \
LinesFilter01.output.format="text" \
LinesFilter01.output.mode="overwrite" \
LinesFilter01.output.path="tmp/README-FILTERED.md" \
LinesFilter01.wordFilter="Spark"
```
This will produce a Spark file in the relative folder `tmp/README-FILTERED.md`, overwriting any pre-existing one.


### Writing Filtered Lines by a Sequence of Words

So far, we have seen how we can filter the lines by a single word. What if we want to pass in a list of words that
should be used as a filter?

The source code for this demo is available in
[LinesFilter02.scala](https://github.com/tupol/spark-utils-demos/blob/master/src/main/scala/org/tupol/sparkutils/demos/LinesFilter02.scala).

#### Defining the Application Context
First, we need to change our `wordFilter` parameter to something more suitable, let's call it `wordsFilter` and give it
the type `Seq[String]`.
```scala
case class LinesFilter02Context(input: FileSourceConfiguration, output: FileSinkConfiguration, wordsFilter: Set[String])
```
The configuration framework comes to the rescue one more time and the only thing we need to change in the application
context factory is one line:
```scala
  config.extract[Seq[String]]("wordsFilter")
```
As mentioned before, the configuration framework provides support for some of the popular Scala containers, including
`Option[T]` and `Seq[T]`.

#### Creating the Application
Obviously the logic in this case will be much more complex... no, it won't :)
```scala
  override def run(implicit spark: SparkSession, context: LinesFilter02Context): Unit = {
    import spark.implicits._
    val lines = spark.source(context.input).read.as[String]
    def lineFilter(line: String): Boolean = context.wordsFilter.foldLeft(false)((res, word) => res || line.contains(word))
    val filteredRecords = lines.filter(lineFilter(_)).toDF
    filteredRecords.sink(context.output).write
  }
```

#### Running the Demo
At this point we have reached the limit of passing parameters to the application as simple arguments.
Passing in a structure, like a list or a map, requires a different approach.
We are dealing with this by creating a separate application configuration file, `application.conf`, that supports Json
and Hocon format so we can express easily structured data types.
The name of the configuration file is mandatory to be `application.conf`.
In our case the [`application.conf`](https://github.com/tupol/spark-utils-demos/blob/master/src/main/resources/LinesFilter02/application.conf) looks as following:
```json
LinesFilter02.wordsFilter: ["Spark", "DataSource", "DataSink", "framework"]
```

Run the demo with the defined filter using the following command:
```
spark-submit -v \
--master local --deploy-mode client \
--class org.tupol.sparkutils.demos.LinesFilter02 \
--files src/main/resources/LinesFilter02/application.conf \
target/scala-2.11/spark-utils-demos-assembly.jar \
LinesFilter02.input.format="text" \
LinesFilter02.input.path="README.md" \
LinesFilter02.output.format="text" \
LinesFilter02.output.mode="overwrite" \
LinesFilter02.output.path="tmp/README-FILTERED.md"
```
This will produce a Spark file in the relative folder `tmp/README-FILTERED.md`, overwriting any pre-existing one.


### MySparkApp More Tips and Tricks

Now we have almost all the ingredients provided by `spark-utils`, or at least a decent taste of it.
There are a few more interesting options for configuration of data source and data sink,
which we will cover with this demo.

Our simple app will take a structured file containing personal data and make a transformation of height from
centimeters to inches.

The source code for this demo is available in
[MySparkApp.scala](https://github.com/tupol/spark-utils-demos/blob/master/src/main/scala/org/tupol/sparkutils/demos/MySparkApp.scala).

#### Running the Demo Using Just Application Parameters
```
spark-submit -v \
--master local --deploy-mode client \
--class org.tupol.sparkutils.demos.MySparkApp \
target/scala-2.11/spark-utils-demos-assembly.jar \
MySparkApp.input.format="csv" \
MySparkApp.input.header="true" \
MySparkApp.input.delimiter=";" \
MySparkApp.input.path="src/main/resources/data/people.csv" \
MySparkApp.output.format="json" \
MySparkApp.output.mode="overwrite" \
MySparkApp.output.path="tmp/MySpakApp.json"
```

#### Running the Demo Using Application Parameters and External Schema
```
spark-submit -v \
--master local --deploy-mode client \
--class org.tupol.sparkutils.demos.MySparkApp \
target/scala-2.11/spark-utils-demos-assembly.jar \
MySparkApp.input.format="csv" \
MySparkApp.input.header="true" \
MySparkApp.input.delimiter=";" \
MySparkApp.input.schema.path="src/main/resources/MySparkApp03/people.schema" \
MySparkApp.input.path="src/main/resources/data/people-headerless.csv" \
MySparkApp.output.format="json" \
MySparkApp.output.mode="overwrite" \
MySparkApp.output.path="tmp/MySpakApp.json"
```

#### Running the Demo Using [`application.conf`](https://github.com/tupol/spark-utils-demos/blob/master/src/main/resources/MySparkApp01/application.conf)
```
spark-submit -v \
--master local --deploy-mode client \
--class org.tupol.sparkutils.demos.MySparkApp \
--files src/main/resources/MySparkApp01/application.conf \
target/scala-2.11/spark-utils-demos-assembly.jar
```

#### Running the Demo Using [`application.conf`](https://github.com/tupol/spark-utils-demos/blob/master/src/main/resources/MySparkApp02/application.conf) with Internal Schema
```
spark-submit -v \
--master local --deploy-mode client \
--class org.tupol.sparkutils.demos.MySparkApp \
--files src/main/resources/MySparkApp02/application.conf \
target/scala-2.11/spark-utils-demos-assembly.jar
```

#### Running the Demo Using [`application.conf`](https://github.com/tupol/spark-utils-demos/blob/master/src/main/resources/MySparkApp03/application.conf) with External Schema
```
spark-submit -v \
--master local --deploy-mode client \
--class org.tupol.sparkutils.demos.MySparkApp \
--files src/main/resources/MySparkApp03/application.conf \
target/scala-2.11/spark-utils-demos-assembly.jar
```

### What Next?
- [Starting the First Application Project](starting-the-first-application-project)
- [References and Links](references-and-links)
