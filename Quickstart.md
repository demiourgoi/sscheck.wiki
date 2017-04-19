# Setup
sscheck has been tested with Scala 2.10.6 and 2.11.8, and Spark 1.6.2.

See the **scaladoc**
   - [scala 2.10](http://juanrh.github.io/doc/sscheck/scala-2.10/api)
   - [scala 2.11](http://juanrh.github.io/doc/sscheck/scala-2.11/api)

[Example properties](https://github.com/juanrh/sscheck-examples):
  - [without quantifiers](https://github.com/juanrh/sscheck-examples/blob/master/src/test/scala/es/ucm/fdi/sscheck/spark/demo/twitter/TwitterAmpcampDemo.scala)
  - [with quantifiers](https://github.com/juanrh/sscheck-examples/blob/master/src/test/scala/es/ucm/fdi/sscheck/spark/demo/twitter/TwitterAmpcampQuantDemo.scala)

## Maven dependency
The artifact is hosted at [bintray](https://bintray.com/juanrh/maven/sscheck/view). For using it from maven, see the instructions in that link. For usage with sbt 0.13.6+ add the following to your `build.sbt`:

```scala
lazy val sscheckVersion = "0.3.2"
libraryDependencies += "es.ucm.fdi" %% "sscheck" % sscheckVersion
resolvers += Resolver.bintrayRepo("juanrh", "maven")
```

for a suitable value for `sscheckVersion`. Also you can take a look to https://github.com/juanrh/sscheck-examples for an example project that uses sscheck.

sscheck is also indexed in [Spark Packages](http://spark-packages.org/package/juanrh/sscheck).

## Using ScalaCheck with Spark Streaming
With our library you can use a variant of linear temporal logic to specify ScalaCheck properties of Spark Streaming programs. The simplest thing you can do is requiring a predicate to hold for all the batches of the generated test case DStreams, like in this [property](https://github.com/juanrh/sscheck/blob/master/src/test/scala/es/ucm/fdi/sscheck/spark/demo/StreamingFormulaDemo1.scala):
```scala
// extend the trait DStreamTLProperty and a Specs2 specification trait 
// to use forAllDStream for defining a Specs2 example as a temporal property
def countForallAlwaysProp(testSubject : DStream[Double] => DStream[Long]) = {
    type U = (RDD[Double], RDD[Long])
    val (inBatch, transBatch) = ((_ : U)._1, (_ : U)._2)
    val numBatches = 10 
    val formula : Formula[U] = always { (u : U) =>
      transBatch(u).count === 1 and
      inBatch(u).count === transBatch(u).first 
    } during numBatches
    val gen = BatchGen.always(BatchGen.ofNtoM(10, 50, arbitrary[Double]), numBatches)
    
    forAllDStream(
      gen)(
      testSubject)(
      formula)
  }   
```

But things get more interesting when you use temporal operators to express dependencies between events. In this other [property](https://github.com/juanrh/sscheck/blob/master/src/test/scala/es/ucm/fdi/sscheck/spark/demo/StreamingFormulaDemo2.scala) we generate random DStreams of pairs `(userId, boolean)` where the boolean value is `false` if the user has performed a malicious action at that moment. The property specifies a transformation of that input DStream into an output stream containing the user ids of banned users, which have been malicious at some previous moment in time. For that we use: 
 * a generator that generates good batches, where no malicious behaviour has happened, until a bad batch for a particular malicious id occurs. After that we generate either good or bad batches. 
 * a property that states: 
    1. we always get good inputs, until we ban the malicious id
    2. each time we find the malicious id, it is banned for some time

```scala
def checkExtractBannedUsersList(testSubject : DStream[(UserId, Boolean)] => DStream[UserId]) = {
    val batchSize = 20 
    val (headTimeout, tailTimeout, nestedTimeout) = (10, 10, 5) 
    val (badId, ids) = (15L, Gen.choose(1L, 50L))   
    val goodBatch = BatchGen.ofN(batchSize, ids.map((_, true)))
    val badBatch = goodBatch + BatchGen.ofN(1, (badId, false))
    val gen = BatchGen.until(goodBatch, badBatch, headTimeout) ++ 
               BatchGen.always(Gen.oneOf(goodBatch, badBatch), tailTimeout)
    
    type U = (RDD[(UserId, Boolean)], RDD[UserId])
    val (inBatch, outBatch) = ((_ : U)._1, (_ : U)._2)
    
    val formula : Formula[U] = {
      val badInput : Formula[U] = at(inBatch)(_ should existsRecord(_ == (badId, false)))
      val allGoodInputs : Formula[U] = at(inBatch)(_ should foreachRecord(_._2 == true))
      val badIdBanned : Formula[U] = at(outBatch)(_ should existsRecord(_ == badId))
      
      ( allGoodInputs until badIdBanned on headTimeout ) and
      ( always { badInput ==> (always(badIdBanned) during nestedTimeout) } during tailTimeout )  
    }  
    
    forAllDStream(gen)(testSubject)(formula)
  }
```

Instead of using actual clock time, like it is done for example in the [future matchers in specs2](http://etorreborre.github.io/specs2/guide/SPECS2-3.0/org.specs2.guide.Matchers.html), we
consider the logical time defined by the batch interval. Each discrete time instant corresponds to the
time from the start to the end of a batch interval, where for each DStream we can see the RDD at that
instant, as it was computed instantaneously. In practice that computation is not instantaneous, but the
synchronization performed by Spark Streaming makes it seem like that, at least when enough computing resources are available, and task scheduling is not delayed too much. This way a **timeout** in a generator or in a property specifies a number of batches to wait for something to happen. 

As the test cases are finite (otherwise ScalaCheck wouldn't be able to complete the execution of the tests!), timeouts can be specified both in the data generators and in the formulas, to ensure events occur in a limited time. Other references:
* Slides for [Random Testing temporal for Spark Streaming](http://maude.sip.ucm.es/~adrian/files/sscheck_meetup.pdf) at [ScalaMAD](http://www.meetup.com/es-ES/Scala-Programming-Madrid/events/227669997/) meetup. The presentation was also recorded in video:

[![ScalaMAD meetup sscheck video](http://img.youtube.com/vi/ugxskkV9PU8/0.jpg)](http://www.youtube.com/watch?v=ugxskkV9PU8)

* Sscheck at [Apache Big Data Europe 2016](https://apachebigdataeu2016.sched.com/event/8U03/property-based-testing-for-spark-streaming-adrian-riesco-universidad-complutense-de-madrid), see the [slides](http://schd.ws/hosted_files/apachebigdataeu2016/bd/apache_europe.pdf).
* See our [technical report](http://maude.sip.ucm.es/~adrian/files/sparkTestTR.pdf) for full details on the temporal logic. 

## Using ScalaCheck with Spark core
[Example property](https://github.com/juanrh/sscheck/blob/d1c1799129475fa18e3231f817cad15badeccf8c/src/test/scala/es/ucm/fdi/sscheck/spark/SharedSparkContextBeforeAfterAllTest.scala):
```scala
def forallRDDGenOfNFreqMean = {
  val freqs = Map(1 -> 0, 4 -> 1)
  val rddSize = 300
  val gRDDFreq = RDDGen.ofN(rddSize, Gen.frequency(freqs.mapValues(Gen.const(_)).toSeq:_*))
  val expectedMean = {
  val freqS = freqs.toSeq
    val num = freqS .map({case (f, v) => v * f}). sum
    val den = freqS .map(_._1). sum
    num / den.toDouble
  }  
  Prop.forAll("rdd" |: gRDDFreq){ rdd : RDD[Int] =>
    rdd.mean must be ~(expectedMean +/- 0.1) 
  }
}. set(minTestsOk = 50).verbose 
```
More details in this [blog post](http://data42.blogspot.com.es/2015/07/property-based-testing-with-spark.html) 

# Related references
  * [Making Apache Spark Testing Easy with Spark Testing Base](http://blog.cloudera.com/blog/2015/09/making-apache-spark-testing-easy-with-spark-testing-base/).
  * [SBTB 2014, Kelsey Gilmore-Innis:: I Dream of Gen'ning: ScalaCheck Beyond the Basics](https://www.youtube.com/watch?v=lgyGFG6hBa0).
  * [Effective testing for spark programs Strata NY 2015](http://www.slideshare.net/hkarau/effective-testing-for-spark-programs-strata-ny-2015), see also the [video](https://www.youtube.com/watch?v=xptphvE8-BQ).
  * [Beyond Collect and Parallelize for Tests Spark Summit East 2016 video](https://www.youtube.com/watch?v=rOQEiTXNS0g), and [slides](http://www.slideshare.net/hkarau/beyond-parallelize-and-collect-spark-summit-east-2016).