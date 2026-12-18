// Partie 6 — Analyse GraphX (Scala 2.12, Spark 3.5.7)
//
// Entrée  : s3a://lake/gold/graph_analysis/graph_model/{vertices,edges} (exportés par le notebook 06)
// Sortie  : s3a://lake/gold/graph_analysis/graphx_* (Parquet partitionné par hospital_group)
// Lancement : docker compose exec jupyter sh /graphx/run_graphx.sh

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

// Classes de données au niveau du script (et non dans l'objet) : dans spark-shell, une case class
// interne à un objet n'a pas d'encodeur DataFrame (toDF / toDS) et sa création capture l'objet.
case class VertexAttr(id: String, vtype: String, group: String, facilityType: String)

case class TransferAttr(visitId: String, patientId: String, group: String, dstGroup: String)

case class FacilityMetric(
    hospital_group: String,
    facility_id: String,
    vertex_id: Long,
    facility_group: String,
    facility_type: String,
    in_degree: Long,
    out_degree: Long,
    in_neighbors: Long,
    out_neighbors: Long,
    weighted_in: Long,
    weighted_out: Long,
    component: String,
    pagerank: Double,
    pagerank_weighted: Double)

case class Timing(hospital_group: String, operation: String, seconds: Double)

case class GraphCount(hospital_group: String, kind: String, name: String, count: Long)

object GraphXTransfers extends Serializable {

  val Base = "s3a://lake/gold/graph_analysis"

  val timings = ArrayBuffer[Timing]()

  def timed[T](group: String, operation: String)(body: => T): T = {
    val start = System.nanoTime()
    val result = body
    val seconds = (System.nanoTime() - start) / 1e9
    timings += Timing(group, operation, seconds)
    println(f"[GraphX] $group%-15s $operation%-28s $seconds%.3f s")
    result
  }

  /** PageRank pondéré : chaque sommet distribue son rang proportionnellement au poids
    * (nombre de transferts) de ses arêtes sortantes. Même convention que GraphX
    * (rang initial 1, probabilité de saut 0.15). */
  def weightedPageRank(graph: Graph[VertexAttr, Long], iterations: Int, reset: Double): VertexRDD[Double] = {
    val outWeight = graph.aggregateMessages[Long](ctx => ctx.sendToSrc(ctx.attr), _ + _)
    var ranks: Graph[Double, Double] = graph
      .outerJoinVertices(outWeight)((_, _, w) => w.getOrElse(0L).toDouble)
      .mapTriplets(t => t.attr.toDouble / t.srcAttr)
      .mapVertices((_, _) => 1.0)
      .cache()

    var i = 0
    while (i < iterations) {
      val contributions = ranks.aggregateMessages[Double](
        ctx => ctx.sendToDst(ctx.srcAttr * ctx.attr), _ + _)
      val next = ranks
        .outerJoinVertices(contributions)((_, _, c) => reset + (1.0 - reset) * c.getOrElse(0.0))
        .cache()
      // la lignée s'allonge à chaque itération : on la coupe régulièrement (comme le fait Pregel)
      if (i % 5 == 4) next.checkpoint()
      next.vertices.count()
      next.edges.count()
      ranks.unpersistVertices(blocking = false)
      ranks = next
      i += 1
    }
    ranks.vertices
  }

  def run(spark: SparkSession): Unit = {
    import spark.implicits._
    val sc = spark.sparkContext
    sc.setLogLevel("WARN")
    sc.setCheckpointDir("s3a://lake/checkpoints/graphx/")

    println(s"Spark ${spark.version} | Scala ${scala.util.Properties.versionNumberString}")

    val verticesDf = spark.read.parquet(s"$Base/graph_model/vertices")
    val edgesDf = spark.read.parquet(s"$Base/graph_model/edges")

    // 1. VertexId numérique unique et stable : rang de l'identifiant texte dans l'ordre trié
    val idIndex: RDD[(String, Long)] = verticesDf.select("id").as[String].rdd
      .distinct()
      .sortBy(identity)
      .zipWithIndex()
    val idMap = idIndex.toDF("id", "vertex_id").cache()
    println(s"Identifiants : ${idMap.count()} | distincts : ${idMap.select("vertex_id").distinct().count()}")

    idMap.join(verticesDf, "id")
      .write.mode("overwrite").partitionBy("hospital_group")
      .parquet(s"$Base/graphx_vertex_ids")

    val vertexRdd: RDD[(VertexId, VertexAttr)] = verticesDf.join(idMap, "id")
      .select("vertex_id", "id", "type", "hospital_group", "facility_type")
      .rdd
      .map(r => (r.getLong(0), VertexAttr(r.getString(1), r.getString(2), r.getString(3),
        Option(r.getString(4)).getOrElse(""))))
      .cache()

    val srcIds = idMap.withColumnRenamed("id", "src").withColumnRenamed("vertex_id", "src_vid")
    val dstIds = idMap.withColumnRenamed("id", "dst").withColumnRenamed("vertex_id", "dst_vid")
    val edgesWithIds = edgesDf.join(srcIds, "src").join(dstIds, "dst").cache()

    val edgeRdd: RDD[Edge[String]] = edgesWithIds
      .select("src_vid", "dst_vid", "relationship")
      .rdd
      .map(r => Edge(r.getLong(0), r.getLong(1), r.getString(2)))

    // 2. Graphe complet (patients, établissements, services)
    val fullGraph = timed("ALL", "construction graphe complet") {
      val g = Graph(vertexRdd, edgeRdd).cache()
      g.vertices.count(); g.edges.count()
      g
    }
    println(s"Graphe complet : ${fullGraph.numVertices} sommets, ${fullGraph.numEdges} arêtes")

    val counts = ArrayBuffer[GraphCount]()
    fullGraph.vertices.map { case (_, a) => ((a.group, a.vtype), 1L) }.reduceByKey(_ + _)
      .collect().sorted.foreach { case ((group, vtype), n) =>
        counts += GraphCount(group, "vertex", vtype, n)
        println(f"  sommets  $group%-15s $vtype%-12s $n%7d")
      }
    // groupe d'une arête : celui de l'établissement émetteur pour un transfert (même convention que
    // GraphFrames), celui de l'établissement ou du service de destination pour les autres relations
    fullGraph.triplets
      .map(t => ((if (t.attr == "TRANSFERRED_TO") t.srcAttr.group else t.dstAttr.group, t.attr), 1L))
      .reduceByKey(_ + _)
      .collect().sorted.foreach { case ((group, rel), n) =>
        counts += GraphCount(group, "edge", rel, n)
        println(f"  arêtes   $group%-15s $rel%-15s $n%7d")
      }

    val fullComponents = timed("ALL", "connectedComponents complet") {
      val cc = fullGraph.connectedComponents().vertices.cache()
      cc.count()
      cc
    }
    println(s"Composantes connexes du graphe complet : ${fullComponents.map(_._2).distinct().count()}")

    // 3. Graphe des transferts entre établissements, groupe par groupe
    val transferEdges: RDD[Edge[TransferAttr]] = edgesWithIds
      .filter($"relationship" === "TRANSFERRED_TO")
      .select("src_vid", "dst_vid", "visit_id", "patient_id", "hospital_group", "dst_hospital_group")
      .rdd
      .map(r => Edge(r.getLong(0), r.getLong(1),
        TransferAttr(r.getString(2), r.getString(3), r.getString(4), r.getString(5))))
      .cache()

    val facilityVertices = vertexRdd.filter(_._2.vtype == "FACILITY").cache()
    val groups = transferEdges.map(_.attr.group).distinct().collect().sorted
    val metrics = ArrayBuffer[FacilityMetric]()

    for (group <- groups) {
      val groupEdges = transferEdges.filter(_.attr.group == group)
      val involved = groupEdges.flatMap(e => Seq(e.srcId, e.dstId)).distinct().map(id => (id, ()))
      val groupVertices = facilityVertices.join(involved).mapValues(_._1)

      // Multigraphe : une arête par transfert
      val multigraph = timed(group, "construction multigraphe") {
        val g = Graph(groupVertices, groupEdges).cache()
        g.edges.count()
        g
      }
      // Graphe pondéré : une arête par couple (src, dst), poids = nombre de transferts
      val weighted: Graph[VertexAttr, Long] = timed(group, "groupEdges (pondération)") {
        val g = multigraph.mapEdges(_ => 1L)
          .partitionBy(PartitionStrategy.EdgePartition2D)
          .groupEdges(_ + _)
          .cache()
        g.edges.count()
        g
      }

      val inDeg = timed(group, "inDegrees")(multigraph.inDegrees.collectAsMap())
      val outDeg = timed(group, "outDegrees")(multigraph.outDegrees.collectAsMap())
      val inNeighbors = weighted.inDegrees.collectAsMap()
      val outNeighbors = weighted.outDegrees.collectAsMap()
      val weightedIn = weighted.aggregateMessages[Long](c => c.sendToDst(c.attr), _ + _).collectAsMap()
      val weightedOut = weighted.aggregateMessages[Long](c => c.sendToSrc(c.attr), _ + _).collectAsMap()
      val components = timed(group, "connectedComponents")(weighted.connectedComponents().vertices.collectAsMap())
      val pagerank = timed(group, "pageRank (non pondéré)")(weighted.pageRank(0.0001).vertices.collectAsMap())
      val pagerankW = timed(group, "pageRank pondéré (30 it.)")(weightedPageRank(weighted, 30, 0.15).collectAsMap())

      val attrs = groupVertices.collectAsMap()
      val prSum = pagerank.values.sum
      val prwSum = pagerankW.values.sum

      attrs.foreach { case (vid, a) =>
        metrics += FacilityMetric(
          hospital_group = group,
          facility_id = a.id,
          vertex_id = vid,
          facility_group = a.group,
          facility_type = a.facilityType,
          in_degree = inDeg.getOrElse(vid, 0).toLong,
          out_degree = outDeg.getOrElse(vid, 0).toLong,
          in_neighbors = inNeighbors.getOrElse(vid, 0).toLong,
          out_neighbors = outNeighbors.getOrElse(vid, 0).toLong,
          weighted_in = weightedIn.getOrElse(vid, 0L),
          weighted_out = weightedOut.getOrElse(vid, 0L),
          component = attrs(components(vid)).id,
          pagerank = pagerank(vid) / prSum,
          pagerank_weighted = pagerankW(vid) / prwSum)
      }

      val nComponents = components.values.toSet.size
      println(s"  $group : ${attrs.size} établissements, ${multigraph.numEdges} transferts, " +
        s"${weighted.numEdges} liaisons distinctes, $nComponents composante(s) connexe(s)")
      multigraph.unpersist(blocking = false)
      weighted.unpersist(blocking = false)
    }

    val metricsDf = metrics.toSeq.toDF().cache()
    metricsDf
      .select($"hospital_group", $"facility_id", $"facility_type", $"in_degree", $"out_degree",
        $"in_neighbors", $"out_neighbors", $"component",
        round($"pagerank", 4).as("pagerank"), round($"pagerank_weighted", 4).as("pagerank_weighted"))
      .orderBy($"hospital_group", desc("pagerank_weighted"))
      .show(80, truncate = false)

    // Contrôle : le degré entrant du multigraphe = degré entrant pondéré du graphe agrégé
    val mismatch = metricsDf.filter($"in_degree" =!= $"weighted_in" || $"out_degree" =!= $"weighted_out").count()
    println(s"Écarts entre degrés du multigraphe et degrés pondérés : $mismatch")

    metricsDf.write.mode("overwrite").partitionBy("hospital_group")
      .parquet(s"$Base/graphx_facility_metrics")
    counts.toSeq.toDF().write.mode("overwrite").partitionBy("hospital_group")
      .parquet(s"$Base/graphx_graph_counts")
    timings.toSeq.toDF().write.mode("overwrite").partitionBy("hospital_group")
      .parquet(s"$Base/graphx_timings")

    println(s"Exports écrits sous $Base/graphx_facility_metrics, graphx_graph_counts, graphx_timings, graphx_vertex_ids")
  }
}

GraphXTransfers.run(spark)
System.exit(0)
