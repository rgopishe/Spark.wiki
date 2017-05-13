Read a json file
======================================
val sqlContext = new org.apache.spark.sql.SQLContext(sc)
val df = sqlContext.read.json("<hdfs_path>/test.json")

{"name":"Michael"}
{"name":"Andy", "age":30}
{"name":"Justin", "age":19}

df.filter($"age" > 25).show()
df.select("name").show()

Read from Parquet file:
=========================
val sqlContext = new org.apache.spark.sql.SQLContext(sc)
import sqlContext.implicits._
val df = sqlContext.sql("select * from parquet.`<hdfs_parquet_path>` limit 10")

Reading a txt file and processing it as RDD's
=====================================================
88900c72-5361-11e4-b76d-22000ada828b|4024007162856600|2014-10-14 01:18:29|34.63|577
888fdb26-5361-11e4-b76d-22000ada828b|4929011455520|2014-10-14 01:18:29|45.22|886
888fc23a-5361-11e4-b76d-22000ada828b|4916177742705110|2014-10-14 01:18:29|67.88|1433
888ff1e2-5361-11e4-b76d-22000ada828b|4532623020656|2014-10-14 01:18:29|27.14|681
888fc23a-5361-11e4-b76d-22000ada828b|4916177742705110|2014-10-14 01:18:29|67.88|1433
888fdb26-5361-11e4-b76d-22000ada828b|4929011455520|2014-10-14 01:18:29|45.22|886
888ff1e2-5361-11e4-b76d-22000ada828b|4532623020656|2014-10-14 01:18:29|27.14|681
88900c72-5361-11e4-b76d-22000ada828b|4024007162856600|2014-10-14 01:18:29|34.63|577



val input = sc.textFile("/haas/ale/ale_dev3/data/input/homeloans/test/input/test.txt")
val flat = input.map(line => line.split("\\|"))
val test1=flat.filter(row => row(4).trim.toInt > 1000).map(r => r(4))
test1.collect()

Join two text files:
===============================
file 1 : (id,count)
4407,40
2064,38
7815,10
5736,17
8031,3

file 2 :(id,name)
4407,Jhon
2064,Maria
7815,Casto
5736,Ram
8031,XYZ

target id, name ,count
val rdd1 = sc.textFile("<hdfs_path1>counts.txt")
val rdd2 = sc.textFile("<hdfs_path2>/names.txt")
val counts = rdd1.map(line => line.split(",")).map(r => (r(0).toLong, r(1).toInt))
val names = rdd2.map(line => line.split(",")).map(r => (r(0).toLong, r(1).trim))
val counts_j = counts.map{ case (id,count) => ((id),count)}
val names_j = names.map{ case (id,name) => ((id),name)}
val join = counts_j.join(names_j).map { case(id,(count,name)) => (id,count,name)}
join.collect()

You have to convert your RDDs to PairRDDs before joining, which means that each RDD must be of type RDD[(key, value)]. Only then you can perform the join by the key. 


