from pyspark import SparkContext
import time

sc = SparkContext("local","wordCountExample")


readfile = sc.textFile(r"file:////Users/tejalkrunal/Desktop/pyspark/SparkLearning/01_rdd_operations/1A_rdd_creation/data/word_count.txt")

readfile_repartition = readfile.repartition(10)

raadfile_repartition_split = readfile_repartition.flatMap(lambda x: x.split(" "))
each_word_count = raadfile_repartition_split.map(lambda x: (x,1))
word_count = each_word_count.reduceByKey(lambda x,y: x+y)
word_count_save = word_count.saveAsTextFile(r"file:////Users/tejalkrunal/Desktop/pyspark/SparkLearning/01_rdd_operations/1A_rdd_creation/data/word_count_output")


# Keep Spark application alive for 5 minutes
time.sleep(300)
sc.stop()