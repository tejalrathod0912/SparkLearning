'''

sc.hadoopFile() is a PySpark command used to read data from files stored in Hadoop-compatible file systems, such as HDFS.
It allows Spark to read data directly from Hadoop storage and convert it into an RDD.
In shell the partition is number is 2 . total size/32MB
'''


from pyspark import SparkContext

# Create a local SparkContext for running this example.
sc = SparkContext("local","TextFileExample")

# Load the CSV file with the Hadoop TextInputFormat.
# TextInputFormat provides the line offset and the text content of each line.
rdd_daata = sc.hadoopFile("/Users/tejalkrunal/Desktop/pyspark/SparkLearning/01_rdd_operations/1A_rdd_creation/data/movies.csv",
                          "org.apache.hadoop.mapred.TextInputFormat",
                          "org.apache.hadoop.io.LongWritable",
                          "org.apache.hadoop.io.Text")

# Collect the RDD contents to the driver and print them.
print(rdd_daata.collect()) #[(0, 'movie_id,movie,actor,year'), (26, '12,dhamaal,javed jafree,2007'), (55, '6,go goa gone,saif,2013'), (79, '8,Avengers,rdj,2008'), (99, '7,Joker,joaquin phoenix,2019')]
print(rdd_daata.getNumPartitions()) #1

sc.stop()