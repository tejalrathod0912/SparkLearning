from pyspark import SparkContext

# Create a local SparkContext for running this example.
sc = SparkContext("local", "SequnceFileExample")

# Read a Hadoop SequenceFile 
# Text represents string keys and IntWritable represents integer values.
sequence_file_rdd = sc.hadoopFile("/Users/tejalkrunal/Desktop/pyspark/SparkLearning/01_rdd_operations/1A_rdd_creation/data/movies_sequence",
                                  "org.apache.hadoop.mapred.SequenceFileInputFormat",
                                  "org.apache.hadoop.io.IntWritable",
                                  "org.apache.hadoop.io.Text")

# Collect the RDD contents to the driver and print them.
print(sequence_file_rdd.collect())

sc.stop()