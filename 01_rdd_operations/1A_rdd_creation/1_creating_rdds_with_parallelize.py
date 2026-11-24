'''
local: uses one worker thread.
local[*]:uses all available logical CPU cores on your machine.
local[2]: uses two worker threads.

In shell, spark gives you a SparkContext object named sc. You can use this object to create RDDs and perform operations on them.
The partition is number of logical core in your machine in RDD. 

-"RRD_operations" is the name of the application. You can give any name to your application.
-return type of rdd_data is <class 'pyspark.rdd.RDD'>. It is an RDD object.
-getNumPartitions() returns the number of partitions in the RDD. By default, Spark creates 2 partitions for an RDD when using local mode. You can change the number of partitions by passing a second argument to the parallelize() method, like sc.parallelize(data, numPartitions).
-return type of collect() is a list containing all the elements of the RDD. It brings all the data from the distributed RDD to the driver program, which can be useful for small datasets but should be avoided for large datasets due to memory constraints.
-glom() returns an RDD created by coalescing all elements within each partition into a list. The result is an RDD of lists, where each list contains the elements of a single partition. This can be useful for inspecting the contents of each partition in a distributed dataset.

**In shell**
rint(rdd_data_collect) # [1,2,3,4,5,6,7,8]
print(type(rdd_data)) #<class 'pyspark.core.rdd.RDD'>
print(type(rdd_data_collect)) #<class 'list'>
print(rdd_partition) # [[], [1], [2], [3], [4], [], [5], [6], [7], [8]]
print(total_rdd_partition) #10
'''



from pyspark import SparkContext
import time	

sc = SparkContext("local[4]", "RDD_operations")
data = [1,2,3,4,5,6,7,8]
rdd_data = sc.parallelize(data)
rdd_data_collect = rdd_data.collect()
total_rdd_partition = rdd_data.getNumPartitions()
rdd_partition = rdd_data.glom().collect() 

print(rdd_data_collect) # [1,2,3,4,5,6,7,8]
print(type(rdd_data)) #<class 'pyspark.core.rdd.RDD'>
print(type(rdd_data_collect)) #<class 'list'>
print(rdd_partition) # [[1, 2, 3, 4, 5, 6, 7, 8]]
print(total_rdd_partition) #1

# Keep Spark application alive for 5 minutes
# time.sleep(300)
sc.stop()