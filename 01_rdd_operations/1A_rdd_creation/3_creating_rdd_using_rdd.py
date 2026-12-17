'''
Every RDD transformation results in a new RDD.
Transformations such as map() and filter() create a derived RDD without
modifying the original RDD.

** In shell **
print(type(map_rdd)) # <class 'pyspark.core.rdd.RDD'>
print(map_rdd.collect()) # [2, 4, 6, 8, 10, 12, 14]
'''


from pyspark import SparkContext

# Create a local SparkContext with one worker thread.
sc = SparkContext("local", "TransformationsExample")

# Source data used to create the original RDD.
data = [1, 2, 3, 4, 5, 6, 7]

# Distribute the Python list across Spark partitions.
rdd_data = sc.parallelize(data)

# Apply map() to each element and create a new RDD.
# This transformation doubles every value while leaving rdd_data unchanged.
map_rdd = rdd_data.map(lambda x: x * 2)
print(type(map_rdd)) # <class 'pyspark.core.rdd.RDD'>

# collect() is an action that brings all RDD elements to the driver.
print(map_rdd.collect()) # [2, 4, 6, 8, 10, 12, 14]

# Stop the SparkContext after completing the operations.
sc.stop()




