# from pyspark import SparkContext

# sc = SparkContext("local","TextExample")

# rdd4 = sc.parallelize(["x", "y", "z", "w"], 2)

# def firstValue(x):
#     lx = list(x)
#     if len(lx) > 0:
#         return [lx[0]]
#     else:
#         return []
# print(rdd4.mapPartitions(firstValue).collect())

# print(rdd4.mapPartitions(lambda x: next(iter(x), None)).collect())



from pyspark import SparkContext

sc = SparkContext("local","TextExample")

rdd4 = sc.parallelize(["x", "y", "z", "w"], 2)

def firstValue(idx, x):
    lx =list(x)
    if len(lx) > 0:
        return [(idx,lx[0])]
    else:
        return []

print(rdd4.mapPartitionsWithIndex(firstValue).collect())

