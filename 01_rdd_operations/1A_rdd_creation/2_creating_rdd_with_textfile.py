'''
** In shell **
print(total_partitions) #2 
print(rdd_partitions)
[['movie_id,movie,actor,year', '12,dhamaal,javed jafree,2007', '6,go goa gone,saif,2013'], ['8,Avengers,rdj,2008', '7,Joker,joaquin phoenix,2019']]

'''


from pyspark import SparkContext

sc = SparkContext("local","ReadCSVFile")

rdd_text_file = sc.textFile(r"file:///Users/tejalkrunal/Desktop/pyspark/SparkLearning/01_rdd_operations/1A_rdd_creation/data/movies.csv")
rdd_data = rdd_text_file.collect()
rdd_partitions= rdd_text_file.glom().collect()
total_partitions = rdd_text_file.getNumPartitions()

print(type(rdd_text_file)) #<class 'pyspark.core.rdd.RDD'>
print(rdd_data) #['movie_id,movie,actor,year', '12,dhamaal,javed jafree,2007', '6,go goa gone,saif,2013', '8,Avengers,rdj,2008', '7,Joker,joaquin phoenix,2019']
print(rdd_partitions) #[['movie_id,movie,actor,year', '12,dhamaal,javed jafree,2007', '6,go goa gone,saif,2013', '8,Avengers,rdj,2008', '7,Joker,joaquin phoenix,2019']]
print(total_partitions) #1
sc.stop()





